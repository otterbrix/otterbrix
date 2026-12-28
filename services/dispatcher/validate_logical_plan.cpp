#include "validate_logical_plan.hpp"

#include <core/date/date_parse.hpp>
#include <core/tracy/tracy.hpp>
#include <cstdio>

#include "enrich_logical_plan.hpp"
#include "expressions/function_expression.hpp"
#include "logical_plan/node_create_index.hpp"
#include "logical_plan/node_insert.hpp"
#include "logical_plan/node_insert_on_conflict.hpp"
#include "logical_plan/node_update.hpp"
#include "resolve_function.hpp"
#include "resolve_type.hpp"
#include "validation/resolve_expression.hpp"

#include <atomic>
#include <components/casts/cast_registry.hpp>
#include <components/catalog/system_table_schemas.hpp>
#include <components/catalog/type_display.hpp>
#include <components/compute/function.hpp>
#include <components/compute/kernel_signature.hpp>
#include <components/expressions/aggregate_expression.hpp>
#include <components/expressions/cast_expression.hpp>
#include <components/expressions/expression_equivalence.hpp>
#include <components/expressions/projected_name.hpp>
#include <components/expressions/scalar_expression.hpp>
#include <components/expressions/sort_expression.hpp>
#include <components/index/binary_codec.hpp>
#include <components/logical_plan/node_aggregate.hpp>
#include <components/logical_plan/node_alter_column.hpp>
#include <components/logical_plan/node_alter_table.hpp>
#include <components/logical_plan/node_catalog_resolve.hpp>
#include <components/logical_plan/node_check_constraint.hpp>
#include <components/logical_plan/node_create_collection.hpp>
#include <components/logical_plan/node_create_constraint.hpp>
#include <components/logical_plan/node_create_database.hpp>
#include <components/logical_plan/node_create_macro.hpp>
#include <components/logical_plan/node_create_sequence.hpp>
#include <components/logical_plan/node_create_view.hpp>
#include <components/logical_plan/node_cte_scan.hpp>
#include <components/logical_plan/node_data.hpp>
#include <components/logical_plan/node_delete.hpp>
#include <components/logical_plan/node_drop.hpp>
#include <components/logical_plan/node_fk_cascade.hpp>
#include <components/logical_plan/node_fk_check.hpp>
#include <components/logical_plan/node_function.hpp>
#include <components/logical_plan/node_group.hpp>
#include <components/logical_plan/node_having.hpp>
#include <components/logical_plan/node_join.hpp>
#include <components/logical_plan/node_limit.hpp>
#include <components/logical_plan/node_match.hpp>
#include <components/logical_plan/node_recursive_cte.hpp>
#include <components/logical_plan/node_select.hpp>
#include <components/logical_plan/node_sort.hpp>
#include <components/logical_plan/node_window.hpp>
#include <components/planner/optimizer/rules/conjunct_utils.hpp>
#include <components/table/column_data.hpp>
#include <components/table/column_definition.hpp>
#include <components/types/type_spec_codec.hpp>
#include <components/vector/vector_builders.hpp>
#include <list>
#include <optional>
#include <queue>
#include <set>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace services::dispatcher {
    using namespace components::types;
    using namespace components::expressions;
    using namespace components::logical_plan;
    using namespace components::cursor;
    using namespace components::catalog;
    using namespace validation;

    components::compute::function_types_mask check_expr_allowed_functions() {
        return components::compute::create_mask(components::compute::function_type_t::vector);
    }

    namespace {
        // `a AS z` answers z, the name the executed projection gives the column.
        void name_as_projected(components::expressions::scalar_expression_t* field,
                               components::types::complex_logical_type& type) {
            if (!field->params().empty() && !field->key().is_null()) {
                type.set_alias(field->key().as_string());
            }
        }

        type_from_t catalog_column(std::string alias,
                                   const resolved_table_metadata_t& table,
                                   const resolved_column_metadata_t& column) {
            type_from_t out{std::move(alias), column.type};
            out.origin = column_use_t{table.table_oid, column.attoid};
            return out;
        }

        // A key side of a comparison, when the side is a bare column read.
        components::expressions::key_t* side_key(components::expressions::param_storage& side) {
            if (std::holds_alternative<components::expressions::key_t>(side)) {
                return &components::expressions::as_key(side);
            }
            if (components::expressions::is_expr(side)) {
                auto& nested = components::expressions::as_expr(side);
                if (nested && nested->group() == components::expressions::expression_group::scalar) {
                    auto* scalar = static_cast<components::expressions::scalar_expression_t*>(nested.get());
                    if (scalar->type() == components::expressions::scalar_type::get_field && scalar->params().empty() &&
                        !scalar->key().path().empty()) {
                        return &scalar->key();
                    }
                }
            }
            return nullptr;
        }

        bool reaches_outer(components::expressions::compare_expression_t* equality, size_t inner_width) {
            for (auto* side : {&equality->left(), &equality->right()}) {
                const auto* key = side_key(*side);
                if (key != nullptr && key->path().front() >= inner_width) {
                    return true;
                }
            }
            return false;
        }

        // Take the equality conjuncts that reached the outer scope out of the LATERAL body's WHERE; the
        // body keeps its local filters (an emptied WHERE stays a trivially true one).
        void lift_outer_conjuncts(components::logical_plan::node_t* body,
                                  size_t inner_width,
                                  std::pmr::memory_resource* resource,
                                  std::pmr::vector<expression_ptr>& lifted) {
            std::pmr::vector<components::logical_plan::node_t*> queue{resource};
            queue.push_back(body);
            while (!queue.empty()) {
                auto* current = queue.back();
                queue.pop_back();
                if (current == nullptr) {
                    continue;
                }
                if (current->type() == node_type::match_t) {
                    auto* match = static_cast<node_match_t*>(current);
                    if (!match->expressions().empty() && match->expressions()[0] &&
                        match->expressions()[0]->group() == expression_group::compare) {
                        auto* where = static_cast<compare_expression_t*>(match->expressions()[0].get());
                        std::pmr::vector<expression_ptr> kept{resource};
                        if (where->is_union() && where->type() == compare_type::union_and) {
                            for (auto& child : where->children()) {
                                if (child && child->group() == expression_group::compare &&
                                    static_cast<compare_expression_t*>(child.get())->type() == compare_type::eq &&
                                    reaches_outer(static_cast<compare_expression_t*>(child.get()), inner_width)) {
                                    lifted.push_back(child);
                                } else {
                                    kept.push_back(child);
                                }
                            }
                        } else if (where->type() == compare_type::eq && reaches_outer(where, inner_width)) {
                            lifted.push_back(match->expressions()[0]);
                            kept.emplace_back(make_compare_expression(resource, compare_type::all_true));
                        }
                        if (!lifted.empty()) {
                            if (kept.empty()) {
                                match->expressions()[0] = make_compare_expression(resource, compare_type::all_true);
                            } else if (kept.size() == 1) {
                                match->expressions()[0] = kept.front();
                            } else {
                                auto combined = make_compare_union_expression(resource, compare_type::union_and);
                                for (auto& child : kept) {
                                    combined->append_child(std::move(child));
                                }
                                match->expressions()[0] = std::move(combined);
                            }
                        }
                    }
                    continue;
                }
                for (const auto& child : current->children()) {
                    queue.push_back(child.get());
                }
            }
        }

        // A speculative scalar join: the shape the transformer lays for a bare correlated scalar, a
        // LATERAL LEFT with no recognized correlations.
        bool speculative_scalar_join(const components::logical_plan::node_join_t* join) {
            return join->is_lateral() && join->correlations().empty() &&
                   join->type() == components::logical_plan::join_type::left;
        }

        bool is_query_clause(components::logical_plan::node_type type) noexcept {
            switch (type) {
                case components::logical_plan::node_type::match_t:
                case components::logical_plan::node_type::select_t:
                case components::logical_plan::node_type::sort_t:
                case components::logical_plan::node_type::limit_t:
                case components::logical_plan::node_type::group_t:
                case components::logical_plan::node_type::having_t:
                    return true;
                default:
                    return false;
            }
        }

        // Width of the row yielded by the body's FROM (used to distinguish local vs outer paths in WHERE).
        size_t body_row_width(components::logical_plan::node_t* body, size_t projected) {
            auto* walk = body;
            while (walk != nullptr && walk->type() == components::logical_plan::node_type::aggregate_t) {
                components::logical_plan::node_t* next = nullptr;
                for (const auto& child : walk->children()) {
                    if (!is_query_clause(child->type())) {
                        next = child.get();
                        break;
                    }
                }
                if (next == nullptr) {
                    break; // no data child: the FROM is this aggregate's own target
                }
                walk = next;
            }
            if (walk != nullptr && walk->type() == components::logical_plan::node_type::aggregate_t) {
                // A single-table FROM lives in the aggregate's own target, not in a child.
                if (const auto* meta = walk->table_metadata()) {
                    return meta->columns.size();
                }
            } else if (walk != nullptr && walk->has_output_types()) {
                return walk->output_types().size();
            }
            return projected;
        }

        // True when an expression reads past its FROM row (group_field markers address group output, not outer).
        bool operand_reads_outer(components::expressions::param_storage& operand, size_t row_width);

        bool expression_reads_outer(const components::expressions::expression_ptr& expr, size_t row_width) {
            using namespace components::expressions;
            if (!expr) {
                return false;
            }
            switch (expr->group()) {
                case expression_group::compare: {
                    auto* compare = static_cast<compare_expression_t*>(expr.get());
                    if (is_union_compare_condition(compare->type())) {
                        for (auto& child : compare->children()) {
                            if (expression_reads_outer(child, row_width)) {
                                return true;
                            }
                        }
                        return false;
                    }
                    return operand_reads_outer(compare->left(), row_width) ||
                           operand_reads_outer(compare->right(), row_width);
                }
                case expression_group::scalar: {
                    auto* scalar = static_cast<scalar_expression_t*>(expr.get());
                    if (scalar->type() == scalar_type::group_field) {
                        return false;
                    }
                    if (scalar->type() == scalar_type::get_field && scalar->params().empty() &&
                        !scalar->key().path().empty()) {
                        if (scalar->key().path().front() >= row_width) {
                            return true;
                        }
                        return false;
                    }
                    for (auto& param : scalar->params()) {
                        if (operand_reads_outer(param, row_width)) {
                            return true;
                        }
                    }
                    return false;
                }
                case expression_group::aggregate: {
                    auto* aggregate = static_cast<aggregate_expression_t*>(expr.get());
                    for (auto& param : aggregate->params()) {
                        if (operand_reads_outer(param, row_width)) {
                            return true;
                        }
                    }
                    return false;
                }
                case expression_group::cast: {
                    auto* cast = static_cast<cast_expression_t*>(expr.get());
                    auto& child = const_cast<param_storage&>(cast->child());
                    return operand_reads_outer(child, row_width);
                }
                default:
                    return true; // refuse what the walk cannot read
            }
        }

        bool operand_reads_outer(components::expressions::param_storage& operand, size_t row_width) {
            using namespace components::expressions;
            if (is_key(operand)) {
                auto& key = as_key(operand);
                return !key.path().empty() && key.path().front() >= row_width;
            }
            return is_expr(operand) && expression_reads_outer(as_expr(operand), row_width);
        }

        // True when any expression in the body still reads an outer column after lifting equalities.
        bool body_reads_outer(components::logical_plan::node_t* body, size_t row_width) {
            std::pmr::vector<components::logical_plan::node_t*> queue{body->resource()};
            queue.push_back(body);
            while (!queue.empty()) {
                auto* current = queue.back();
                queue.pop_back();
                if (current == nullptr) {
                    continue;
                }
                for (const auto& expression : current->expressions()) {
                    if (expression_reads_outer(expression, row_width)) {
                        return true;
                    }
                }
                for (const auto& child : current->children()) {
                    queue.push_back(child.get());
                }
            }
            return false;
        }

        bool holds_aggregate_expression(const components::expressions::expression_ptr& expr) {
            using namespace components::expressions;
            if (!expr) {
                return false;
            }
            switch (expr->group()) {
                case expression_group::aggregate:
                    return true;
                case expression_group::compare: {
                    auto* compare = static_cast<compare_expression_t*>(expr.get());
                    for (auto& child : compare->children()) {
                        if (holds_aggregate_expression(child)) {
                            return true;
                        }
                    }
                    for (auto* side : {&compare->left(), &compare->right()}) {
                        if (is_expr(*side) && holds_aggregate_expression(as_expr(*side))) {
                            return true;
                        }
                    }
                    return false;
                }
                case expression_group::scalar: {
                    auto* scalar = static_cast<scalar_expression_t*>(expr.get());
                    for (auto& param : scalar->params()) {
                        if (is_expr(param) && holds_aggregate_expression(as_expr(param))) {
                            return true;
                        }
                    }
                    return false;
                }
                default:
                    return false;
            }
        }

        // True if the body has LIMIT/OFFSET, GROUP BY, HAVING, DISTINCT, or (unless allowed) aggregates.
        // A top-level literal LIMIT 0 is exempt because the body is provably empty.
        bool body_has_shape_modifiers(components::logical_plan::node_t* body, bool aggregates_allowed) {
            auto* own = body;
            while (own != nullptr && own->type() == components::logical_plan::node_type::aggregate_t) {
                components::logical_plan::node_t* next = nullptr;
                for (const auto& child : own->children()) {
                    if (child->type() == components::logical_plan::node_type::limit_t) {
                        const auto& limit =
                            static_cast<const components::logical_plan::node_limit_t*>(child.get())->limit();
                        return !(limit.has_count() && limit.count() == 0);
                    }
                    if (!is_query_clause(child->type()) && next == nullptr) {
                        next = child.get();
                    }
                }
                for (const auto& child : own->children()) {
                    if (is_query_clause(child->type()) &&
                        child->type() != components::logical_plan::node_type::limit_t) {
                        next = nullptr;
                        break;
                    }
                }
                if (next == nullptr) {
                    break;
                }
                own = next;
            }
            std::pmr::vector<components::logical_plan::node_t*> queue{body->resource()};
            queue.push_back(body);
            while (!queue.empty()) {
                auto* current = queue.back();
                queue.pop_back();
                if (current == nullptr) {
                    continue;
                }
                switch (current->type()) {
                    case components::logical_plan::node_type::limit_t:
                        return true;
                    case components::logical_plan::node_type::group_t: {
                        if (!aggregates_allowed) {
                            return true;
                        }
                        // The scalar value's own home is a group of its value expressions; a marker key
                        // of the body's own grouping is outside the rewrite.
                        for (const auto& expression : current->expressions()) {
                            if (expression && !holds_aggregate_expression(expression)) {
                                return true;
                            }
                        }
                        break;
                    }
                    case components::logical_plan::node_type::having_t:
                        return true;
                    default:
                        break;
                }
                if (current->type() == components::logical_plan::node_type::aggregate_t &&
                    static_cast<const components::logical_plan::node_aggregate_t*>(current)->is_distinct()) {
                    return true;
                }
                for (const auto& expression : current->expressions()) {
                    if (!aggregates_allowed && expression &&
                        expression->group() == components::expressions::expression_group::aggregate) {
                        return true;
                    }
                }
                for (const auto& child : current->children()) {
                    queue.push_back(child.get());
                }
            }
            return false;
        }

        // Group scalar body by lifted inner keys and expose get_field twins tagged with source elements for ON.
        size_t group_by_lifted_keys(components::logical_plan::node_t* body,
                                    size_t row_width,
                                    std::pmr::vector<expression_ptr>& lifted,
                                    const named_schema& outer_schema,
                                    components::expressions::source_element_id_t inner_element,
                                    std::pmr::memory_resource* resource) {
            auto* walk = body;
            while (walk != nullptr && walk->type() == components::logical_plan::node_type::aggregate_t) {
                components::logical_plan::node_t* next = nullptr;
                bool holds_clauses = false;
                for (const auto& child : walk->children()) {
                    if (is_query_clause(child->type())) {
                        holds_clauses = true;
                    } else if (next == nullptr) {
                        next = child.get();
                    }
                }
                if (holds_clauses || next == nullptr) {
                    break;
                }
                walk = next;
            }
            if (walk == nullptr || walk->type() != components::logical_plan::node_type::aggregate_t) {
                return 0;
            }
            auto* body_agg = static_cast<components::logical_plan::node_aggregate_t*>(walk);
            components::logical_plan::node_group_t* group = nullptr;
            for (const auto& child : body_agg->children()) {
                if (child->type() == components::logical_plan::node_type::group_t) {
                    group = static_cast<components::logical_plan::node_group_t*>(child.get());
                }
            }
            if (group == nullptr) {
                body_agg->append_child(components::logical_plan::make_node_group(resource));
                group = static_cast<components::logical_plan::node_group_t*>(body_agg->children().back().get());
            }
            std::pmr::vector<components::expressions::expression_ptr> markers{resource};
            for (auto& conjunct : lifted) {
                auto* equality = static_cast<compare_expression_t*>(conjunct.get());
                for (auto* side : {&equality->left(), &equality->right()}) {
                    auto* key = side_key(*side);
                    if (key == nullptr || key->path().empty()) {
                        continue;
                    }
                    if (key->path().front() < row_width) {
                        // Add group_field marker and get_field twin tagged with inner source element.
                        markers.push_back(components::expressions::make_scalar_expression(
                            resource,
                            components::expressions::scalar_type::group_field,
                            components::expressions::key_t{*key, resource}));
                        group->append_expression(components::expressions::make_scalar_expression(
                            resource,
                            components::expressions::scalar_type::get_field,
                            components::expressions::key_t{*key, resource}));
                        if (inner_element != components::expressions::NO_SOURCE_ELEMENT) {
                            key->set_source_element(inner_element);
                        }
                    } else {
                        // The outer side: keep the element of the outer column the binding found.
                        const size_t outer_index = key->path().front() - row_width;
                        if (outer_index < outer_schema.size()) {
                            key->set_source_element(outer_schema[outer_index].source_element);
                        }
                    }
                }
            }
            if (markers.empty()) {
                return 0;
            }
            auto& entries = group->expressions();
            entries.insert(entries.end(),
                           std::make_move_iterator(markers.begin()),
                           std::make_move_iterator(markers.end()));
            return markers.size();
        }

        // A node that is no source element leaves its columns' ids as its inputs set them. One that is (a view, a
        // subquery in FROM) is a new input: the joins inside it are not the outer query's, and their ids may be.
        void stamp_source_element(named_schema& schema, components::expressions::source_element_id_t source_element) {
            if (source_element == components::expressions::NO_SOURCE_ELEMENT) {
                return;
            }
            for (auto& column : schema) {
                column.source_element = source_element;
                column.joined_inputs.clear();
            }
        }

        template<typename Node>
        [[nodiscard]] core::error_t bind_predicates(const validation::validation_context_t& context,
                                                    Node* node,
                                                    const storage_parameters& parameters) {
            if (node->check_predicates().empty()) {
                return core::error_t::no_error();
            }
            const auto* target = node->table_metadata();
            if (target == nullptr) {
                return core::error_t::no_error();
            }
            named_schema stored_row_schema{context.resource};
            for (const auto& column : target->columns) {
                stored_row_schema.emplace_back(type_from_t{target->name.t, column.type});
            }
            const auto& predicate_parameters = node->check_params() ? node->check_params()->parameters() : parameters;
            validation::expression_context_t predicate_context{context.resource,
                                                               stored_row_schema,
                                                               predicate_parameters,
                                                               context.cast_registry,
                                                               context.function_registry,
                                                               context.execution_context,
                                                               check_expr_allowed_functions(),
                                                               context.column_uses,
                                                               nullptr};
            predicate_context.reg_names = context.reg_names;
            for (auto& [name, predicate] : node->check_predicates()) {
                if (auto error = validation::resolve_expression(predicate, predicate_context); error.contains_error()) {
                    return error;
                }
            }
            return core::error_t::no_error();
        }
    } // namespace

    core::error_t resolve_constraint_predicates(const validation::validation_context_t& context,
                                                node_t* root,
                                                const storage_parameters& parameters) {
        if (root == nullptr) {
            return core::error_t::no_error();
        }
        if (root->type() == node_type::insert_t) {
            if (auto error = bind_predicates(context, reinterpret_cast<node_insert_t*>(root), parameters);
                error.contains_error()) {
                return error;
            }
        } else if (root->type() == node_type::update_t) {
            if (auto error = bind_predicates(context, reinterpret_cast<node_update_t*>(root), parameters);
                error.contains_error()) {
                return error;
            }
        }
        for (const auto& child : root->children()) {
            if (auto error = resolve_constraint_predicates(context, child.get(), parameters); error.contains_error()) {
                return error;
            }
        }
        return core::error_t::no_error();
    }

    namespace {
        // PostgreSQL ATAddForeignKeyConstraint's refusal, met here by a constraint whose column types changed since.
        core::error_t incompatible_fk_key(std::pmr::memory_resource* resource,
                                          const components::catalog::fk_info_t& fk,
                                          std::size_t key) {
            const auto& column = fk.key_columns[key];
            return core::error_t(core::error_code_t::datatype_mismatch,
                                 std::pmr::string{"foreign key constraint cannot be implemented: key columns \"" +
                                                      fk.child_col_names[key] + "\" and \"" + fk.parent_col_names[key] +
                                                      "\" are of incompatible types: " +
                                                      components::catalog::format_type_be(column.child_type) + " and " +
                                                      components::catalog::format_type_be(column.parent_type),
                                                  resource});
        }
    } // namespace

    core::error_t resolve_fk_key_casts(std::pmr::memory_resource* resource,
                                       const components::casts::cast_registry_t& cast_registry,
                                       catalog_resolves_t& resolves) {
        OTB_ZONE_N("validate::resolve_fk_key_casts");
        if (!resolves.constraints) {
            return core::error_t::no_error();
        }
        using components::casts::cast_type;
        for (auto& entry : resolves.constraints->entries()) {
            const bool referencing = entry.direction == components::logical_plan::resolve_direction::referencing;
            for (auto& fk : entry.fks) {
                for (std::size_t key = 0; key < fk.key_columns.size(); ++key) {
                    auto& column = fk.key_columns[key];
                    if (column.child_type == column.parent_type) {
                        continue;
                    }
                    auto to_parent =
                        cast_registry.resolve(column.child_type, column.parent_type, cast_type::assignment);
                    if (!to_parent.has_value()) {
                        return incompatible_fk_key(resource, fk, key);
                    }
                    column.to_parent = std::move(*to_parent);
                    if (!referencing) {
                        continue;
                    }
                    auto to_child = cast_registry.resolve(column.parent_type, column.child_type, cast_type::assignment);
                    if (!to_child.has_value()) {
                        return incompatible_fk_key(resource, fk, key);
                    }
                    column.to_child = std::move(*to_child);
                }
            }
        }
        return core::error_t::no_error();
    }

    namespace impl {
        components::expressions::expression_ptr
        rewrite_multitype_null_checks(std::pmr::memory_resource* resource,
                                      const components::expressions::expression_ptr& expr,
                                      const named_schema& schema) {
            using namespace components::expressions;
            if (!expr || expr->group() != expression_group::compare) {
                return expr;
            }
            auto* cmp = static_cast<compare_expression_t*>(expr.get());
            if (cmp->is_union()) {
                auto rebuilt = make_compare_union_expression(resource, cmp->type());
                for (const auto& ch : cmp->children()) {
                    rebuilt->append_child(rewrite_multitype_null_checks(resource, ch, schema));
                }
                return rebuilt;
            }
            const bool is_nn = cmp->type() == compare_type::is_not_null;
            const bool is_n = cmp->type() == compare_type::is_null;
            if ((!is_nn && !is_n) || !std::holds_alternative<components::expressions::key_t>(cmp->left())) {
                return expr;
            }
            const auto& key = components::expressions::as_key(cmp->left());
            if (key.storage().empty()) {
                return expr;
            }
            const std::string name = key.as_string();
            std::vector<components::types::complex_logical_type> variants;
            for (const auto& c : schema) {
                if (c.type.has_alias() && std::string(c.type.alias()) == name) {
                    variants.push_back(c.type);
                }
            }
            if (variants.empty() && key.absent_ok()) {
                const std::string prefix_slash = name + "/";
                std::vector<components::expressions::key_t> children;
                for (const auto& c : schema) {
                    if (c.type.has_alias() && std::string(c.type.alias()).rfind(prefix_slash, 0) == 0) {
                        components::expressions::key_t ckey(resource, std::string(c.type.alias()));
                        ckey.set_source_element(key.source_element());
                        children.push_back(std::move(ckey));
                    }
                }
                if (children.empty()) {
                    return make_compare_expression(resource, is_nn ? compare_type::all_false : compare_type::all_true);
                }
                auto combined =
                    make_compare_union_expression(resource, is_nn ? compare_type::union_or : compare_type::union_and);
                for (auto& ckey : children) {
                    combined->append_child(make_compare_expression(resource, cmp->type(), ckey, cmp->right()));
                }
                return combined;
            }
            if (variants.size() <= 1) {
                return expr;
            }
            auto combined =
                make_compare_union_expression(resource, is_nn ? compare_type::union_or : compare_type::union_and);
            for (const auto& vt : variants) {
                components::expressions::key_t vkey = key;
                vkey.set_cast_type(vt);
                vkey.set_variant_select(true);
                combined->append_child(make_compare_expression(resource, cmp->type(), vkey, cmp->right()));
            }
            return combined;
        }

        [[nodiscard]] core::result_wrapper_t<named_schema>
        validate_schema(const validation::validation_context_t& context,
                        function_expression_t* expr,
                        const storage_parameters& parameters,
                        const named_schema* schema_left,
                        const named_schema* schema_right,
                        components::compute::function_types_mask allowed_function_types) {
            validation::expression_context_t expression_context{context.resource,
                                                                *schema_left,
                                                                parameters,
                                                                context.cast_registry,
                                                                context.function_registry,
                                                                context.execution_context,
                                                                allowed_function_types,
                                                                context.column_uses,
                                                                context.parameter_types,
                                                                schema_right};
            expression_context.reg_names = context.reg_names;
            expression_ptr expression{expr};
            if (auto error = validation::resolve_expression(expression, expression_context); error.contains_error()) {
                return error;
            }
            named_schema result(context.resource);
            result.emplace_back(type_from_t{expr->result_alias(), expression->result_type()});
            return result;
        }

        [[nodiscard]] core::result_wrapper_t<type_paths> resolve_key_path(std::pmr::memory_resource* resource,
                                                                          param_storage& param,
                                                                          const named_schema& schema,
                                                                          column_uses_t* uses);

        [[nodiscard]] core::result_wrapper_t<type_paths>
        resolve_key_paths_in_group(std::pmr::memory_resource* resource,
                                   std::pmr::vector<param_storage>& params,
                                   const named_schema& schema,
                                   column_uses_t* uses) {
            for (auto& param : params) {
                auto res = resolve_key_path(resource, param, schema, uses);
                if (res.has_error()) {
                    return res;
                }
            }
            return type_paths{resource};
        }

        [[nodiscard]] core::result_wrapper_t<type_paths> resolve_key_path(std::pmr::memory_resource* resource,
                                                                          param_storage& param,
                                                                          const named_schema& schema,
                                                                          column_uses_t* uses) {
            if (std::holds_alternative<components::expressions::key_t>(param)) {
                return find_types(resource, components::expressions::as_key(param), schema, uses);
            } else if (std::holds_alternative<expression_ptr>(param)) {
                auto& sub = components::expressions::as_expr(param);
                if (!sub) {
                    // A null operand slot (e.g. IS NULL's unused right()) would crash sub->group() below.
                    return type_paths{resource};
                }
                if (sub->group() == expression_group::scalar) {
                    auto* scalar = static_cast<scalar_expression_t*>(sub.get());
                    auto res = resolve_key_paths_in_group(resource, scalar->params(), schema, uses);
                    if (res.has_error()) {
                        return res;
                    }
                } else if (sub->group() == expression_group::compare) {
                    auto* cmp = static_cast<compare_expression_t*>(sub.get());
                    if (cmp->is_union()) {
                        for (auto& child : cmp->children()) {
                            param_storage child_param{child};
                            auto res = resolve_key_path(resource, child_param, schema, uses);
                            if (res.has_error()) {
                                return res;
                            }
                        }
                    } else {
                        auto res = resolve_key_path(resource, cmp->left(), schema, uses);
                        if (res.has_error()) {
                            return res;
                        }
                        res = resolve_key_path(resource, cmp->right(), schema, uses);
                        if (res.has_error()) {
                            return res;
                        }
                    }
                }
            }
            return type_paths{resource};
        }

        [[nodiscard]] core::result_wrapper_t<named_schema>
        validate_schema(const validation::validation_context_t& context,
                        compare_expression_t* expr,
                        const storage_parameters& parameters,
                        const named_schema* schema_left,
                        const named_schema* schema_right = nullptr);

        // An output column of the statement that is a $n alone: the type an earlier clause gave the $n, else text
        // (PostgreSQL 18 resolveTargetListUnknowns), which a later clause typing it otherwise makes 42P08.
        core::error_t type_output_parameter(const validation::validation_context_t& context,
                                            const node_t* node,
                                            scalar_expression_t* constant,
                                            core::parameter_id_t slot) {
            auto* types = context.parameter_types;
            if (types == nullptr || !types->holds(slot)) {
                return core::error_t::no_error();
            }
            if (!types->is_output(node)) {
                types->note_read(slot);
                return core::error_t::no_error();
            }
            constant->set_result_type(types->output_column(slot));
            return core::error_t::no_error();
        }

        core::error_t resolve_scalar_output_type(const validation::validation_context_t& context,
                                                 components::expressions::scalar_expression_t* scalar_expr,
                                                 const named_schema& schema,
                                                 const components::logical_plan::storage_parameters& parameters,
                                                 components::compute::function_types_mask allowed_functions,
                                                 const named_schema* schema_right = nullptr,
                                                 bool* saw_reduction = nullptr,
                                                 untyped_literals literals = untyped_literals::become_text) {
            validation::expression_context_t expression_context{context.resource,
                                                                schema,
                                                                parameters,
                                                                context.cast_registry,
                                                                context.function_registry,
                                                                context.execution_context,
                                                                allowed_functions,
                                                                context.column_uses,
                                                                context.parameter_types,
                                                                schema_right};
            expression_context.literals = literals;
            expression_context.reg_names = context.reg_names;
            expression_ptr expression{scalar_expr};
            return validation::resolve_expression(expression, expression_context, saw_reduction);
        }

        [[nodiscard]] core::result_wrapper_t<named_schema>
        validate_schema(const validation::validation_context_t& context,
                        compare_expression_t* expr,
                        const storage_parameters& parameters,
                        const named_schema* schema_left,
                        const named_schema* schema_right) {
            validation::expression_context_t expression_context{
                context.resource,
                *schema_left,
                parameters,
                context.cast_registry,
                context.function_registry,
                context.execution_context,
                components::compute::create_mask(components::compute::function_type_t::vector),
                context.column_uses,
                context.parameter_types,
                schema_right};
            expression_context.reg_names = context.reg_names;
            expression_context.outer_scope = context.outer_scope;
            expression_ptr expression{expr};
            if (auto error = validation::resolve_expression(expression, expression_context); error.contains_error()) {
                return error;
            }
            named_schema result(context.resource);
            result.emplace_back(type_from_t{"", logical_type::BOOLEAN});
            return result;
        }

        // A WHERE / HAVING that is not a comparison (a boolean column, a call, a CASE): any value, required boolean.
        [[nodiscard]] core::error_t resolve_boolean_clause(const validation::validation_context_t& context,
                                                           expression_ptr& clause,
                                                           const storage_parameters& parameters,
                                                           const named_schema* schema_left,
                                                           const named_schema* schema_right = nullptr) {
            validation::expression_context_t predicate_context{
                context.resource,
                *schema_left,
                parameters,
                context.cast_registry,
                context.function_registry,
                context.execution_context,
                components::compute::create_mask(components::compute::function_type_t::vector),
                context.column_uses,
                context.parameter_types,
                schema_right};
            predicate_context.reg_names = context.reg_names;
            predicate_context.required_type = components::types::complex_logical_type{logical_type::BOOLEAN};
            return validation::resolve_expression(clause, predicate_context);
        }

        [[nodiscard]] core::result_wrapper_t<named_schema>
        validate_schema(const validation::validation_context_t& context,
                        node_match_t* node,
                        const storage_parameters& parameters,
                        const named_schema* schema_left,
                        const named_schema* schema_right = nullptr) {
            auto* resource = context.resource;
            if (node->expressions().empty()) {
                const auto* tbl = node->table_metadata();
                if (tbl && tbl->relkind != 'g') {
                    named_schema result(resource);
                    const auto& table_alias =
                        node->result_alias().empty() ? node->target().collection.t : node->result_alias();
                    for (const auto& column : tbl->columns) {
                        result.emplace_back(catalog_column(table_alias, *tbl, column));
                    }
                    return result;
                }
                if (tbl && tbl->relkind == 'g') {
                    named_schema result(resource);
                    for (const auto& column : tbl->columns) {
                        result.emplace_back(catalog_column(node->result_alias().empty() ? node->target().collection.t
                                                                                        : node->result_alias(),
                                                           *tbl,
                                                           column));
                    }
                    return result;
                } else {
                    if (auto level = check_read_levels(resource, context.resolves, node->target());
                        level.contains_error()) {
                        return level;
                    }
                    std::pmr::string msg{"relation \"", resource};
                    msg.append(node->target().to_string());
                    msg.append("\" does not exist");
                    return core::error_t(core::error_code_t::table_not_exists, std::move(msg));
                }
            } else {
                if (node->expressions().size() != 1) {
                    return core::error_t(core::error_code_t::protocol_violation,
                                         std::pmr::string{"a WHERE holds more than one predicate", resource});
                }
                if (node->expressions()[0]->group() == expression_group::compare) {
                    auto* expr = reinterpret_cast<compare_expression_t*>(node->expressions()[0].get());
                    return validate_schema(context, expr, parameters, schema_left, schema_right);
                } else {
                    if (auto error = resolve_boolean_clause(context,
                                                            node->expressions()[0],
                                                            parameters,
                                                            schema_left,
                                                            schema_right);
                        error.contains_error()) {
                        return error;
                    }
                    named_schema predicate_schema{resource};
                    predicate_schema.emplace_back(
                        type_from_t{node->result_alias(),
                                    components::types::complex_logical_type{logical_type::BOOLEAN}});
                    return predicate_schema;
                }
            }
        }

        [[nodiscard]] core::error_t resolve_on_conflict(const validation::validation_context_t& context,
                                                        node_insert_on_conflict_t* statement,
                                                        const storage_parameters& parameters) {
            auto* resource = context.resource;
            auto& on_conflict = statement->on_conflict();
            const auto* node = statement->insert();
            const auto* table = node->table_metadata();
            if (!table) {
                return core::error_t(
                    core::error_code_t::table_not_exists,
                    std::pmr::string{"relation \"" + node->target().to_string() + "\" does not exist", resource});
            }
            if (table->relkind == 'g') {
                return core::error_t(
                    core::error_code_t::unimplemented_yet,
                    std::pmr::string{"ON CONFLICT is not supported on a table without a fixed schema", resource});
            }
            named_schema table_schema(resource);
            for (const auto& column : table->columns) {
                table_schema.emplace_back(
                    type_from_t{node->result_alias().empty() ? table->name.t : node->result_alias(), column.type});
            }
            // Read from the resolved constraints: enrich stamps them onto the node only after validation.
            const auto* constraints =
                context.resolves ? context.resolves->constraints_for(table->table_oid, resolve_direction::outgoing)
                                 : nullptr;
            std::vector<unique_key_t> no_keys;
            const auto& unique_keys = constraints ? constraints->unique_constraints : no_keys;
            if (on_conflict.action == on_conflict_action_t::do_update && on_conflict.constraint_name.empty() &&
                on_conflict.target_columns.empty()) {
                return core::error_t(core::error_code_t::sql_parse_error,
                                     std::pmr::string{"ON CONFLICT DO UPDATE requires a conflict target: a column "
                                                      "list or ON CONSTRAINT",
                                                      resource});
            }
            std::vector<std::vector<std::string>> arbiters;
            if (!on_conflict.constraint_name.empty()) {
                std::string_view wanted{on_conflict.constraint_name};
                for (const auto& key : unique_keys) {
                    if (std::string_view{key.name} == wanted) {
                        arbiters.push_back(key.columns);
                    }
                }
                if (arbiters.empty()) {
                    const bool named =
                        constraints && std::any_of(constraints->constraint_oids.begin(),
                                                   constraints->constraint_oids.end(),
                                                   [wanted](const auto& held) { return held.first == wanted; });
                    if (named) {
                        return core::error_t(
                            core::error_code_t::wrong_object_type,
                            std::pmr::string{"constraint in ON CONFLICT clause has no associated index", resource});
                    }
                    std::pmr::string what{"constraint \"", resource};
                    what += on_conflict.constraint_name;
                    what += "\" for table \"";
                    what += table->name.t;
                    what += "\" does not exist";
                    return core::error_t(core::error_code_t::undefined_object, std::move(what));
                }
            } else if (!on_conflict.target_columns.empty()) {
                std::set<std::string_view> target(on_conflict.target_columns.begin(), on_conflict.target_columns.end());
                for (const auto& key : unique_keys) {
                    if (std::set<std::string_view>(key.columns.begin(), key.columns.end()) == target) {
                        arbiters.push_back(key.columns);
                    }
                }
                if (arbiters.empty()) {
                    return core::error_t(core::error_code_t::invalid_column_reference,
                                         std::pmr::string{"ON CONFLICT: no UNIQUE or PRIMARY KEY constraint matches "
                                                          "the conflict target",
                                                          resource});
                }
            } else {
                arbiters = unique_key_columns(unique_keys);
            }
            if (on_conflict.target_where) {
                auto match = make_node_match(resource, node->target(), on_conflict.target_where);
                if (auto checked = validate_schema(context, match.get(), parameters, &table_schema);
                    checked.has_error()) {
                    return checked.error();
                }
            }
            on_conflict.arbiter_groups = std::move(arbiters);
            return core::error_t::no_error();
        }

        components::expressions::key_t* read_column(const expression_ptr& column) {
            if (!column || column->group() != expression_group::scalar) {
                return nullptr;
            }
            auto* field = static_cast<scalar_expression_t*>(column.get());
            if (field->type() != scalar_type::get_field) {
                return nullptr;
            }
            if (field->params().empty()) {
                return &field->key();
            }
            if (!components::expressions::is_key(field->params().front())) {
                return nullptr;
            }
            return &components::expressions::as_key(field->params().front());
        }

        core::error_t column_read_without_a_column(std::pmr::memory_resource* resource) {
            return core::error_t(core::error_code_t::protocol_violation,
                                 std::pmr::string{"a column read holds an operand that is not a column", resource});
        }

        bool is_bare_name(const components::expressions::key_t& key) {
            return key.storage().size() == 1 && !key.has_qualifier() && key.storage().front() != "*";
        }

        std::string_view output_name(const expression_ptr& column) {
            if (column->key().is_null()) {
                return {};
            }
            return column->key().storage().back();
        }

        std::string spelled(const components::expressions::key_t& key) {
            return key.has_qualifier() ? std::string(key.qualifier()) + "." + key.as_string() : key.as_string();
        }

        column_path single_path(std::pmr::memory_resource* resource, size_t index) {
            column_path path(resource);
            path.push_back(index);
            return path;
        }

        core::error_t ambiguous_order_key(std::pmr::memory_resource* resource,
                                          const components::expressions::key_t& key) {
            return core::error_t(core::error_code_t::ambiguous_column,
                                 std::pmr::string{"ORDER BY \"" + key.as_string() + "\" is ambiguous", resource});
        }

        core::error_t position_out_of_range(std::pmr::memory_resource* resource) {
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{"ORDER BY position is out of range of the select list", resource});
        }

        core::error_t not_in_distinct_list(std::pmr::memory_resource* resource) {
            return core::error_t(
                core::error_code_t::sql_parse_error,
                std::pmr::string{"for SELECT DISTINCT, ORDER BY expressions must appear in select list", resource});
        }

        [[nodiscard]] core::error_t sort_operand_as_expression(std::pmr::memory_resource* resource,
                                                               sort_expression_t* sort_key) {
            if (components::expressions::is_parameter(sort_key->operand())) {
                auto constant = make_scalar_expression(resource, scalar_type::constant);
                constant->append_param(sort_key->operand());
                sort_key->set_operand(expression_ptr{std::move(constant)});
            }
            if (!components::expressions::is_expr(sort_key->operand()) ||
                !components::expressions::as_expr(sort_key->operand())) {
                return core::error_t(core::error_code_t::protocol_violation,
                                     std::pmr::string{"ORDER BY key is neither a column nor an expression", resource});
            }
            return core::error_t::no_error();
        }

        bool calls_volatile(const param_storage& operand);

        bool calls_volatile(const expression_ptr& expression) {
            if (!expression) {
                return false;
            }
            auto any = [](const auto& operands) {
                return std::any_of(operands.begin(), operands.end(), [](const auto& operand) {
                    return calls_volatile(operand);
                });
            };
            switch (expression->group()) {
                case expression_group::function: {
                    const auto* call = static_cast<const function_expression_t*>(expression.get());
                    return call->volatility() == components::compute::volatility_t::volatile_ || any(call->args());
                }
                case expression_group::scalar:
                    return any(static_cast<const scalar_expression_t*>(expression.get())->params());
                case expression_group::aggregate:
                    return any(static_cast<const aggregate_expression_t*>(expression.get())->params());
                case expression_group::cast:
                    return calls_volatile(
                        static_cast<const components::expressions::cast_expression_t*>(expression.get())->child());
                case expression_group::compare: {
                    const auto* compare = static_cast<const compare_expression_t*>(expression.get());
                    return calls_volatile(compare->left()) || calls_volatile(compare->right()) ||
                           any(compare->children());
                }
                case expression_group::sort:
                    return calls_volatile(static_cast<const sort_expression_t*>(expression.get())->operand());
                case expression_group::invalid:
                    return true;
            }
            return true;
        }

        bool calls_volatile(const param_storage& operand) {
            return components::expressions::is_expr(operand) &&
                   calls_volatile(components::expressions::as_expr(operand));
        }

        bool is_constant_order_key(const expression_ptr& expression) {
            return expression->cardinality() == cardinality_t::constant && !calls_volatile(expression);
        }

        void erase_dropped_order_keys(node_sort_t* sort) {
            auto& keys = sort->expressions();
            keys.erase(std::remove_if(keys.begin(), keys.end(), [](const expression_ptr& key) { return !key; }),
                       keys.end());
        }

        void erase_constant_distinct_on_keys(std::pmr::memory_resource* resource,
                                             node_aggregate_t* aggregate,
                                             const std::pmr::vector<size_t>& constant) {
            if (constant.empty()) {
                return;
            }
            auto& keys = aggregate->distinct_on_keys();
            for (auto index = constant.rbegin(); index != constant.rend(); ++index) {
                keys.erase(keys.begin() + static_cast<ptrdiff_t>(*index));
            }
            if (!keys.empty()) {
                return;
            }
            for (auto& child : aggregate->children()) {
                if (child->type() != node_type::limit_t) {
                    continue;
                }
                auto* limit = static_cast<components::logical_plan::node_limit_t*>(child.get());
                const auto& window = limit->limit();
                if (window.validate(resource).contains_error()) {
                    return;
                }
                aggregate->set_distinct(false);
                const int64_t count =
                    window.offset() > 0 ? 0 : (window.has_count() ? std::min<int64_t>(window.count(), 1) : 1);
                limit->set_limit(components::logical_plan::limit_t(count));
                return;
            }
            aggregate->set_distinct(false);
            aggregate->append_child(
                components::logical_plan::make_node_limit(resource, components::logical_plan::limit_t(1)));
        }

        [[nodiscard]] core::error_t resolve_scalar_order_entry(const validation::validation_context_t& context,
                                                               const expression_ptr& entry,
                                                               const named_schema& schema,
                                                               const storage_parameters& parameters) {
            if (entry->group() != expression_group::scalar) {
                return core::error_t(
                    core::error_code_t::protocol_violation,
                    std::pmr::string{"ORDER BY holds an entry that is not a sort key", context.resource});
            }
            return resolve_scalar_output_type(
                context,
                static_cast<scalar_expression_t*>(entry.get()),
                schema,
                parameters,
                components::compute::create_mask(components::compute::function_type_t::vector));
        }

        template<typename NameOf, typename Same>
        [[nodiscard]] core::result_wrapper_t<std::optional<size_t>>
        find_output_by_name(std::pmr::memory_resource* resource,
                            const components::expressions::key_t& key,
                            size_t visible,
                            const NameOf& name_of,
                            const Same& same) {
            std::optional<size_t> found;
            for (size_t index = 0; index < visible; ++index) {
                if (name_of(index) != key.storage().front()) {
                    continue;
                }
                if (!found.has_value()) {
                    found = index;
                } else if (!same(*found, index)) {
                    return ambiguous_order_key(resource, key);
                }
            }
            return found;
        }

        [[nodiscard]] core::error_t bind_ungrouped_order(const validation::validation_context_t& context,
                                                         node_aggregate_t* aggregate,
                                                         node_sort_t* sort,
                                                         node_select_t* select,
                                                         const named_schema& incoming,
                                                         const storage_parameters& parameters,
                                                         std::pmr::vector<complex_logical_type>& computed_types) {
            auto* resource = context.resource;
            const size_t width = incoming.size();
            const bool distinct = aggregate->is_distinct() && aggregate->distinct_on_keys().empty();
            const size_t visible = select ? select->expressions().size() - select->hidden_count : width;
            std::pmr::vector<expression_ptr> written(resource);
            if (select) {
                written.assign(select->expressions().begin(),
                               select->expressions().begin() + static_cast<ptrdiff_t>(visible));
            }
            std::pmr::vector<expression_ptr> computed(resource);
            bool keep_computed_keys = false;
            validation::expression_context_t row_context{
                resource,
                incoming,
                parameters,
                context.cast_registry,
                context.function_registry,
                context.execution_context,
                components::compute::create_mask(components::compute::function_type_t::vector),
                context.column_uses,
                context.parameter_types};
            row_context.reg_names = context.reg_names;

            auto input_path_of = [&](const components::expressions::key_t& read,
                                     components::expressions::key_t& out) -> core::error_t {
                out = components::expressions::key_t{read, resource};
                if (!out.path().empty()) {
                    return core::error_t::no_error();
                }
                auto found = validation::find_types(resource, out, incoming, context.column_uses);
                return found.has_error() ? found.error() : core::error_t::no_error();
            };
            auto name_of = [&](size_t index) -> std::string_view { return output_name(written[index]); };
            auto same = [&](size_t left, size_t right) -> bool {
                const auto* left_read = read_column(written[left]);
                const auto* right_read = read_column(written[right]);
                if (left_read == nullptr || right_read == nullptr) {
                    return left_read == right_read &&
                           components::expressions::same_computation(written[left], written[right], parameters);
                }
                components::expressions::key_t left_key{resource};
                components::expressions::key_t right_key{resource};
                if (input_path_of(*left_read, left_key).contains_error() ||
                    input_path_of(*right_read, right_key).contains_error()) {
                    return false;
                }
                return left_key.path() == right_key.path();
            };
            auto output_operand = [&](size_t index, param_storage& operand) -> core::result_wrapper_t<bool> {
                if (!select) {
                    const auto& column = incoming[index];
                    components::expressions::key_t key{resource,
                                                       column.type.has_alias() ? column.type.alias() : std::string{}};
                    key.set_path(single_path(resource, index));
                    operand = std::move(key);
                    return true;
                }
                auto& column = select->expressions()[index];
                if (const auto* read = read_column(column)) {
                    if (!read->path().empty() && read->path().front() >= width) {
                        operand = components::expressions::key_t{*read, resource};
                        return true;
                    }
                    components::expressions::key_t key{resource};
                    RETURN_IF_ERROR(input_path_of(*read, key));
                    operand = std::move(key);
                    return true;
                }
                if (column->group() == expression_group::scalar) {
                    RETURN_IF_ERROR(validation::resolve_expression(column, row_context));
                }
                if (is_constant_order_key(column)) {
                    return false;
                }
                computed.push_back(column);
                operand = param_storage{column};
                if (column->group() == expression_group::scalar &&
                    static_cast<scalar_expression_t*>(column.get())->type() == scalar_type::constant) {
                    return true;
                }
                components::expressions::key_t reference{resource, column->key().as_string()};
                reference.set_path(single_path(resource, width + computed.size() - 1));
                column = make_scalar_expression(resource, scalar_type::get_field, reference);
                keep_computed_keys = true;
                return true;
            };
            auto shown_by_select = [&](const components::expressions::key_t& key) -> bool {
                if (!select) {
                    return true;
                }
                for (size_t index = 0; index < visible; ++index) {
                    const auto* read = read_column(written[index]);
                    components::expressions::key_t shown{resource};
                    if (read != nullptr && !input_path_of(*read, shown).contains_error() &&
                        shown.path() == key.path()) {
                        return true;
                    }
                }
                return false;
            };

            if (sort) {
                for (auto& entry : sort->expressions()) {
                    if (entry->group() != expression_group::sort) {
                        RETURN_IF_ERROR(resolve_scalar_order_entry(context, entry, incoming, parameters));
                        continue;
                    }
                    auto* sort_key = static_cast<sort_expression_t*>(entry.get());
                    if (sort_key->ordinal() != 0) {
                        if (sort_key->ordinal() > visible) {
                            return position_out_of_range(resource);
                        }
                        VALUE_OR_RETURN(auto kept, output_operand(sort_key->ordinal() - 1, sort_key->operand()));
                        if (!kept) {
                            entry = nullptr;
                            continue;
                        }
                        sort_key->set_ordinal(0);
                        continue;
                    }
                    if (components::expressions::is_key(sort_key->operand())) {
                        auto& key = components::expressions::as_key(sort_key->operand());
                        if (select && is_bare_name(key)) {
                            VALUE_OR_RETURN(auto found, find_output_by_name(resource, key, visible, name_of, same));
                            if (found.has_value()) {
                                VALUE_OR_RETURN(auto kept, output_operand(*found, sort_key->operand()));
                                if (!kept) {
                                    entry = nullptr;
                                }
                                continue;
                            }
                        }
                        auto found = validation::find_types(resource, key, incoming, context.column_uses);
                        if (found.has_error()) {
                            return found.error();
                        }
                        if (distinct && !shown_by_select(key)) {
                            return not_in_distinct_list(resource);
                        }
                        continue;
                    }
                    RETURN_IF_ERROR(sort_operand_as_expression(resource, sort_key));
                    auto& expression = components::expressions::as_expr(sort_key->operand());
                    RETURN_IF_ERROR(validation::resolve_expression(expression, row_context));
                    std::optional<size_t> same_column;
                    for (size_t index = 0; index < visible && select; ++index) {
                        if (read_column(written[index]) == nullptr &&
                            components::expressions::same_computation(expression, written[index], parameters)) {
                            same_column = index;
                            break;
                        }
                    }
                    if (!same_column.has_value() && distinct) {
                        return not_in_distinct_list(resource);
                    }
                    if (is_constant_order_key(expression)) {
                        entry = nullptr;
                        continue;
                    }
                    if (same_column.has_value()) {
                        VALUE_OR_RETURN(auto kept, output_operand(*same_column, sort_key->operand()));
                        if (!kept) {
                            entry = nullptr;
                        }
                        continue;
                    }
                    computed.push_back(expression);
                }
                erase_dropped_order_keys(sort);
            }

            std::pmr::vector<size_t> constant_on_keys(resource);
            for (size_t on_index = 0; on_index < aggregate->distinct_on_keys().size(); ++on_index) {
                auto& on_key = aggregate->distinct_on_keys()[on_index];
                if (select && is_bare_name(on_key)) {
                    VALUE_OR_RETURN(auto found, find_output_by_name(resource, on_key, visible, name_of, same));
                    if (found.has_value()) {
                        auto& column = select->expressions()[*found];
                        const auto* read = read_column(column);
                        if (read == nullptr && column->group() == expression_group::scalar) {
                            RETURN_IF_ERROR(validation::resolve_expression(column, row_context));
                        }
                        if (read == nullptr && is_constant_order_key(column)) {
                            constant_on_keys.push_back(on_index);
                            continue;
                        }
                        if (read == nullptr) {
                            return core::error_t(core::error_code_t::unimplemented_yet,
                                                 std::pmr::string{"DISTINCT ON a computed column of the select list "
                                                                  "is supported only when ORDER BY sorts on it",
                                                                  resource});
                        }
                        components::expressions::key_t shown{resource};
                        RETURN_IF_ERROR(input_path_of(*read, shown));
                        on_key.set_path(column_path{shown.path(), on_key.resource()});
                        continue;
                    }
                }
                auto found = validation::find_types(resource, on_key, incoming, context.column_uses);
                if (found.has_error()) {
                    return found.error();
                }
            }
            erase_constant_distinct_on_keys(resource, aggregate, constant_on_keys);

            if (sort) {
                sort->set_keep_computed_keys(keep_computed_keys);
            }
            computed_types.clear();
            for (const auto& expression : computed) {
                auto type = expression->result_type();
                if (!expression->key().is_null()) {
                    type.set_alias(expression->key().as_string());
                }
                computed_types.push_back(std::move(type));
            }
            return core::error_t::no_error();
        }

        struct group_output_t {
            column_path source;
            expression_ptr expression;
        };

        [[nodiscard]] core::error_t bind_grouped_order(const validation::validation_context_t& context,
                                                       const node_t* node,
                                                       node_aggregate_t* aggregate,
                                                       node_group_t* group,
                                                       node_sort_t* sort,
                                                       node_select_t* select,
                                                       const named_schema& incoming,
                                                       const named_schema& grouping,
                                                       const std::pmr::vector<validation::precomputed_column_t>& keys,
                                                       named_schema& result,
                                                       std::pmr::vector<group_output_t>& outputs,
                                                       const storage_parameters& parameters) {
            auto* resource = context.resource;
            const bool distinct = aggregate->is_distinct() && aggregate->distinct_on_keys().empty();
            const size_t shown = result.size();
            std::pmr::vector<size_t> visible(resource);
            if (select) {
                for (size_t index = 0; index < select->expressions().size() - select->hidden_count; ++index) {
                    const auto* read = read_column(select->expressions()[index]);
                    const bool reads_output =
                        read != nullptr && !read->path().empty() && read->path().front() < result.size();
                    visible.push_back(reads_output ? read->path().front() : SIZE_MAX);
                }
            } else {
                for (size_t index = 0; index < result.size(); ++index) {
                    visible.push_back(index);
                }
            }
            auto name_of_output = [&](size_t index) -> std::string_view {
                return index < result.size() && result[index].type.has_alias()
                           ? std::string_view{result[index].type.alias()}
                           : std::string_view{};
            };
            auto output_key = [&](size_t index) {
                components::expressions::key_t key{resource, std::string{name_of_output(index)}};
                key.set_path(single_path(resource, index));
                return key;
            };
            auto name_of = [&](size_t index) { return name_of_output(visible[index]); };
            auto same = [&](size_t left, size_t right) {
                if (visible[left] == SIZE_MAX || visible[right] == SIZE_MAX) {
                    return false;
                }
                const auto& left_source = outputs[visible[left]].source;
                return visible[left] == visible[right] ||
                       (!left_source.empty() && left_source == outputs[visible[right]].source);
            };
            auto is_visible = [&](size_t index) {
                return std::find(visible.begin(), visible.end(), index) != visible.end();
            };
            auto constant_output = [&](size_t index) {
                return index < outputs.size() && outputs[index].expression &&
                       is_constant_order_key(outputs[index].expression);
            };

            auto bind_input_key = [&](const components::expressions::key_t& key,
                                      components::expressions::key_t& bound) -> core::error_t {
                components::expressions::key_t input{key, resource};
                auto found = validation::find_types(resource, input, grouping, context.column_uses);
                if (found.has_error()) {
                    return found.error();
                }
                for (size_t index = 0; index < outputs.size(); ++index) {
                    if (!outputs[index].source.empty() && outputs[index].source == input.path()) {
                        bound = output_key(index);
                        return core::error_t::no_error();
                    }
                }
                const bool grouping_key =
                    input.path().front() >= incoming.size() ||
                    std::any_of(group->expressions().begin(), group->expressions().end(), [&](const auto& expr) {
                        if (expr->group() != expression_group::scalar) {
                            return false;
                        }
                        const auto* marker = static_cast<const scalar_expression_t*>(expr.get());
                        return marker->type() == scalar_type::group_field && marker->params().empty() &&
                               marker->key().path() == input.path();
                    });
                if (!grouping_key) {
                    return core::error_t(core::error_code_t::sql_parse_error,
                                         std::pmr::string{"column \"" + spelled(key) +
                                                              "\" must appear in the GROUP BY clause or be used in "
                                                              "an aggregate function",
                                                          resource});
                }
                group->append_expression(make_scalar_expression(resource, scalar_type::get_field, input));
                result.emplace_back(type_from_t{node->result_alias(), found.value().front().type});
                outputs.push_back(group_output_t{column_path{input.path(), resource}, nullptr});
                bound = output_key(result.size() - 1);
                return core::error_t::no_error();
            };
            auto bind_key = [&](const components::expressions::key_t& key,
                                components::expressions::key_t& bound) -> core::error_t {
                if (is_bare_name(key)) {
                    VALUE_OR_RETURN(auto found, find_output_by_name(resource, key, visible.size(), name_of, same));
                    if (found.has_value() && visible[*found] != SIZE_MAX) {
                        bound = output_key(visible[*found]);
                        return core::error_t::no_error();
                    }
                    for (size_t index = 0; index < shown; ++index) {
                        if (name_of_output(index) == key.storage().front()) {
                            bound = output_key(index);
                            return core::error_t::no_error();
                        }
                    }
                }
                return bind_input_key(key, bound);
            };
            validation::expression_context_t projection_context{
                resource,
                grouping,
                parameters,
                context.cast_registry,
                context.function_registry,
                context.execution_context,
                components::compute::create_mask(components::compute::function_type_t::vector,
                                                 components::compute::function_type_t::aggregate),
                context.column_uses,
                context.parameter_types,
                nullptr,
                &keys};
            projection_context.reg_names = context.reg_names;
            auto bind_aggregate = [&](const expression_ptr& aggregate_expr,
                                      components::expressions::key_t& bound) -> core::error_t {
                for (size_t index = 0; index < outputs.size(); ++index) {
                    if (outputs[index].expression &&
                        outputs[index].expression->group() == expression_group::aggregate &&
                        components::expressions::same_computation(aggregate_expr,
                                                                  outputs[index].expression,
                                                                  parameters)) {
                        bound = output_key(index);
                        return core::error_t::no_error();
                    }
                }
                group->append_expression(aggregate_expr);
                auto type = aggregate_expr->result_type();
                if (!aggregate_expr->key().is_null()) {
                    type.set_alias(aggregate_expr->key().as_string());
                }
                result.emplace_back(type_from_t{node->result_alias(), std::move(type)});
                outputs.push_back(group_output_t{column_path{resource}, aggregate_expr});
                bound = output_key(result.size() - 1);
                return core::error_t::no_error();
            };
            auto bind_operand = [&](auto& self, auto& target) -> core::error_t {
                expression_ptr expr;
                if constexpr (std::is_same_v<std::decay_t<decltype(target)>, param_storage>) {
                    if (components::expressions::is_key(target)) {
                        components::expressions::key_t bound{resource};
                        RETURN_IF_ERROR(bind_input_key(components::expressions::as_key(target), bound));
                        target = std::move(bound);
                        return core::error_t::no_error();
                    }
                    if (!components::expressions::is_expr(target)) {
                        return core::error_t::no_error();
                    }
                    expr = components::expressions::as_expr(target);
                } else {
                    expr = target;
                }
                if (expr->group() == expression_group::aggregate) {
                    components::expressions::key_t bound{resource};
                    RETURN_IF_ERROR(bind_aggregate(expr, bound));
                    if constexpr (std::is_same_v<std::decay_t<decltype(target)>, param_storage>) {
                        target = std::move(bound);
                    } else {
                        auto read = make_scalar_expression(resource, scalar_type::get_field, bound);
                        read->set_result_type(expr->result_type());
                        target = std::move(read);
                    }
                    return core::error_t::no_error();
                }
                switch (expr->group()) {
                    case expression_group::scalar: {
                        auto* scalar = static_cast<scalar_expression_t*>(expr.get());
                        if (scalar->type() == scalar_type::get_field && scalar->params().empty()) {
                            components::expressions::key_t bound{resource};
                            RETURN_IF_ERROR(bind_input_key(scalar->key(), bound));
                            scalar->key() = std::move(bound);
                            return core::error_t::no_error();
                        }
                        for (auto& param : scalar->params()) {
                            RETURN_IF_ERROR(self(self, param));
                        }
                        return core::error_t::no_error();
                    }
                    case expression_group::function:
                        for (auto& arg : static_cast<function_expression_t*>(expr.get())->args()) {
                            RETURN_IF_ERROR(self(self, arg));
                        }
                        return core::error_t::no_error();
                    case expression_group::cast:
                        return self(self,
                                    static_cast<components::expressions::cast_expression_t*>(expr.get())->child());
                    case expression_group::compare: {
                        auto* compare = static_cast<compare_expression_t*>(expr.get());
                        RETURN_IF_ERROR(self(self, compare->left()));
                        RETURN_IF_ERROR(self(self, compare->right()));
                        for (auto& child : compare->children()) {
                            RETURN_IF_ERROR(self(self, child));
                        }
                        return core::error_t::no_error();
                    }
                    default:
                        return core::error_t(
                            core::error_code_t::protocol_violation,
                            std::pmr::string{"ORDER BY holds an expression it cannot bind to the groups", resource});
                }
            };

            if (sort) {
                for (auto& entry : sort->expressions()) {
                    if (entry->group() != expression_group::sort) {
                        RETURN_IF_ERROR(resolve_scalar_order_entry(context, entry, result, parameters));
                        continue;
                    }
                    auto* sort_key = static_cast<sort_expression_t*>(entry.get());
                    if (sort_key->ordinal() != 0) {
                        if (sort_key->ordinal() > visible.size()) {
                            return position_out_of_range(resource);
                        }
                        if (visible[sort_key->ordinal() - 1] == SIZE_MAX) {
                            return core::error_t(core::error_code_t::unimplemented_yet,
                                                 std::pmr::string{"ORDER BY position over a column computed after "
                                                                  "grouping is not supported",
                                                                  resource});
                        }
                        if (constant_output(visible[sort_key->ordinal() - 1])) {
                            entry = nullptr;
                            continue;
                        }
                        sort_key->set_operand(output_key(visible[sort_key->ordinal() - 1]));
                        sort_key->set_ordinal(0);
                        continue;
                    }
                    if (components::expressions::is_key(sort_key->operand())) {
                        components::expressions::key_t bound{resource};
                        RETURN_IF_ERROR(bind_key(components::expressions::as_key(sort_key->operand()), bound));
                        if (distinct && !is_visible(bound.path().front())) {
                            return not_in_distinct_list(resource);
                        }
                        if (constant_output(bound.path().front())) {
                            entry = nullptr;
                            continue;
                        }
                        sort_key->set_operand(std::move(bound));
                        continue;
                    }
                    RETURN_IF_ERROR(sort_operand_as_expression(resource, sort_key));
                    auto& expression = components::expressions::as_expr(sort_key->operand());
                    RETURN_IF_ERROR(validation::resolve_expression(expression, projection_context));
                    const auto same_output = std::find_if(visible.begin(), visible.end(), [&](size_t index) {
                        return index != SIZE_MAX && outputs[index].expression &&
                               components::expressions::same_computation(expression,
                                                                         outputs[index].expression,
                                                                         parameters);
                    });
                    if (same_output == visible.end() && distinct) {
                        return not_in_distinct_list(resource);
                    }
                    if (is_constant_order_key(expression)) {
                        entry = nullptr;
                        continue;
                    }
                    if (same_output != visible.end()) {
                        sort_key->set_operand(output_key(*same_output));
                        continue;
                    }
                    RETURN_IF_ERROR(bind_operand(bind_operand, sort_key->operand()));
                }
                erase_dropped_order_keys(sort);
            }
            std::pmr::vector<size_t> constant_on_keys(resource);
            for (size_t on_index = 0; on_index < aggregate->distinct_on_keys().size(); ++on_index) {
                auto& on_key = aggregate->distinct_on_keys()[on_index];
                components::expressions::key_t bound{resource};
                RETURN_IF_ERROR(bind_key(on_key, bound));
                if (constant_output(bound.path().front())) {
                    constant_on_keys.push_back(on_index);
                    continue;
                }
                on_key.set_path(column_path{bound.path(), on_key.resource()});
            }
            erase_constant_distinct_on_keys(resource, aggregate, constant_on_keys);
            if (result.size() > shown && !select) {
                aggregate->set_output_width(shown);
            }
            return core::error_t::no_error();
        }

        [[nodiscard]] core::error_t check_order_keys_bound(std::pmr::memory_resource* resource,
                                                           const node_sort_t* node) {
            for (const auto& entry : node->expressions()) {
                if (entry->group() != expression_group::sort) {
                    continue;
                }
                const auto* sort_key = static_cast<const sort_expression_t*>(entry.get());
                const auto& operand = sort_key->operand();
                const bool bound =
                    components::expressions::is_key(operand)
                        ? !components::expressions::as_key(operand).path().empty()
                        : components::expressions::is_expr(operand) &&
                              components::expressions::as_expr(operand)->result_type().type() != logical_type::INVALID;
                if (sort_key->ordinal() != 0 || !bound) {
                    return core::error_t(core::error_code_t::protocol_violation,
                                         std::pmr::string{"ORDER BY key is not bound to a column", resource});
                }
            }
            return core::error_t::no_error();
        }

        [[nodiscard]] core::error_t
        resolve_returning_columns(const validation::validation_context_t& context,
                                  std::pmr::vector<expression_ptr>* returning,
                                  const named_schema* schema_left,
                                  const named_schema* schema_right,
                                  const components::logical_plan::storage_parameters& parameters) {
            auto* resource = context.resource;
            auto& exprs = *returning;
            for (size_t idx = 0; idx < exprs.size();) {
                if (!exprs[idx]) {
                    idx++;
                    continue;
                }
                if (exprs[idx]->group() != expression_group::scalar) {
                    validation::expression_context_t expression_context{
                        resource,
                        *schema_left,
                        parameters,
                        context.cast_registry,
                        context.function_registry,
                        context.execution_context,
                        components::compute::create_mask(components::compute::function_type_t::vector),
                        context.column_uses,
                        context.parameter_types,
                        schema_right};
                    expression_context.reg_names = context.reg_names;
                    // RETURNING is the statement's result.
                    expression_context.reg_as_text = true;
                    if (auto error = validation::resolve_expression(exprs[idx], expression_context);
                        error.contains_error()) {
                        return error;
                    }
                    idx++;
                    continue;
                }
                auto* scalar_expr = static_cast<scalar_expression_t*>(exprs[idx].get());
                switch (scalar_expr->type()) {
                    case scalar_type::get_field: {
                        auto* key_read = read_column(exprs[idx]);
                        if (key_read == nullptr) {
                            return column_read_without_a_column(resource);
                        }
                        auto& key = *key_read;
                        if (key.path().empty()) {
                            auto res = validate_key(resource, key, schema_left, schema_right, context.column_uses);
                            if (res.has_error()) {
                                return res.error();
                            }
                        }
                        idx++;
                        break;
                    }
                    case scalar_type::star_expand: {
                        auto& star_key = scalar_expr->key();
                        if (star_key.storage().empty() || star_key.storage().front() == "*") {
                            idx++;
                            break;
                        }
                        auto field = validate_key(resource, star_key, schema_left, schema_right, context.column_uses);
                        if (field.has_error()) {
                            return field.error();
                        }
                        auto& field_paths = field.value();
                        exprs.erase(exprs.begin() + static_cast<ptrdiff_t>(idx));
                        for (size_t j = 0; j < field_paths.size(); j++) {
                            components::expressions::key_t new_key(resource);
                            if (field_paths[j].type.has_alias()) {
                                new_key.storage().push_back(std::pmr::string(field_paths[j].type.alias(), resource));
                            }
                            new_key.set_path(field_paths[j].path);
                            exprs.insert(exprs.begin() + static_cast<ptrdiff_t>(idx + j),
                                         make_scalar_expression(resource, scalar_type::get_field, new_key));
                        }
                        idx += field_paths.size();
                        break;
                    }
                    case scalar_type::constant:
                        idx++;
                        break;
                    default: {
                        auto resolve_error = resolve_scalar_output_type(
                            context,
                            scalar_expr,
                            *schema_left,
                            parameters,
                            components::compute::create_mask(components::compute::function_type_t::vector),
                            schema_right,
                            nullptr);
                        if (resolve_error.contains_error()) {
                            return resolve_error;
                        }
                        idx++;
                        break;
                    }
                }
            }
            return core::error_t::no_error();
        }

        // The column a resolved RETURNING column read reads, through its path.
        complex_logical_type returned_column_type(const components::expressions::key_t& key,
                                                  const named_schema* schema_left,
                                                  const named_schema* schema_right) {
            if (key.path().empty()) {
                return complex_logical_type{logical_type::INVALID};
            }
            // A right column's path counts past every left column.
            size_t column = key.path().front();
            const named_schema* schema = schema_left;
            if (column >= schema_left->size() && schema_right != nullptr) {
                column -= schema_left->size();
                schema = schema_right;
            }
            if (column >= schema->size()) {
                return complex_logical_type{logical_type::INVALID};
            }
            complex_logical_type type = (*schema)[column].type;
            for (size_t depth = 1; depth < key.path().size(); depth++) {
                type = type.type() == logical_type::STRUCT ? type.child_types()[key.path()[depth]] : type.child_type();
            }
            return type;
        }

        // The columns a resolved RETURNING list answers, as the DML operator projects them: a bare `*` is the
        // columns of the written table, an output $n alone is text.
        [[nodiscard]] core::result_wrapper_t<named_schema>
        returning_schema(const validation::validation_context_t& context,
                         const node_t* node,
                         const std::pmr::vector<expression_ptr>& returning,
                         const named_schema* schema_left,
                         const named_schema* schema_right,
                         const components::logical_plan::storage_parameters& parameters) {
            named_schema schema(context.resource);
            for (const auto& expression : returning) {
                if (!expression) {
                    continue;
                }
                complex_logical_type type{logical_type::INVALID};
                if (expression->group() == expression_group::scalar) {
                    auto* scalar = static_cast<scalar_expression_t*>(expression.get());
                    if (scalar->type() == scalar_type::star_expand) {
                        for (const auto& column : *schema_left) {
                            schema.push_back(column);
                        }
                        continue;
                    }
                    if (scalar->type() == scalar_type::get_field) {
                        const auto* key = read_column(expression);
                        if (key == nullptr) {
                            return column_read_without_a_column(context.resource);
                        }
                        type = returned_column_type(*key, schema_left, schema_right);
                    } else if (scalar->type() == scalar_type::constant && !scalar->params().empty() &&
                               components::expressions::is_parameter(scalar->params().front())) {
                        const auto slot = components::expressions::as_parameter(scalar->params().front());
                        RETURN_IF_ERROR(type_output_parameter(context, node, scalar, slot));
                        type = validation::is_stamped(scalar->result_type()) ? scalar->result_type()
                                                                             : parameters.type(slot);
                    } else {
                        type = expression->result_type();
                    }
                } else {
                    type = expression->result_type();
                }
                type.set_alias(components::expressions::projected_name(expression));
                schema.push_back(type_from_t{std::string{}, std::move(type)});
            }
            return schema;
        }

        // Each VALUES column of the INSERT gives its $n its type: its own, or the target column's while it holds
        // only untyped $n (PostgreSQL 18 transformInsertRow).
        [[nodiscard]] core::error_t type_values_parameters(const validation::validation_context_t& context,
                                                           const node_insert_t* insert) {
            auto* types = context.parameter_types;
            if (types == nullptr || insert->children().empty() ||
                insert->children().front()->type() != node_type::data_t) {
                return core::error_t::no_error();
            }
            const auto* data = static_cast<const node_data_t*>(insert->children().front().get());
            if (data->chunks().empty()) {
                return core::error_t::no_error();
            }
            const auto& columns = data->chunks().front().data;
            for (std::size_t column = 0; column < columns.size(); ++column) {
                auto type = columns[column].type();
                if (type.type() == logical_type::NA && column < insert->column_bindings().size()) {
                    type = insert->column_bindings()[column].target_type;
                }
                if (type.type() != logical_type::NA) {
                    RETURN_IF_ERROR(types->values_column(column, type));
                }
            }
            return core::error_t::no_error();
        }

        // SET column = $n: a $n without a type takes the column's (PostgreSQL 18 transformAssignedExpr).
        [[nodiscard]] core::error_t assign_parameter(const validation::validation_context_t& context,
                                                     expression_ptr& value,
                                                     const complex_logical_type& target) {
            auto* types = context.parameter_types;
            if (types == nullptr || !value || value->group() != expression_group::scalar) {
                return core::error_t::no_error();
            }
            auto* scalar = static_cast<scalar_expression_t*>(value.get());
            if (scalar->type() != scalar_type::constant || scalar->params().empty() ||
                !components::expressions::is_parameter(scalar->params().front())) {
                return core::error_t::no_error();
            }
            const auto slot = components::expressions::as_parameter(scalar->params().front());
            if (!types->is_untyped(slot)) {
                return core::error_t::no_error();
            }
            RETURN_IF_ERROR(types->give(slot, target));
            auto typed = target;
            typed.set_alias(std::string{});
            scalar->set_result_type(std::move(typed));
            return core::error_t::no_error();
        }
    } // namespace impl

    core::error_t check_database_exists(std::pmr::memory_resource* resource,
                                        const catalog_resolves_t* resolves,
                                        const qualified_name_t& name) {
        if (resolves &&
            resolves->database_oid(name.connection.t, name.database.t) != components::catalog::INVALID_OID) {
            return core::error_t::no_error();
        }
        std::pmr::string msg{"database \"", resource};
        msg.append(qualified_name_t{name.connection, name.database, {}, {}}.to_string());
        msg.append("\" does not exist");
        return core::error_t(core::error_code_t::database_not_exists, std::move(msg));
    }

    namespace {
        // The missing level of `name` above its relation (`entry` is what the resolve found of it), spelled as the
        // place completes the name.
        core::error_t missing_level(std::pmr::memory_resource* resource,
                                    const catalog_resolves_t* resolves,
                                    const qualified_name_t& name,
                                    const components::logical_plan::resolve_entry_t* entry);
    } // namespace

    core::error_t check_namespace_exists(std::pmr::memory_resource* resource,
                                         const catalog_resolves_t* resolves,
                                         const qualified_name_t& name) {
        const auto* entry = resolves ? resolves->namespace_entry(name) : nullptr;
        if (entry && entry->namespace_oid != components::catalog::INVALID_OID) {
            return core::error_t::no_error();
        }
        return missing_level(resource, resolves, name, entry);
    }

    core::error_t check_relation_levels(std::pmr::memory_resource* resource,
                                        const catalog_resolves_t* resolves,
                                        const qualified_name_t& name) {
        // A bare name looks in pg_catalog and then in the place's schema: no level of its own to check.
        if (resolves == nullptr || name.schema.t.empty()) {
            return core::error_t::no_error();
        }
        const auto* entry = resolves->table_entry(name);
        if (entry == nullptr || entry->table_md.has_value() ||
            (entry->database_oid != components::catalog::INVALID_OID &&
             entry->namespace_oid != components::catalog::INVALID_OID)) {
            return core::error_t::no_error();
        }
        return missing_level(resource, resolves, name, entry);
    }

    core::error_t check_read_levels(std::pmr::memory_resource* resource,
                                    const catalog_resolves_t* resolves,
                                    const qualified_name_t& name) {
        if (resolves == nullptr || name.connection.t.empty()) {
            return core::error_t::no_error();
        }
        const auto* entry = resolves->table_entry(name);
        if (entry == nullptr || entry->table_md.has_value() ||
            entry->database_oid != components::catalog::INVALID_OID) {
            return core::error_t::no_error();
        }
        return missing_level(resource, resolves, name, entry);
    }

    namespace {
        core::error_t missing_level(std::pmr::memory_resource* resource,
                                    const catalog_resolves_t* resolves,
                                    const qualified_name_t& name,
                                    const components::logical_plan::resolve_entry_t* entry) {
            static const components::catalog::place_t no_place{};
            const auto& place = resolves ? resolves->place : no_place;
            const auto completed =
                components::catalog::complete_name(place, name.connection.t, name.database.t, name.schema.t);
            const auto missing =
                [resource](core::error_code_t code, std::string_view level, const std::string& written) {
                    std::pmr::string msg{level, resource};
                    msg.append(" \"");
                    msg.append(written);
                    msg.append("\" does not exist");
                    return core::error_t(code, std::move(msg));
                };
            if (!entry || entry->database_oid == components::catalog::INVALID_OID) {
                return missing(core::error_code_t::database_not_exists,
                               "database",
                               qualified_name_t{completed.connection, completed.database, {}, {}}.to_string());
            }
            return missing(core::error_code_t::schema_not_exists, "schema", completed.schema.t);
        }
    } // namespace

    core::error_t check_collection_exists(std::pmr::memory_resource* resource,
                                          const catalog_resolves_t* resolves,
                                          const qualified_name_t& name) {
        // A bare name looks in pg_catalog and then in the place's schema: no schema of its own to check.
        if (!name.schema.t.empty()) {
            if (auto err = check_namespace_exists(resource, resolves, name); err.contains_error()) {
                return err;
            }
        }
        if (!resolves || !resolves->table_md(name)) {
            std::pmr::string msg{"relation \"", resource};
            msg.append(name.to_string());
            msg.append("\" does not exist");
            return core::error_t(core::error_code_t::table_not_exists, std::move(msg));
        }
        return core::error_t::no_error();
    }

    core::error_t check_column_names_unique(std::pmr::memory_resource* resource,
                                            const std::vector<components::table::column_definition_t>& columns) {
        for (std::size_t later = 1; later < columns.size(); ++later) {
            for (std::size_t earlier = 0; earlier < later; ++earlier) {
                if (columns[earlier].name() != columns[later].name()) {
                    continue;
                }
                std::pmr::string msg{"column \"", resource};
                msg.append(columns[later].name().c_str());
                msg.append("\" specified more than once");
                return core::error_t{core::error_code_t::duplicate_column, std::move(msg)};
            }
        }
        return core::error_t::no_error();
    }

    namespace {
        core::error_t check_dml_target_not_catalog(std::pmr::memory_resource* resource,
                                                   const components::logical_plan::node_t* node) {
            const auto* tbl = node->table_metadata();
            if (tbl == nullptr || !components::catalog::in_system_schema(tbl->namespace_oid)) {
                return core::error_t::no_error();
            }
            std::pmr::string msg{"cannot modify system catalog", resource};
            if (tbl && !tbl->name.t.empty()) {
                msg += " \"";
                msg.append(tbl->name.t);
                msg += '"';
            }
            return core::error_t(core::error_code_t::sql_parse_error, std::move(msg));
        }

        // A catalog write's rows are whole rows of its system table, column for column (node_insert_t::is_catalog_write).
        core::error_t check_catalog_write(std::pmr::memory_resource* resource,
                                          const components::logical_plan::node_insert_t& insert) {
            const auto* def = components::catalog::find_system_table(insert.table_oid());
            const bool values = insert.children().size() == 1 &&
                                insert.children().front()->type() == components::logical_plan::node_type::data_t;
            if (def == nullptr || !values) {
                return core::error_t(
                    core::error_code_t::internal_error,
                    std::pmr::string{"a catalog write takes rows of a system table as values", resource});
            }
            const auto& rows =
                static_cast<const components::logical_plan::node_data_t*>(insert.children().front().get())
                    ->data_chunk();
            bool layout = rows.column_count() == def->columns.size();
            for (uint64_t column = 0; layout && column < rows.column_count(); ++column) {
                layout = rows.data[column].type().type() == def->columns[column].type().type();
            }
            if (!layout) {
                std::pmr::string msg{"a catalog write's rows do not have the columns of \"", resource};
                msg.append(def->name);
                msg += '"';
                return core::error_t(core::error_code_t::internal_error, std::move(msg));
            }
            return core::error_t::no_error();
        }
    } // namespace

    core::error_t check_type_exists(std::pmr::memory_resource* resource,
                                    const catalog_resolves_t* resolves,
                                    const qualified_name_t& written) {
        const bool in_pg_catalog = written.schema.t.empty() || written.schema.t == "pg_catalog";
        if (in_pg_catalog && components::catalog::pg_name_to_logical_type(written.collection.t) !=
                                 components::types::logical_type::UNKNOWN) {
            return core::error_t::no_error();
        }
        if (resolves && resolves->type_md(written)) {
            return core::error_t::no_error();
        }
        return core::error_t(
            core::error_code_t::undefined_object,
            std::pmr::string{"type: \'" + written.to_string() + "\' is not registered in catalog", resource});
    }

    namespace {
        // pg_get_expr's text for a DEFAULT: PostgreSQL's rule for a constant of the column's type
        // (ruleutils.c get_const_expr) -- integer, a numeral numeric and boolean read bare, anything else is a
        // quoted literal; integer, numeric and every other type but boolean carry their ::type label.
        core::error_t render_default_text(std::pmr::memory_resource* resource,
                                          const components::casts::cast_registry_t* cast_registry,
                                          const components::graph_execution_context& execution_context,
                                          components::table::column_definition_t& column) {
            using components::types::logical_type;
            const auto& type = column.type();
            const components::types::complex_logical_type text_type{logical_type::TEXT};
            components::vector::vector_t rendered{resource, text_type, 1};
            if (type.type() == logical_type::TEXT) {
                rendered.set_value(0, column.default_value().get_value<std::string_view>(0));
            } else {
                auto to_text = cast_registry->resolve(type, text_type, components::casts::cast_type::explicit_only);
                if (!to_text.has_value()) {
                    return core::error_t(
                        core::error_code_t::datatype_mismatch,
                        std::pmr::string{"DEFAULT for column '" + column.name() + "' has no text form for pg_get_expr",
                                         resource});
                }
                auto error = (*to_text)(components::casts::cast_kind::cast,
                                        column.default_value(),
                                        &rendered,
                                        execution_context,
                                        1);
                if (error.contains_error()) {
                    return error;
                }
            }
            const auto value = rendered.get_value<std::string_view>(0);

            std::string sql;
            bool labelled = true;
            const auto quote = [&sql, value] {
                sql.push_back('\'');
                for (const char symbol : value) {
                    if (symbol == '\'') {
                        sql.push_back(symbol);
                    }
                    sql.push_back(symbol);
                }
                sql.push_back('\'');
            };
            switch (type.type()) {
                case logical_type::INTEGER:
                    if (!value.empty() && value.front() != '-') {
                        sql.assign(value);
                        labelled = false;
                    } else {
                        quote();
                    }
                    break;
                case logical_type::DECIMAL:
                    // A numeric carries its (p,s) typmod, so it is labelled either way.
                    if (!value.empty() && value.front() >= '0' && value.front() <= '9' &&
                        value.find_first_of("eE.") != std::string_view::npos) {
                        sql.assign(value);
                    } else {
                        quote();
                    }
                    break;
                case logical_type::BOOLEAN:
                    sql.assign(value);
                    labelled = false;
                    break;
                default:
                    quote();
                    break;
            }
            if (labelled) {
                sql += "::";
                sql += components::catalog::format_type_be(type);
            }
            column.set_default_text(std::move(sql));
            return core::error_t::no_error();
        }
    } // namespace

    core::error_t convert_column_default(std::pmr::memory_resource* resource,
                                         const components::casts::cast_registry_t* cast_registry,
                                         const components::graph_execution_context& execution_context,
                                         components::table::column_definition_t& column) {
        if (!column.has_default_value()) {
            return core::error_t::no_error();
        }
        if (column.default_value().is_null(0)) {
            // The transformer typed the NULL before the column type was resolved; it takes the resolved type.
            column.set_default_value(components::vector::make_null(resource, column.type()));
        } else if (column.default_value().type() != column.type()) {
            const auto& written = column.default_value();
            auto conversion =
                cast_registry->resolve(written.type(), column.type(), components::casts::cast_type::assignment);
            if (!conversion.has_value()) {
                return core::error_t(core::error_code_t::datatype_mismatch,
                                     std::pmr::string{"DEFAULT for column '" + column.name() +
                                                          "' may not be converted to the column's type on assignment",
                                                      resource});
            }
            components::vector::vector_t converted{resource, column.type(), 1};
            auto error = (*conversion)(components::casts::cast_kind::cast, written, &converted, execution_context, 1);
            if (error.contains_error()) {
                return error;
            }
            column.set_default_value(std::move(converted));
        }
        std::string encoded;
        if (auto unencodable = components::catalog::encode_default_spec(resource, column.default_value(), encoded);
            unencodable.contains_error()) {
            return unencodable;
        }
        if (column.default_value().is_null(0)) {
            return core::error_t::no_error();
        }
        return render_default_text(resource, cast_registry, execution_context, column);
    }

    core::error_t gate_persistable_type(std::pmr::memory_resource* resource,
                                        const std::string& subject,
                                        const components::types::complex_logical_type& type) {
        std::pmr::vector<std::byte> spec(resource);
        auto encoded = components::types::encode_type_spec(type, spec);
        if (encoded.has_error()) {
            return core::error_t(
                core::error_code_t::internal_error,
                std::pmr::string{subject + " cannot be persisted: " + std::string(encoded.error().what.c_str()),
                                 resource});
        }
        return core::error_t::no_error();
    }

    core::error_t reg_output_as_text(const validation::validation_context_t& context,
                                     node_ptr& root,
                                     const named_schema& schema,
                                     const components::logical_plan::storage_parameters& parameters) {
        const auto holds_reg = [](const complex_logical_type& type) {
            return complex_logical_type::contains(type, [](const complex_logical_type& part) {
                return components::types::is_reg_type(part.type());
            });
        };
        if (std::none_of(schema.begin(), schema.end(), [&](const type_from_t& column) {
                return holds_reg(column.type);
            })) {
            return core::error_t::no_error();
        }
        auto* resource = context.resource;
        validation::expression_context_t expression_context{
            resource,
            schema,
            parameters,
            context.cast_registry,
            context.function_registry,
            context.execution_context,
            components::compute::create_mask(components::compute::function_type_t::vector),
            context.column_uses,
            context.parameter_types};
        expression_context.reg_names = context.reg_names;
        auto select = components::logical_plan::make_node_select(resource);
        std::pmr::vector<complex_logical_type> types(resource);
        types.reserve(schema.size());
        for (std::size_t position = 0; position < schema.size(); ++position) {
            const auto& type = schema[position].type;
            const std::string name = type.has_alias() ? std::string(type.alias()) : std::string{};
            components::expressions::key_t read{resource, name};
            read.set_path(std::pmr::vector<std::size_t>{{position}, resource});
            expression_ptr column =
                components::expressions::make_scalar_expression(resource,
                                                                scalar_type::get_field,
                                                                components::expressions::key_t{resource, name},
                                                                read);
            column->set_result_type(type);
            column->set_cardinality(cardinality_t::row);
            if (components::types::is_reg_type(type.type())) {
                if (auto error = validation::reg_value_as_text(column, expression_context); error.contains_error()) {
                    return error;
                }
            } else if (holds_reg(type)) {
                return core::error_t(core::error_code_t::unimplemented_yet,
                                     std::pmr::string{"a result column of type " +
                                                          components::catalog::describe_type(type) +
                                                          " is not supported",
                                                      resource});
            }
            types.push_back(column->result_type());
            select->append_expression(column);
        }
        auto wrapper = components::logical_plan::make_node_aggregate(resource, qualified_name_t{});
        wrapper->append_child(root);
        wrapper->append_child(select);
        wrapper->set_output_types(std::move(types));
        root = std::move(wrapper);
        return core::error_t::no_error();
    }

    core::error_t gate_storable_type(std::pmr::memory_resource* resource,
                                     const std::string& subject,
                                     const components::types::complex_logical_type& type) {
        if (auto refused = components::table::column_data_t::validate_column_type(type, resource);
            refused.contains_error()) {
            return core::error_t(core::error_code_t::unimplemented_yet,
                                 std::pmr::string{subject + " of type " + components::catalog::describe_type(type) +
                                                      " cannot be stored: " + std::string(refused.what.c_str()),
                                                  resource});
        }
        // A stored reg* value would print through catalog names no table read binds.
        if (components::types::complex_logical_type::contains(type, [](const complex_logical_type& part) {
                return components::types::is_reg_type(part.type());
            })) {
            return core::error_t(
                core::error_code_t::unimplemented_yet,
                std::pmr::string{subject + " of type " + components::catalog::describe_type(type) + " cannot be stored",
                                 resource});
        }
        return core::error_t::no_error();
    }

    std::string insert_arity_disagreement(std::size_t written, std::size_t provided) {
        return "insert_node: INSERT names " + std::to_string(written) + " columns but the source provides " +
               std::to_string(provided);
    }

    core::error_t validate_types(std::pmr::memory_resource* resource,
                                 const catalog_resolves_t* resolves,
                                 node_t* logical_plan,
                                 const components::graph_execution_context&) {
        OTB_ZONE_N("validate::types");
        core::error_t result = core::error_t::no_error();
        char insert_target_relkind = 0;
        // Breadth-first walk visits INSERT before its data child, the only moment the two
        // are still positionally 1:1 (see the NA-column drop below).
        const node_insert_t* written_column_list = nullptr;

        auto check_node = [&](node_t* node) {
            switch (node->type()) {
                case node_type::drop_t:
                    return true;
                default:
                    break;
            }
            if (node->type() == node_type::insert_t) {
                written_column_list = static_cast<const node_insert_t*>(node);
                // Its rows were checked against the system table (check_catalog_write); no lookup names it.
                if (written_column_list->is_catalog_write()) {
                    return true;
                }
            }
            if (auto oid = node->table_oid(); oid != components::catalog::INVALID_OID) {
                const auto* tbl = resolves ? resolves->table_md(oid) : nullptr;
                if (!tbl) {
                    result = core::error_t(core::error_code_t::table_not_exists,
                                           std::pmr::string{"collection does not exist", resource});
                    return false;
                }
                if (node->type() == node_type::insert_t) {
                    insert_target_relkind = tbl->relkind;
                }
            }
            if (node->type() == node_type::data_t) {
                auto* data_node = reinterpret_cast<node_data_t*>(node);

                // A plan's data may come from a host with incorrectly filled data chunks
                for (const auto& chunk : data_node->chunks()) {
                    if (chunk.size() > components::vector::DEFAULT_VECTOR_CAPACITY) {
                        std::pmr::string what{"plan data chunk of ", resource};
                        what += std::to_string(chunk.size());
                        what += " rows exceeds the ";
                        what += std::to_string(components::vector::DEFAULT_VECTOR_CAPACITY);
                        what += "-row limit per chunk; split it into a batch of chunks";
                        result = core::error_t(core::error_code_t::protocol_violation, std::move(what));
                        return false;
                    }
                }

                if (insert_target_relkind == 'g') {
                    // A column whose cells wait for the cast they spell takes its type from them.
                    const auto has_no_type = [data_node](const components::vector::vector_t& column,
                                                         uint64_t position) {
                        const auto& cells = data_node->deferred_cells();
                        return column.type().type() == logical_type::NA &&
                               std::none_of(cells.begin(), cells.end(), [position](const auto& cell) {
                                   return cell.column == position && cell.written_type.type() != logical_type::NA;
                               });
                    };
                    for (auto& chunk : data_node->chunks()) {
                        auto& cols = chunk.data;
                        const bool names_readable = written_column_list != nullptr &&
                                                    written_column_list->key_translation().size() == cols.size();
                        std::string dropped_names;
                        std::size_t dropped_count = 0;
                        std::vector<components::vector::vector_t> kept;
                        kept.reserve(cols.size());
                        for (std::size_t i = 0; i < cols.size(); ++i) {
                            if (!has_no_type(cols[i], i)) {
                                kept.push_back(std::move(cols[i]));
                                continue;
                            }
                            ++dropped_count;
                            if (!names_readable) {
                                continue;
                            }
                            if (!dropped_names.empty()) {
                                dropped_names += ", ";
                            }
                            dropped_names += '"';
                            dropped_names += written_column_list->key_translation()[i].as_string();
                            dropped_names += '"';
                        }
                        cols = std::move(kept);
                        if (dropped_count != 0 && names_readable) {
                            result = core::error_t(
                                core::error_code_t::indeterminate_datatype,
                                std::pmr::string{
                                    insert_arity_disagreement(written_column_list->key_translation().size(),
                                                              cols.size()) +
                                        " — column" + (dropped_count > 1 ? "s " : " ") + dropped_names +
                                        (dropped_count > 1 ? " are " : " is ") +
                                        "NULL in every row, so there is no type to create the column from",
                                    resource});
                            return false;
                        }
                    }
                }
            }
            return true;
        };

        std::queue<node_t*> look_up;
        look_up.emplace(logical_plan);
        while (!look_up.empty()) {
            auto plan_node = look_up.front();

            if (check_node(plan_node)) {
                for (const auto& child : plan_node->children()) {
                    look_up.emplace(child.get());
                }
                look_up.pop();
            } else {
                return result;
            }
        }

        return core::error_t::no_error();
    }

    // The type of the column's rows, then the type of each cell of it that waits.
    [[nodiscard]] static std::pmr::vector<complex_logical_type>
    values_column_types(std::pmr::memory_resource* resource, const node_data_t& values, uint64_t column) {
        std::pmr::vector<complex_logical_type> types(resource);
        types.push_back(values.data_chunk().data[column].type());
        for (const auto& cell : values.deferred_cells()) {
            if (cell.column == column) {
                types.push_back(cell.value.type());
            }
        }
        return types;
    }

    // The column and its waiting cells take the common type of `types`, its values_column_types.
    [[nodiscard]] static core::error_t settle_values_column(const validation::validation_context_t& context,
                                                            node_data_t* values,
                                                            uint64_t column,
                                                            const std::pmr::vector<complex_logical_type>& types) {
        auto common = context.cast_registry.find_best_common_type(std::span<const complex_logical_type>{types});
        if (!common.has_value()) {
            std::string listed;
            for (const auto& type : types) {
                listed += (listed.empty() ? "" : ", ") + components::catalog::format_type_be(type, false);
            }
            return core::error_t(core::error_code_t::datatype_mismatch,
                                 std::pmr::string{"VALUES column " + std::to_string(column + 1) +
                                                      " holds types that cannot be matched: " + listed,
                                                  context.resource});
        }
        size_t input = 1;
        for (auto& cell : values->deferred_cells()) {
            if (cell.column == column) {
                cell.cast = std::move(common->casts[input++]);
            }
        }
        return values->settle_column(column, common->type, common->casts[0], context.execution_context);
    }

    [[nodiscard]] static core::error_t settle_values_columns(const validation::validation_context_t& context,
                                                             node_data_t* values) {
        auto column_count = values->data_chunk().column_count();
        for (uint64_t column = 0; column < column_count; ++column) {
            const auto types = values_column_types(context.resource, *values, column);
            if (types.size() == 1 && types.front().type() != logical_type::STRING_LITERAL) {
                continue;
            }
            RETURN_IF_ERROR(settle_values_column(context, values, column, types));
        }
        return core::error_t::no_error();
    }

    // Applies the casts the cells spell. A column of one type, or of numbers only, then takes its type here, as the
    // transformer gives it one when every cell is a constant; any other column waits as it does without them.
    [[nodiscard]] static core::error_t apply_written_casts(const validation::validation_context_t& context,
                                                           node_data_t* values) {
        auto* resource = context.resource;
        std::pmr::vector<uint64_t> columns(resource);
        for (auto& cell : values->deferred_cells()) {
            if (cell.written_type.type() == logical_type::NA) {
                continue;
            }
            auto target = std::exchange(cell.written_type, complex_logical_type{});
            resolve_one_type(target, context.resolves);
            columns.push_back(cell.column);
            VALUE_OR_RETURN(
                auto cast,
                validation::resolve_written_cast(resource, context.cast_registry, cell.value.type(), target));
            components::vector::vector_t converted(resource, target, 1);
            RETURN_IF_ERROR(cast(cell.written_kind,
                                 components::vector::make_flat_copy(resource, cell.value, 1),
                                 &converted,
                                 context.execution_context,
                                 1));
            cell.value = std::move(converted);
        }
        std::sort(columns.begin(), columns.end());
        columns.erase(std::unique(columns.begin(), columns.end()), columns.end());
        for (const auto column : columns) {
            const auto types = values_column_types(resource, *values, column);
            const auto& first_cell = types[1];
            const bool one_type = std::all_of(types.begin(), types.end(), [&first_cell](const auto& type) {
                return type.type() == logical_type::NA || type == first_cell;
            });
            if (one_type) {
                RETURN_IF_ERROR(values->settle_column(column, first_cell, {}, context.execution_context));
                continue;
            }
            const bool numbers = std::all_of(types.begin(), types.end(), [](const auto& type) {
                return type.type() == logical_type::NA || components::types::is_arithmetic_numeric(type.type());
            });
            // No integer type holds both UHUGEINT and a signed type: such a column waits too.
            const bool narrows_uhugeint =
                std::any_of(types.begin(),
                            types.end(),
                            [](const auto& type) { return type.type() == logical_type::UHUGEINT; }) &&
                std::any_of(types.begin(), types.end(), [](const auto& type) {
                    return components::types::is_signed(type.type());
                });
            if (numbers && !narrows_uhugeint) {
                RETURN_IF_ERROR(settle_values_column(context, values, column, types));
            }
        }
        return core::error_t::no_error();
    }

    // Whether any kernel registered under the call's name reduces. This is the catalog's
    // answer, not a hardcoded name list: the transformer cannot know which functions exist.
    class aggregate_probe_t final : public components::compute::function_visitor_with_result<bool> {
    public:
        aggregate_probe_t()
            : function_visitor_with_result(false) {}
        void visit(const components::compute::vector_function&) override {}
        void visit(const components::compute::aggregate_function&) override { result = true; }
        void visit(const components::compute::expand_function&) override {}
    };

    [[nodiscard]] static bool function_call_reduces(const function_expression_t& call,
                                                    const components::compute::function_registry_t& registry) {
        for (const auto uid : registry.find_functions(call.name())) {
            const auto* function = registry.get_function(uid);
            if (function == nullptr) {
                continue;
            }
            aggregate_probe_t probe;
            function->accept_visitor(probe);
            if (probe.result) {
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] static bool expression_calls_aggregate(const expression_ptr& expression,
                                                         const components::compute::function_registry_t& registry);

    [[nodiscard]] static bool param_calls_aggregate(const param_storage& param,
                                                    const components::compute::function_registry_t& registry) {
        const auto* nested = std::get_if<expression_ptr>(&param);
        return nested != nullptr && expression_calls_aggregate(*nested, registry);
    }

    [[nodiscard]] static bool expression_calls_aggregate(const expression_ptr& expression,
                                                         const components::compute::function_registry_t& registry) {
        if (!expression) {
            return false;
        }
        switch (expression->group()) {
            case expression_group::aggregate:
                return true;
            case expression_group::function: {
                const auto* call = static_cast<const function_expression_t*>(expression.get());
                if (function_call_reduces(*call, registry)) {
                    return true;
                }
                for (const auto& argument : call->args()) {
                    if (param_calls_aggregate(argument, registry)) {
                        return true;
                    }
                }
                return false;
            }
            case expression_group::scalar: {
                const auto* scalar = static_cast<const scalar_expression_t*>(expression.get());
                for (const auto& param : scalar->params()) {
                    if (param_calls_aggregate(param, registry)) {
                        return true;
                    }
                }
                return false;
            }
            case expression_group::compare: {
                const auto* comparison = static_cast<const compare_expression_t*>(expression.get());
                for (const auto& child : comparison->children()) {
                    if (expression_calls_aggregate(child, registry)) {
                        return true;
                    }
                }
                return false;
            }
            case expression_group::cast: {
                const auto* cast = static_cast<const cast_expression_t*>(expression.get());
                return param_calls_aggregate(cast->child(), registry);
            }
            case expression_group::sort: {
                const auto* sort = static_cast<const sort_expression_t*>(expression.get());
                return param_calls_aggregate(sort->operand(), registry);
            }
            default:
                return false;
        }
    }

    [[nodiscard]] static core::result_wrapper_t<named_schema>
    validate_schema_impl(const validation::validation_context_t& context,
                         node_t* node,
                         const components::logical_plan::storage_parameters& parameters,
                         cte_schemas_t* cte_schemas,
                         validation::untyped_literals literals) {
        auto* resource = context.resource;
        const auto* cast_registry = &context.cast_registry;
        named_schema result{resource};

        switch (node->type()) {
            case node_type::transaction_t:
                break;
            case node_type::aggregate_t: {
                auto* aggregate_node = static_cast<node_aggregate_t*>(node);
                node_group_t* node_group = nullptr;
                node_match_t* node_match = nullptr;
                node_sort_t* node_sort = nullptr;
                node_select_t* node_select = nullptr;
                node_having_t* node_having = nullptr;
                node_t* node_data = nullptr;
                bool has_window = false;
                std::string window_output_name;

                named_schema table_schema(resource);
                named_schema incoming_schema(resource);
                const named_schema* source_schema = &incoming_schema;
                bool relkind_computed = false;

                for (auto& child : node->children()) {
                    switch (child->type()) {
                        case node_type::group_t:
                            node_group = reinterpret_cast<node_group_t*>(child.get());
                            break;
                        case node_type::match_t:
                            node_match = reinterpret_cast<node_match_t*>(child.get());
                            break;
                        case node_type::sort_t:
                            node_sort = reinterpret_cast<node_sort_t*>(child.get());
                            break;
                        case node_type::limit_t:
                            break;
                        case node_type::select_t:
                            node_select = reinterpret_cast<node_select_t*>(child.get());
                            break;
                        case node_type::having_t:
                            node_having = reinterpret_cast<node_having_t*>(child.get());
                            break;
                        default:
                            node_data = child.get();
                            if (child->type() == node_type::window_t) {
                                has_window = true;
                                window_output_name = child->result_alias();
                            }
                            break;
                    }
                }

                // A window is numbered over its input; a reduction in the same SELECT would have
                // to happen above it, which row_number cannot number. The registry says which
                // calls reduce, so neither the transformer nor this file carries a name list.
                if (has_window && node_select != nullptr) {
                    for (const auto& expression : node_select->expressions()) {
                        if (expression_calls_aggregate(expression, context.function_registry)) {
                            return core::error_t(
                                core::error_code_t::unimplemented_yet,
                                std::pmr::string{"window functions with aggregate functions are not supported yet",
                                                 resource});
                        }
                    }
                }

                auto drop_sort_without_keys = [&] {
                    if (node_sort == nullptr || !node_sort->expressions().empty()) {
                        return;
                    }
                    auto& children = node->children();
                    children.erase(std::remove_if(children.begin(),
                                                  children.end(),
                                                  [node_sort](const components::logical_plan::node_ptr& child) {
                                                      return child.get() == node_sort;
                                                  }),
                                   children.end());
                    node_sort = nullptr;
                };

                // Table-valued jsonb operators expand only on the non-GROUP-BY path (else crash).
                if (node_group && node_select) {
                    for (const auto& expr : node_select->expressions()) {
                        if (expr->group() != expression_group::scalar) {
                            continue;
                        }
                        auto* se = reinterpret_cast<scalar_expression_t*>(expr.get());
                        if (se->type() == scalar_type::jsonb_expand || se->type() == scalar_type::jsonb_delete) {
                            return core::error_t(core::error_code_t::unimplemented_yet,
                                                 std::pmr::string{"table-valued jsonb operator ('->'/'#>'/'-'/'#-') "
                                                                  "is not supported with GROUP BY or aggregation",
                                                                  resource});
                        }
                    }
                }

                if (node_data) {
                    auto node_data_res = validate_schema(context, node_data, parameters, cte_schemas);
                    if (node_data_res.has_error()) {
                        return node_data_res;
                    } else {
                        incoming_schema = std::move(node_data_res.value());
                    }
                    // Position unindexed SELECT columns (e.g. synthetic rewrite refs) against incoming_schema
                    // when no GROUP BY reshapes the row.
                    if (node_select != nullptr && node_group == nullptr) {
                        for (const auto& expression : node_select->expressions()) {
                            if (!expression || expression->group() != expression_group::scalar) {
                                continue;
                            }
                            auto* projected = static_cast<scalar_expression_t*>(expression.get());
                            if (projected->type() != scalar_type::get_field || !projected->key().path().empty() ||
                                projected->key().storage().empty()) {
                                continue;
                            }
                            // Best-effort in-place path binding; unresolved names are handled by the SELECT pass below.
                            std::ignore = validation::validate_key(resource,
                                                                   projected->key(),
                                                                   &incoming_schema,
                                                                   nullptr,
                                                                   context.column_uses);
                        }
                    }
                } else if (auto* agg_node = static_cast<node_aggregate_t*>(node);
                           !static_cast<const std::string&>(agg_node->target().collection).empty()) {
                    const auto& agg_relname_s = static_cast<const std::string&>(agg_node->target().collection);
                    const auto& visible_alias = node->result_alias().empty() ? agg_relname_s : node->result_alias();
                    const auto* tbl = node->table_metadata();
                    if (tbl) {
                        relkind_computed = (tbl->relkind == 'g');
                        for (const auto& column : tbl->columns) {
                            table_schema.emplace_back(catalog_column(visible_alias, *tbl, column));
                        }
                    } else {
                        if (auto level = check_read_levels(resource, context.resolves, agg_node->target());
                            level.contains_error()) {
                            return level;
                        }
                        std::pmr::string msg{"relation \"", resource};
                        msg.append(agg_node->target().to_string());
                        msg.append("\" does not exist");
                        return core::error_t(core::error_code_t::table_not_exists, std::move(msg));
                    }
                }
                if (table_schema.empty() && incoming_schema.empty()) {
                }
                if (incoming_schema.empty()) {
                    incoming_schema = table_schema;
                    source_schema = nullptr;
                }
                if (table_schema.empty()) {
                    table_schema = incoming_schema;
                    source_schema = nullptr;
                }
                stamp_source_element(table_schema, node->source_element());
                stamp_source_element(incoming_schema, node->source_element());
                if (node_group != nullptr) {
                    std::pmr::vector<complex_logical_type> group_input_types{node_group->resource()};
                    group_input_types.reserve(incoming_schema.size());
                    for (const auto& column : incoming_schema) {
                        group_input_types.push_back(column.type);
                    }
                    node_group->set_input_types(std::move(group_input_types));
                }
                if (node_group != nullptr && node_select != nullptr) {
                    bool grouped = node_having != nullptr;
                    for (const auto& expr : node_group->expressions()) {
                        if (grouped) {
                            break;
                        }
                        if (expr->group() == expression_group::scalar &&
                            static_cast<scalar_expression_t*>(expr.get())->type() == scalar_type::group_field) {
                            grouped = true;
                        }
                    }
                    if (!grouped) {
                        bool reduces = false;
                        validation::expression_context_t expression_context{
                            context.resource,
                            incoming_schema,
                            parameters,
                            context.cast_registry,
                            context.function_registry,
                            context.execution_context,
                            components::compute::create_mask(components::compute::function_type_t::vector,
                                                             components::compute::function_type_t::aggregate),
                            context.column_uses,
                            context.parameter_types};
                        expression_context.literals = literals;
                        expression_context.reg_names = context.reg_names;
                        for (auto& expr : node_group->expressions()) {
                            if (expr->group() == expression_group::aggregate) {
                                reduces = true;
                                continue;
                            }
                            if (expr->group() == expression_group::scalar) {
                                const auto scalar_kind = static_cast<scalar_expression_t*>(expr.get())->type();
                                if (scalar_kind == scalar_type::group_field || scalar_kind == scalar_type::get_field ||
                                    scalar_kind == scalar_type::star_expand) {
                                    continue;
                                }
                            }
                            if (auto error = validation::resolve_expression(expr, expression_context, &reduces);
                                error.contains_error()) {
                                return error;
                            }
                        }
                        grouped = reduces;
                    }
                    if (!grouped) {
                        for (auto& expr : node_group->expressions()) {
                            node_select->append_expression(expr);
                        }
                        node_group->expressions().clear();
                        auto& children = node->children();
                        children.erase(std::remove_if(children.begin(),
                                                      children.end(),
                                                      [node_group](const components::logical_plan::node_ptr& child) {
                                                          return child.get() == node_group;
                                                      }),
                                       children.end());
                        node_group = nullptr;
                    }
                }

                if (node_match) {
                    for (auto& e : node_match->expressions()) {
                        e = impl::rewrite_multitype_null_checks(resource, e, incoming_schema);
                    }
                    // PostgreSQL 18 reads WHERE after the select list: what WHERE gives a $n comes too late for it.
                    const validation::later_clause_t where{context.parameter_types};
                    auto res = impl::validate_schema(context, node_match, parameters, &table_schema, source_schema);
                    if (res.has_error()) {
                        return res;
                    }
                }

                if (!node_group) {
                    if (!aggregate_node->distinct_on_keys().empty() && relkind_computed) {
                        return core::error_t(core::error_code_t::unimplemented_yet,
                                             std::pmr::string{"DISTINCT ON is not yet supported on "
                                                              "relkind='g' (dynamic-schema) tables",
                                                              resource});
                    }
                    std::pmr::vector<complex_logical_type> computed_sort_types(resource);
                    auto bind_order = [&]() -> core::error_t {
                        RETURN_IF_ERROR(impl::bind_ungrouped_order(context,
                                                                   aggregate_node,
                                                                   node_sort,
                                                                   node_select,
                                                                   incoming_schema,
                                                                   parameters,
                                                                   computed_sort_types));
                        drop_sort_without_keys();
                        return node_sort ? impl::check_order_keys_bound(resource, node_sort)
                                         : core::error_t::no_error();
                    };
                    auto column_type = [&](size_t index) -> const complex_logical_type& {
                        return index < incoming_schema.size() ? incoming_schema[index].type
                                                              : computed_sort_types[index - incoming_schema.size()];
                    };
                    if (node_select) {
                        auto& exprs = node_select->expressions();
                        for (size_t expr_index = 0; expr_index < exprs.size();) {
                            if (exprs[expr_index]->group() != expression_group::scalar) {
                                expr_index++;
                                continue;
                            }
                            auto* scalar_expr = reinterpret_cast<scalar_expression_t*>(exprs[expr_index].get());
                            if (scalar_expr->type() == scalar_type::star_expand &&
                                !scalar_expr->key().storage().empty() && scalar_expr->key().storage().front() != "*") {
                                const auto& alias = scalar_expr->key().storage().front();
                                const auto star_element = scalar_expr->key().source_element();
                                std::pmr::vector<size_t> matched(resource);
                                for (size_t i = 0; i < incoming_schema.size(); i++) {
                                    if (!window_output_name.empty() && incoming_schema[i].type.has_alias() &&
                                        incoming_schema[i].type.alias() == window_output_name) {
                                        continue;
                                    }
                                    if (star_element != components::expressions::NO_SOURCE_ELEMENT &&
                                        incoming_schema[i].source_element == star_element) {
                                        matched.push_back(i);
                                    }
                                }
                                if (matched.empty()) {
                                    return core::error_t(core::error_code_t::table_not_exists,
                                                         std::pmr::string{(std::string{"alias '"} + alias.c_str() +
                                                                           "' has no columns in scope")
                                                                              .c_str(),
                                                                          resource});
                                }
                                exprs.erase(exprs.begin() + static_cast<ptrdiff_t>(expr_index));
                                for (size_t j = 0; j < matched.size(); j++) {
                                    size_t schema_idx = matched[j];
                                    components::expressions::key_t new_key(resource);
                                    if (incoming_schema[schema_idx].type.has_alias()) {
                                        new_key.storage().push_back(
                                            std::pmr::string(incoming_schema[schema_idx].type.alias(), resource));
                                    }
                                    new_key.set_path(column_path{{schema_idx}, resource});
                                    exprs.insert(exprs.begin() + static_cast<ptrdiff_t>(expr_index + j),
                                                 make_scalar_expression(resource, scalar_type::get_field, new_key));
                                }
                                expr_index += matched.size();
                                continue;
                            }
                            if (scalar_expr->type() == scalar_type::star_expand &&
                                scalar_expr->key().storage().empty()) {
                                if (!window_output_name.empty()) {
                                    exprs.erase(exprs.begin() + static_cast<std::ptrdiff_t>(expr_index));
                                    size_t inserted = 0;
                                    for (size_t i = 0; i < incoming_schema.size(); ++i) {
                                        if (incoming_schema[i].type.has_alias() &&
                                            incoming_schema[i].type.alias() == window_output_name) {
                                            continue;
                                        }
                                        components::expressions::key_t key(resource);
                                        if (incoming_schema[i].type.has_alias()) {
                                            key.storage().push_back(
                                                std::pmr::string(incoming_schema[i].type.alias(), resource));
                                        }
                                        key.set_path(column_path{{i}, resource});
                                        exprs.insert(exprs.begin() + static_cast<std::ptrdiff_t>(expr_index + inserted),
                                                     make_scalar_expression(resource, scalar_type::get_field, key));
                                        ++inserted;
                                    }
                                    expr_index += inserted;
                                    continue;
                                }
                                components::expressions::key_t star_key(resource);
                                star_key.storage().push_back(std::pmr::string("*", resource));
                                exprs[expr_index] = make_scalar_expression(resource, scalar_type::get_field, star_key);
                                continue;
                            }
                            if (scalar_expr->type() != scalar_type::get_field) {
                                expr_index++;
                                continue;
                            }
                            auto* k_ref_read = impl::read_column(exprs[expr_index]);
                            if (k_ref_read == nullptr) {
                                return impl::column_read_without_a_column(resource);
                            }
                            auto& k_ref = *k_ref_read;
                            if (k_ref.storage().empty() || k_ref.storage().back() != "*") {
                                expr_index++;
                                continue;
                            }
                            components::expressions::key_t k_copy(k_ref);
                            auto field = validation::find_types(resource, k_copy, incoming_schema, context.column_uses);
                            if (field.has_error()) {
                                return field.convert_error<named_schema>();
                            }
                            auto& field_paths = field.value();
                            exprs.erase(exprs.begin() + static_cast<ptrdiff_t>(expr_index));
                            for (size_t j = 0; j < field_paths.size(); j++) {
                                components::expressions::key_t new_key(resource);
                                for (size_t sub = 0; sub + 1 < k_copy.storage().size(); sub++) {
                                    new_key.storage().push_back(k_copy.storage()[sub]);
                                }
                                if (field_paths[j].type.has_alias()) {
                                    new_key.storage().push_back(
                                        std::pmr::string(field_paths[j].type.alias(), resource));
                                }
                                if (!field_paths[j].path.empty() &&
                                    field_paths[j].path.front() < incoming_schema.size()) {
                                    // The expanded key names exactly this column: its source element
                                    // keeps the reference on this side of a row that holds a namesake.
                                    new_key.set_source_element(
                                        incoming_schema[field_paths[j].path.front()].source_element);
                                }
                                new_key.set_path(field_paths[j].path);
                                exprs.insert(exprs.begin() + static_cast<ptrdiff_t>(expr_index + j),
                                             make_scalar_expression(resource, scalar_type::get_field, new_key));
                            }
                            expr_index += field_paths.size();
                        }

                        for (size_t ei = 0; ei < exprs.size();) {
                            if (exprs[ei]->group() != expression_group::scalar) {
                                ei++;
                                continue;
                            }
                            auto* se = reinterpret_cast<scalar_expression_t*>(exprs[ei].get());
                            const bool is_expand = se->type() == scalar_type::jsonb_expand;
                            const bool is_delete = se->type() == scalar_type::jsonb_delete;
                            if (!is_expand && !is_delete) {
                                ei++;
                                continue;
                            }
                            const std::string prefix = se->key().as_string();
                            const std::string prefix_slash = prefix + "/";
                            auto op_element = se->key().source_element();
                            if (se->key().is_null()) {
                                for (const auto& p : se->params()) {
                                    if (std::holds_alternative<components::expressions::key_t>(p)) {
                                        op_element = components::expressions::as_key(p).source_element();
                                        break;
                                    }
                                }
                            }
                            auto on_op_side = [&](const type_from_t& sc) {
                                return op_element == components::expressions::NO_SOURCE_ELEMENT ||
                                       validation::of_relation(sc, op_element);
                            };
                            std::vector<std::string> del_prefixes;
                            if (is_delete) {
                                if (!se->key().is_null()) {
                                    del_prefixes.push_back(prefix);
                                }
                                for (const auto& p : se->params()) {
                                    if (std::holds_alternative<components::expressions::key_t>(p)) {
                                        del_prefixes.push_back(components::expressions::as_key(p).as_string());
                                    }
                                }
                            }
                            auto under_any = [&](const std::string& alias) {
                                for (const auto& pfx : del_prefixes) {
                                    if (alias == pfx || alias.rfind(pfx + "/", 0) == 0) {
                                        return true;
                                    }
                                }
                                return false;
                            };
                            std::vector<std::pair<std::string, std::string>> cols;
                            for (const auto& sc : incoming_schema) {
                                if (!sc.type.has_alias() || !on_op_side(sc)) {
                                    continue;
                                }
                                std::string alias(sc.type.alias());
                                if (is_delete) {
                                    if (!under_any(alias)) {
                                        cols.emplace_back(alias, alias);
                                    }
                                } else if (alias == prefix || alias.rfind(prefix_slash, 0) == 0) {
                                    std::string out = alias == prefix ? prefix.substr(prefix.find_last_of('/') + 1)
                                                                      : alias.substr(prefix_slash.size());
                                    cols.emplace_back(std::move(out), std::move(alias));
                                }
                            }
                            if (is_expand && cols.empty()) {
                                return core::error_t(
                                    core::error_code_t::undefined_column,
                                    std::pmr::string{
                                        (std::string{"jsonb expand: path '"} + prefix + "' matches no column").c_str(),
                                        resource});
                            }
                            exprs.erase(exprs.begin() + static_cast<ptrdiff_t>(ei));
                            for (size_t j = 0; j < cols.size(); j++) {
                                components::expressions::key_t out_key(resource, cols[j].first.c_str());
                                components::expressions::key_t src_key(resource, cols[j].second.c_str());
                                src_key.set_source_element(op_element);
                                exprs.insert(
                                    exprs.begin() + static_cast<ptrdiff_t>(ei + j),
                                    make_scalar_expression(resource, scalar_type::get_field, out_key, src_key));
                            }
                            ei += cols.size();
                        }

                        RETURN_IF_ERROR(bind_order());
                        bool has_computed_column = false;
                        for (auto& expr : node_select->expressions()) {
                            if (expr->group() == expression_group::function ||
                                expr->group() == expression_group::compare || expr->group() == expression_group::cast) {
                                has_computed_column = true;
                                continue;
                            }
                            if (expr->group() != expression_group::scalar) {
                                continue;
                            }
                            auto* scalar_expr = reinterpret_cast<scalar_expression_t*>(expr.get());
                            if (scalar_expr->type() == scalar_type::get_field) {
                                auto* key_read = impl::read_column(expr);
                                if (key_read == nullptr) {
                                    return impl::column_read_without_a_column(resource);
                                }
                                auto& key = *key_read;
                                if (key.path().empty()) {
                                    auto validated_key = validation::validate_key(resource,
                                                                                  key,
                                                                                  &incoming_schema,
                                                                                  nullptr,
                                                                                  context.column_uses);
                                    if (validated_key.has_error()) {
                                        return validated_key.convert_error<named_schema>();
                                    }
                                }
                                const auto& col_type = column_type(key.path()[0]);
                                const components::types::complex_logical_type* res_type = &col_type;
                                for (size_t j = 1; j < key.path().size(); j++) {
                                    if (!res_type->is_nested()) {
                                        return core::error_t(
                                            core::error_code_t::wrong_object_type,
                                            std::pmr::string{"trying to access field of non-nested type", resource});
                                    } else if (res_type->type() == logical_type::STRUCT) {
                                        res_type = &res_type->child_types()[key.path()[j]];
                                    } else {
                                        res_type = &res_type->child_type();
                                    }
                                }
                                auto field_type = *res_type;
                                name_as_projected(scalar_expr, field_type);
                                result.emplace_back(type_from_t{node->result_alias(), std::move(field_type)});
                            } else if (scalar_expr->type() == scalar_type::star_expand) {
                                for (const auto& col : incoming_schema) {
                                    result.emplace_back(col);
                                }
                            } else {
                                if (scalar_expr->type() != scalar_type::constant) {
                                    auto res = impl::resolve_key_paths_in_group(resource,
                                                                                scalar_expr->params(),
                                                                                incoming_schema,
                                                                                context.column_uses);
                                    if (res.has_error()) {
                                        return res.convert_error<named_schema>();
                                    }
                                }
                                has_computed_column = true;
                            }
                        }
                        if (!has_computed_column) {
                            return result;
                        }
                    } else {
                        RETURN_IF_ERROR(bind_order());
                        struct column_key {
                            std::string result_alias;
                            std::string name;
                            logical_type type;
                            components::expressions::source_element_id_t source_element;
                            auto operator<=>(const column_key&) const = default;
                        };
                        std::set<column_key> seen_cols;
                        for (const auto& col : incoming_schema) {
                            std::string col_alias =
                                col.type.has_alias() ? std::string(col.type.alias()) : std::string{};
                            column_key key{col.result_alias, col_alias, col.type.type(), col.source_element};
                            if (!seen_cols.insert(std::move(key)).second) {
                                return core::error_t(
                                    core::error_code_t::ambiguous_column,
                                    std::pmr::string{"column '" + col_alias +
                                                         "' has multiple types; use explicit type selection",
                                                     resource});
                            }
                        }
                    }
                    if (node_select) {
                        named_schema result_schema(resource);
                        for (auto& expr : node_select->expressions()) {
                            if (expr->group() == expression_group::function ||
                                expr->group() == expression_group::compare || expr->group() == expression_group::cast) {
                                complex_logical_type out_type = expr->result_type();
                                const components::expressions::key_t* out_key = nullptr;
                                if (expr->group() == expression_group::function) {
                                    out_key = &static_cast<function_expression_t*>(expr.get())->key();
                                } else if (expr->group() == expression_group::compare) {
                                    out_key = &static_cast<compare_expression_t*>(expr.get())->key();
                                } else {
                                    out_key =
                                        &static_cast<components::expressions::cast_expression_t*>(expr.get())->key();
                                }
                                if (!out_key->is_null()) {
                                    out_type.set_alias(out_key->as_string());
                                }
                                result_schema.push_back(type_from_t{node->result_alias(), std::move(out_type)});
                                continue;
                            }
                            if (expr->group() != expression_group::scalar) {
                                continue;
                            }
                            auto* scalar_expr = reinterpret_cast<scalar_expression_t*>(expr.get());
                            if (scalar_expr->type() == scalar_type::get_field) {
                                auto* key_read = impl::read_column(expr);
                                if (key_read == nullptr) {
                                    return impl::column_read_without_a_column(resource);
                                }
                                const auto& key = *key_read;
                                if (!key.path().empty() && key.path().front() < incoming_schema.size()) {
                                    auto column = incoming_schema[key.path().front()];
                                    name_as_projected(scalar_expr, column.type);
                                    result_schema.push_back(std::move(column));
                                } else if (!key.path().empty()) {
                                    result_schema.push_back(
                                        type_from_t{node->result_alias(), column_type(key.path().front())});
                                }
                            } else if (scalar_expr->type() == scalar_type::star_expand) {
                                for (const auto& col : incoming_schema) {
                                    result_schema.push_back(col);
                                }
                            } else {
                                auto resolve_error = impl::resolve_scalar_output_type(
                                    context,
                                    scalar_expr,
                                    incoming_schema,
                                    parameters,
                                    components::compute::create_mask(components::compute::function_type_t::vector,
                                                                     components::compute::function_type_t::aggregate),
                                    nullptr,
                                    nullptr,
                                    literals);
                                if (resolve_error.contains_error()) {
                                    return resolve_error;
                                }
                                bool from_null = false;
                                if (scalar_expr->type() == scalar_type::constant && !scalar_expr->params().empty() &&
                                    components::expressions::is_parameter(scalar_expr->params().front())) {
                                    const auto slot =
                                        components::expressions::as_parameter(scalar_expr->params().front());
                                    from_null = parameters.type(slot).type() == components::types::logical_type::NA;
                                    RETURN_IF_ERROR(impl::type_output_parameter(context, node, scalar_expr, slot));
                                }
                                complex_logical_type out_type = expr->result_type();
                                if (!expr->key().is_null()) {
                                    out_type.set_alias(expr->key().as_string());
                                }
                                type_from_t entry{node->result_alias(), std::move(out_type)};
                                entry.from_null_literal = from_null;
                                result_schema.push_back(std::move(entry));
                            }
                        }
                        return result_schema;
                    }
                    // No projection: every incoming column is read (a bare `SELECT *`).
                    if (context.column_uses != nullptr) {
                        for (const auto& column : incoming_schema) {
                            if (column.origin.table_oid != components::catalog::INVALID_OID) {
                                context.column_uses->push_back(column.origin);
                            }
                        }
                    }
                    return incoming_schema;
                } else {
                    auto& exprs = node_group->expressions();
                    for (size_t expr_index = 0; expr_index < exprs.size();) {
                        if (exprs[expr_index]->group() != expression_group::scalar) {
                            expr_index++;
                            continue;
                        }
                        auto* scalar_expr = reinterpret_cast<scalar_expression_t*>(exprs[expr_index].get());
                        if (scalar_expr->type() != scalar_type::get_field) {
                            expr_index++;
                            continue;
                        }
                        auto* k_ref_read = impl::read_column(exprs[expr_index]);
                        if (k_ref_read == nullptr) {
                            return impl::column_read_without_a_column(resource);
                        }
                        auto& k_ref = *k_ref_read;
                        if (k_ref.storage().empty() || k_ref.storage().back() != "*") {
                            expr_index++;
                            continue;
                        }
                        // Copy before find_types (mutates via set_path) and erase (invalidates it).
                        components::expressions::key_t k_copy(k_ref);
                        auto field = validation::find_types(resource, k_copy, incoming_schema, context.column_uses);
                        if (field.has_error()) {
                            return field.convert_error<named_schema>();
                        }

                        auto& field_paths = field.value();
                        exprs.erase(exprs.begin() + static_cast<ptrdiff_t>(expr_index));
                        for (size_t j = 0; j < field_paths.size(); j++) {
                            components::expressions::key_t new_key(resource);
                            for (size_t sub_field_index = 0; sub_field_index + 1 < k_copy.storage().size();
                                 sub_field_index++)
                                new_key.storage().push_back(k_copy.storage()[sub_field_index]);
                            if (field_paths[j].type.has_alias()) {
                                new_key.storage().push_back(std::pmr::string(field_paths[j].type.alias(), resource));
                            }
                            new_key.set_path(field_paths[j].path);
                            exprs.insert(exprs.begin() + static_cast<ptrdiff_t>(expr_index + j),
                                         make_scalar_expression(resource, scalar_type::get_field, new_key));
                        }
                        expr_index += field_paths.size();
                    }

                    auto is_case_or_arithmetic = [](scalar_type t) -> bool {
                        switch (t) {
                            case scalar_type::case_expr:
                            case scalar_type::add:
                            case scalar_type::subtract:
                            case scalar_type::multiply:
                            case scalar_type::divide:
                            case scalar_type::mod:
                            case scalar_type::unary_minus:
                            case scalar_type::bit_and:
                            case scalar_type::bit_or:
                            case scalar_type::bit_xor:
                            case scalar_type::bit_not:
                            case scalar_type::shift_left:
                            case scalar_type::shift_right:
                                return true;
                            default:
                                return false;
                        }
                    };

                    std::pmr::vector<validation::precomputed_column_t> group_keys(resource);
                    named_schema grouping_schema(incoming_schema.begin(), incoming_schema.end(), resource);
                    for (const auto& expr : node_group->expressions()) {
                        if (expr->group() != expression_group::scalar) {
                            continue;
                        }
                        auto* scalar_expr = static_cast<scalar_expression_t*>(expr.get());
                        if (scalar_expr->type() != scalar_type::group_field) {
                            continue;
                        }
                        validation::precomputed_column_t key{resource};
                        // Reading a grouping key yields one value per group.
                        key.cardinality = cardinality_t::group;
                        if (scalar_expr->params().empty()) {
                            auto res = validation::validate_key(resource,
                                                                scalar_expr->key(),
                                                                &incoming_schema,
                                                                nullptr,
                                                                context.column_uses);
                            if (res.has_error()) {
                                return res.convert_error<named_schema>();
                            }
                            key.reference = scalar_expr->key();
                            group_keys.push_back(std::move(key));
                            continue;
                        }
                        // A vector-only mask is what refuses GROUP BY sum(x): an aggregate has no
                        // signature this clause admits.
                        validation::expression_context_t key_context{
                            context.resource,
                            incoming_schema,
                            parameters,
                            context.cast_registry,
                            context.function_registry,
                            context.execution_context,
                            components::compute::create_mask(components::compute::function_type_t::vector),
                            context.column_uses,
                            context.parameter_types};
                        key_context.reg_names = context.reg_names;
                        if (!components::expressions::is_expr(scalar_expr->params().front()) ||
                            !components::expressions::as_expr(scalar_expr->params().front())) {
                            return core::error_t(
                                core::error_code_t::protocol_violation,
                                std::pmr::string{"GROUP BY key holds an operand that is not an expression", resource});
                        }
                        auto& operand = components::expressions::as_expr(scalar_expr->params().front());
                        if (auto error = validation::resolve_expression(operand, key_context); error.contains_error()) {
                            return error;
                        }
                        // Held for comparison only — the resolved operand stays in the plan, and
                        // the comparison never mutates either side.
                        key.expression = operand;
                        key.reference = components::expressions::key_t{resource, scalar_expr->key().as_string()};
                        std::pmr::vector<size_t> path(resource);
                        path.push_back(grouping_schema.size());
                        key.reference.set_path(std::move(path));
                        auto key_type = operand->result_type();
                        key_type.set_alias(scalar_expr->key().as_string());
                        grouping_schema.emplace_back(type_from_t{node->result_alias(), key_type});
                        group_keys.push_back(std::move(key));
                    }

                    core::error_t compute_type_error = core::error_t::no_error();
                    auto compute_type_entry =
                        [&](scalar_expression_t* scalar_expr,
                            const named_schema& schema,
                            const std::pmr::vector<validation::precomputed_column_t>* keys) -> type_from_t {
                        validation::expression_context_t expression_context{
                            context.resource,
                            schema,
                            parameters,
                            context.cast_registry,
                            context.function_registry,
                            context.execution_context,
                            components::compute::create_mask(components::compute::function_type_t::vector),
                            context.column_uses,
                            context.parameter_types,
                            nullptr,
                            keys};
                        expression_context.literals = literals;
                        expression_context.reg_names = context.reg_names;
                        expression_ptr expression{scalar_expr};
                        if (auto error = validation::resolve_expression(expression, expression_context);
                            error.contains_error()) {
                            compute_type_error = error;
                            return type_from_t{node->result_alias(), complex_logical_type(logical_type::INVALID)};
                        }
                        auto result_type = scalar_expr->result_type();
                        if (!scalar_expr->key().is_null()) {
                            result_type.set_alias(scalar_expr->key().as_string());
                        }
                        return type_from_t{node->result_alias(), std::move(result_type)};
                    };

                    validation::expression_context_t projection_context{
                        context.resource,
                        grouping_schema,
                        parameters,
                        context.cast_registry,
                        context.function_registry,
                        context.execution_context,
                        components::compute::create_mask(components::compute::function_type_t::vector,
                                                         components::compute::function_type_t::aggregate,
                                                         components::compute::function_type_t::expand),
                        context.column_uses,
                        context.parameter_types,
                        nullptr,
                        &group_keys};
                    projection_context.literals = literals;
                    projection_context.reg_names = context.reg_names;
                    for (auto& expr : node_group->expressions()) {
                        if (expr->group() == expression_group::scalar) {
                            const auto kind = static_cast<scalar_expression_t*>(expr.get())->type();
                            if (kind == scalar_type::group_field) {
                                continue;
                            }
                            if (kind == scalar_type::star_expand) {
                                continue;
                            }
                        }
                        if (auto error = validation::resolve_expression(expr, projection_context);
                            error.contains_error()) {
                            return error;
                        }
                        const auto projected = expr->cardinality();
                        if (projected == cardinality_t::row) {
                            return core::error_t(core::error_code_t::sql_parse_error,
                                                 std::pmr::string{"column must appear in a GROUP BY clause or be "
                                                                  "used in an aggregate function",
                                                                  resource});
                        }
                    }

                    size_t select_end = node_group->expressions().size() - node_group->internal_aggregate_count;
                    named_schema key_schema(resource);
                    std::pmr::vector<impl::group_output_t> group_outputs(resource);
                    auto shows = [&](const expression_ptr& expr, const column_path* source) {
                        const bool reads_input =
                            source != nullptr && !source->empty() && source->front() < incoming_schema.size();
                        group_outputs.push_back(
                            impl::group_output_t{reads_input ? column_path{*source, resource} : column_path{resource},
                                                 expr});
                    };
                    auto shows_resolved = [&](const expression_ptr& expr) {
                        auto type = expr->result_type();
                        if (!expr->key().is_null()) {
                            type.set_alias(expr->key().as_string());
                        }
                        result.emplace_back(type_from_t{node->result_alias(), std::move(type)});
                        shows(expr, nullptr);
                        key_schema.emplace_back(result.back());
                    };
                    std::vector<size_t> post_agg_indices;
                    std::vector<size_t> agg_result_positions;

                    for (size_t i = 0; i < node_group->expressions().size(); i++) {
                        auto& expr = node_group->expressions()[i];
                        if (expr->group() == expression_group::scalar) {
                            auto* scalar_expr = reinterpret_cast<scalar_expression_t*>(expr.get());
                            if (scalar_expr->type() == scalar_type::get_field) {
                                auto* key_read = impl::read_column(expr);
                                if (key_read == nullptr) {
                                    return impl::column_read_without_a_column(resource);
                                }
                                auto& key = *key_read;
                                auto res = validation::validate_key(resource,
                                                                    key,
                                                                    &grouping_schema,
                                                                    nullptr,
                                                                    context.column_uses);
                                if (res.has_error()) {
                                    return res.convert_error<named_schema>();
                                }

                                const auto& col_type = grouping_schema[key.path()[0]].type;
                                const components::types::complex_logical_type* res_type = &col_type;
                                for (size_t j = 1; j < key.path().size(); j++) {
                                    if (!res_type->is_nested()) {
                                        return core::error_t(
                                            core::error_code_t::wrong_object_type,

                                            std::pmr::string{"trying to access field of non-nested type", resource});
                                    } else if (res_type->type() == logical_type::STRUCT) {
                                        res_type = &res_type->child_types()[key.path()[j]];
                                    } else {
                                        res_type = &res_type->child_type();
                                    }
                                }
                                auto field_type = *res_type;
                                name_as_projected(scalar_expr, field_type);
                                result.emplace_back(type_from_t{node->result_alias(), std::move(field_type)});
                                shows(expr, &key.path());
                                key_schema.emplace_back(result.back());
                            } else if (scalar_expr->type() == scalar_type::group_field) {
                                if (scalar_expr->params().empty()) {
                                    auto& key = scalar_expr->key();
                                    auto res = validation::validate_key(resource,
                                                                        key,
                                                                        &incoming_schema,
                                                                        nullptr,
                                                                        context.column_uses);
                                    if (res.has_error()) {
                                        return res.convert_error<named_schema>();
                                    }
                                }
                            } else if (scalar_expr->type() == scalar_type::constant) {
                                complex_logical_type constant_type = scalar_expr->result_type();
                                if (!scalar_expr->params().empty() &&
                                    components::expressions::is_parameter(scalar_expr->params().front())) {
                                    const auto slot =
                                        components::expressions::as_parameter(scalar_expr->params().front());
                                    RETURN_IF_ERROR(impl::type_output_parameter(context, node, scalar_expr, slot));
                                    constant_type = validation::is_stamped(scalar_expr->result_type())
                                                        ? scalar_expr->result_type()
                                                        : parameters.type(slot);
                                }
                                if (!scalar_expr->key().is_null()) {
                                    constant_type.set_alias(scalar_expr->key().as_string());
                                }
                                result.emplace_back(type_from_t{node->result_alias(), constant_type});
                                shows(expr, nullptr);
                                key_schema.emplace_back(result.back());
                            } else if (is_case_or_arithmetic(scalar_expr->type())) {
                                auto res = impl::resolve_key_paths_in_group(resource,
                                                                            scalar_expr->params(),
                                                                            grouping_schema,
                                                                            context.column_uses);
                                if (res.has_error()) {
                                    post_agg_indices.push_back(i);
                                } else {
                                    auto entry = compute_type_entry(scalar_expr, grouping_schema, &group_keys);
                                    if (compute_type_error.contains_error()) {
                                        return compute_type_error;
                                    }
                                    result.emplace_back(entry);
                                    shows(expr, nullptr);
                                    key_schema.emplace_back(entry);
                                }
                            } else if (scalar_expr->type() == scalar_type::coalesce) {
                                shows_resolved(expr);
                            }
                        } else if (expr->group() == expression_group::aggregate) {
                            auto* agg_expr = reinterpret_cast<aggregate_expression_t*>(expr.get());
                            bool is_internal = (i >= select_end);

                            validation::expression_context_t aggregate_context{
                                context.resource,
                                grouping_schema,
                                parameters,
                                context.cast_registry,
                                context.function_registry,
                                context.execution_context,
                                components::compute::create_mask(components::compute::function_type_t::aggregate),
                                context.column_uses,
                                context.parameter_types};
                            aggregate_context.reg_names = context.reg_names;
                            if (auto error = validation::resolve_expression(expr, aggregate_context);
                                error.contains_error()) {
                                return error;
                            }
                            if (!is_internal) {
                                result.emplace_back(type_from_t{node->result_alias(), agg_expr->result_type()});
                                if (!agg_expr->key().is_null()) {
                                    result.back().type.set_alias(agg_expr->key().as_string());
                                }
                                shows(expr, nullptr);
                                agg_result_positions.push_back(result.size() - 1);
                            }
                        } else if (expr->group() == expression_group::function ||
                                   expr->group() == expression_group::compare ||
                                   expr->group() == expression_group::cast) {
                            shows_resolved(expr);
                        } else {
                            return core::error_t(core::error_code_t::unimplemented_yet,
                                                 std::pmr::string{"unrecognized state in validate_schema", resource});
                        }
                    }

                    named_schema post_agg_schema(result);

                    for (size_t pa_idx : post_agg_indices) {
                        auto& expr = node_group->expressions()[pa_idx];
                        auto* scalar_expr = reinterpret_cast<scalar_expression_t*>(expr.get());

                        auto res2 = impl::resolve_key_paths_in_group(resource,
                                                                     scalar_expr->params(),
                                                                     post_agg_schema,
                                                                     context.column_uses);
                        if (res2.has_error()) {
                            return res2.convert_error<named_schema>();
                        }
                        scalar_expr->key().set_path({SIZE_MAX});

                        auto entry = compute_type_entry(scalar_expr, post_agg_schema, nullptr);
                        if (compute_type_error.contains_error()) {
                            return compute_type_error;
                        }
                        result.emplace_back(entry);
                        shows(expr, nullptr);
                    }

                    if (node_select) {
                        size_t agg_cursor = 0;
                        for (auto& expr : node_select->expressions()) {
                            if (expr->group() != expression_group::scalar) {
                                continue;
                            }
                            auto* scalar_expr = reinterpret_cast<scalar_expression_t*>(expr.get());
                            if (scalar_expr->type() == scalar_type::get_field) {
                                auto* key_read = impl::read_column(expr);
                                if (key_read == nullptr) {
                                    return impl::column_read_without_a_column(resource);
                                }
                                auto& key = *key_read;
                                if (key.path().empty()) {
                                    auto res = validation::validate_key(resource,
                                                                        key,
                                                                        &key_schema,
                                                                        nullptr,
                                                                        context.column_uses);
                                    if (res.has_error()) {
                                        if (agg_cursor >= agg_result_positions.size()) {
                                            return res.convert_error<named_schema>();
                                        }
                                        key.set_path({agg_result_positions[agg_cursor++]});
                                    }
                                }
                            } else if (scalar_expr->type() != scalar_type::constant &&
                                       scalar_expr->type() != scalar_type::star_expand) {
                                auto res = impl::resolve_key_paths_in_group(resource,
                                                                            scalar_expr->params(),
                                                                            result,
                                                                            context.column_uses);
                                if (res.has_error()) {
                                    return res.convert_error<named_schema>();
                                }
                                auto resolve_error = impl::resolve_scalar_output_type(
                                    context,
                                    scalar_expr,
                                    result,
                                    parameters,
                                    components::compute::create_mask(components::compute::function_type_t::vector));
                                if (resolve_error.contains_error()) {
                                    return resolve_error;
                                }
                            }
                        }
                    }

                    if (node_select && node_select->expressions().empty()) {
                        auto& children = node->children();
                        children.erase(std::remove_if(children.begin(),
                                                      children.end(),
                                                      [node_select](const components::logical_plan::node_ptr& child) {
                                                          return child.get() == node_select;
                                                      }),
                                       children.end());
                        node_select = nullptr;
                    }
                    RETURN_IF_ERROR(impl::bind_grouped_order(context,
                                                             node,
                                                             aggregate_node,
                                                             node_group,
                                                             node_sort,
                                                             node_select,
                                                             incoming_schema,
                                                             grouping_schema,
                                                             group_keys,
                                                             result,
                                                             group_outputs,
                                                             parameters));
                    drop_sort_without_keys();
                    if (node_sort) {
                        RETURN_IF_ERROR(impl::check_order_keys_bound(resource, node_sort));
                    }
                }
                if (node_having && !node_having->expressions().empty()) {
                    auto& having = node_having->expressions()[0];
                    if (having->group() == expression_group::compare) {
                        auto* cmp_expr = reinterpret_cast<compare_expression_t*>(having.get());
                        auto res = impl::validate_schema(context, cmp_expr, parameters, &result);
                        if (res.has_error()) {
                            return res;
                        }
                    } else if (auto error = impl::resolve_boolean_clause(context, having, parameters, &result);
                               error.contains_error()) {
                        return error;
                    }
                }
                // cleanup of group output schema
                if (node_group) {
                    std::pmr::vector<complex_logical_type> group_types(resource);
                    group_types.reserve(result.size());
                    for (const auto& column : result) {
                        group_types.push_back(column.type);
                    }
                    node_group->set_output_types(std::move(group_types));
                }
                if (node_group && !node_select && aggregate_node->output_width() > 0) {
                    result.erase(result.begin() + static_cast<ptrdiff_t>(aggregate_node->output_width()), result.end());
                }
                if (node_group && node_select) {
                    named_schema projected(resource);
                    projected.reserve(node_select->expressions().size());
                    for (const auto& expr : node_select->expressions()) {
                        if (expr->group() != expression_group::scalar) {
                            return core::error_t(
                                core::error_code_t::protocol_violation,
                                std::pmr::string{"a select over the groups projects an expression that is not scalar",
                                                 resource});
                        }
                        auto* scalar_expr = static_cast<scalar_expression_t*>(expr.get());
                        if (scalar_expr->type() != scalar_type::get_field) {
                            auto entry = type_from_t{node->result_alias(), scalar_expr->result_type()};
                            if (!scalar_expr->key().is_null()) {
                                entry.type.set_alias(scalar_expr->key().as_string());
                            }
                            projected.push_back(std::move(entry));
                            continue;
                        }
                        auto* key_read = impl::read_column(expr);
                        if (key_read == nullptr) {
                            return impl::column_read_without_a_column(resource);
                        }
                        const auto& key = *key_read;
                        auto entry = result[key.path().front()];
                        for (size_t depth = 1; depth < key.path().size(); depth++) {
                            entry.type = entry.type.type() == logical_type::STRUCT
                                             ? entry.type.child_types()[key.path()[depth]]
                                             : entry.type.child_type();
                        }
                        projected.push_back(std::move(entry));
                    }
                    result = std::move(projected);
                }
                break;
            }
            case node_type::data_t: {
                auto* node_data = reinterpret_cast<node_data_t*>(node);
                RETURN_IF_ERROR(apply_written_casts(context, node_data));
                if (literals == untyped_literals::become_text) {
                    if (auto error = settle_values_columns(context, node_data); error.contains_error()) {
                        return error;
                    }
                }
                const auto& chunk = node_data->data_chunk();
                result.reserve(chunk.column_count());
                for (const auto& column : chunk.data) {
                    result.emplace_back(type_from_t{node->result_alias(), column.type()});
                }
                break;
            }
            case node_type::function_t: {
                auto* function_node = reinterpret_cast<node_function_t*>(node);
                for (const auto& arg : function_node->args()) {
                    if (!std::holds_alternative<core::parameter_id_t>(arg)) {
                        return core::error_t(
                            core::error_code_t::unimplemented_yet,
                            std::pmr::string{"table functions with correlated arguments require LATERAL "
                                             "(not yet supported)",
                                             resource});
                    }
                }

                const named_schema no_input(resource);
                validation::expression_context_t call_context{
                    resource,
                    no_input,
                    parameters,
                    context.cast_registry,
                    context.function_registry,
                    context.execution_context,
                    components::compute::create_mask(components::compute::function_type_t::vector,
                                                     components::compute::function_type_t::expand),
                    context.column_uses,
                    context.parameter_types};
                call_context.reg_names = context.reg_names;
                expression_ptr call{function_node->call()};
                if (auto error = validation::resolve_expression(call, call_context); error.contains_error()) {
                    return error;
                }
                const std::string& alias =
                    function_node->result_alias().empty() ? function_node->name() : function_node->result_alias();
                complex_logical_type out_type = function_node->call()->result_type();
                out_type.set_alias(function_node->column_name());
                result.emplace_back(type_from_t{alias, std::move(out_type)});
                break;
            }
            case node_type::join_t: {
                const auto* join_node = static_cast<const node_join_t*>(node);
                if (join_node->is_lateral() &&
                    (join_node->type() == join_type::right || join_node->type() == join_type::full)) {
                    return core::error_t(
                        core::error_code_t::unimplemented_yet,
                        std::pmr::string{"RIGHT/FULL JOIN LATERAL is not supported: a LATERAL reference cannot "
                                         "appear on the right side of a RIGHT or FULL join",
                                         resource});
                }
                auto left_schema = validate_schema(context, node->children().front().get(), parameters, cte_schemas);
                if (left_schema.has_error()) {
                    return left_schema;
                }
                // Tag outer columns with outer source element so inner namesakes cannot capture them.
                if (speculative_scalar_join(join_node)) {
                    if (const auto outer_element = node->children().front()->source_element();
                        outer_element != components::expressions::NO_SOURCE_ELEMENT) {
                        for (auto& column : left_schema.value()) {
                            if (column.source_element == components::expressions::NO_SOURCE_ELEMENT) {
                                column.source_element = outer_element;
                            }
                        }
                    }
                }
                // A nested join on the left is an input with an id of its own but no columns of its own.
                if (const auto input = node->children().front()->source_element();
                    input != components::expressions::NO_SOURCE_ELEMENT) {
                    for (auto& column : left_schema.value()) {
                        if (column.source_element != input) {
                            column.joined_inputs.push_back(input);
                        }
                    }
                }
                const storage_parameters* inner_parameters = &parameters;
                std::optional<storage_parameters> lateral_parameters;
                if (join_node->is_lateral() && !join_node->correlations().empty()) {
                    lateral_parameters.emplace(parameters.clone(resource));
                    for (const auto& correlation : join_node->correlations()) {
                        const auto& param_id = correlation.first;
                        const auto& key = correlation.second;
                        const std::string full = key.as_string();
                        const std::string last = key.storage().empty() ? full
                                                                       : std::string(key.storage().back().data(),
                                                                                     key.storage().back().size());
                        bool found = false;
                        for (const auto& outer_col : left_schema.value()) {
                            if (outer_col.type.has_alias() &&
                                (outer_col.type.alias() == full || outer_col.type.alias() == last)) {
                                lateral_parameters->set(param_id,
                                                        components::vector::make_null(resource, outer_col.type));
                                found = true;
                                break;
                            }
                        }
                        if (!found) {
                            const std::string written =
                                key.has_qualifier() ? std::string(key.qualifier()) + "." + full : full;
                            return core::error_t(core::error_code_t::undefined_column,
                                                 std::pmr::string{"column " + written + " does not exist", resource});
                        }
                    }
                    inner_parameters = &*lateral_parameters;
                }
                // Validate speculative LATERAL body with outer fallback: no outer hit -> uncorrelated;
                // lifted equalities -> ordinary join (with GROUP BY for scalars); remaining outer refs -> refuse.
                std::pmr::vector<expression_ptr> lifted(resource);
                size_t exposed_keys = 0;
                const bool speculative_scalar = join_node->type() == join_type::left;
                if (join_node->is_lateral() && join_node->correlations().empty() &&
                    ((join_node->type() == join_type::semi || join_node->type() == join_type::anti) ||
                     speculative_scalar)) {
                    validation::outer_scope_t outer_level{&left_schema.value()};
                    validation::validation_context_t body_context = context;
                    body_context.outer_scope = &outer_level;
                    auto body_schema =
                        validate_schema(body_context, node->children().back().get(), *inner_parameters, cte_schemas);
                    if (body_schema.has_error()) {
                        return body_schema;
                    }
                    const size_t row_width = body_row_width(node->children().back().get(), body_schema.value().size());
                    node_join_t* mutable_join = const_cast<node_join_t*>(join_node);
                    if (!outer_level.hit) {
                        // Uncorrelated body: keep ON = all_true and run once (scalar enforces single_match).
                        mutable_join->set_lateral(false);
                        if (speculative_scalar) {
                            mutable_join->set_single_match(true);
                        }
                    } else if (speculative_scalar) {
                        if (body_has_shape_modifiers(node->children().back().get(), true)) {
                            return core::error_t(
                                core::error_code_t::unimplemented_yet,
                                std::pmr::string{"a correlated scalar body with LIMIT/OFFSET, GROUP BY, HAVING or "
                                                 "DISTINCT has no supported rewrite",
                                                 resource});
                        }
                        lift_outer_conjuncts(node->children().back().get(), row_width, resource, lifted);
                        if (lifted.empty() || body_reads_outer(node->children().back().get(), row_width)) {
                            return core::error_t(
                                core::error_code_t::unimplemented_yet,
                                std::pmr::string{"a scalar body may read an outer column only in an equality the "
                                                 "join can take into its ON",
                                                 resource});
                        }
                        exposed_keys = group_by_lifted_keys(node->children().back().get(),
                                                            row_width,
                                                            lifted,
                                                            left_schema.value(),
                                                            node->children().back()->source_element(),
                                                            resource);
                        mutable_join->set_lateral(false);
                        mutable_join->expressions().clear();
                        if (lifted.size() == 1) {
                            mutable_join->expressions().push_back(lifted.front());
                        } else {
                            auto combined = make_compare_union_expression(resource, compare_type::union_and);
                            for (auto& conjunct : lifted) {
                                combined->append_child(std::move(conjunct));
                            }
                            mutable_join->expressions().push_back(std::move(combined));
                        }
                    } else if (body_has_shape_modifiers(node->children().back().get(), false)) {
                        return core::error_t(
                            core::error_code_t::unimplemented_yet,
                            std::pmr::string{"a correlated EXISTS body with LIMIT/OFFSET, GROUP BY, HAVING, "
                                             "DISTINCT or an aggregate has no supported rewrite",
                                             resource});
                    } else {
                        lift_outer_conjuncts(node->children().back().get(), row_width, resource, lifted);
                        if (lifted.empty() || body_reads_outer(node->children().back().get(), row_width)) {
                            return core::error_t(
                                core::error_code_t::unimplemented_yet,
                                std::pmr::string{"an EXISTS body may read an outer column only in an equality the "
                                                 "join can take into its ON",
                                                 resource});
                        }
                        // Correlation now lives in ON (re-resolved over the joined row below); drop lateral flag.
                        mutable_join->set_lateral(false);
                        mutable_join->expressions().clear();
                        if (lifted.size() == 1) {
                            mutable_join->expressions().push_back(lifted.front());
                        } else {
                            auto combined = make_compare_union_expression(resource, compare_type::union_and);
                            for (auto& conjunct : lifted) {
                                combined->append_child(std::move(conjunct));
                            }
                            mutable_join->expressions().push_back(std::move(combined));
                        }
                    }
                }
                auto right_schema =
                    validate_schema(context, node->children().back().get(), *inner_parameters, cte_schemas);
                if (right_schema.has_error()) {
                    return right_schema;
                }
                // Tag inner output columns with the derived source element so outer namesakes cannot capture them.
                if (const auto inner_element = node->children().back()->source_element();
                    inner_element != components::expressions::NO_SOURCE_ELEMENT) {
                    for (auto& column : right_schema.value()) {
                        if (column.source_element == components::expressions::NO_SOURCE_ELEMENT) {
                            column.source_element = inner_element;
                        }
                    }
                }
                auto expr_res =
                    impl::validate_schema(context,
                                          reinterpret_cast<compare_expression_t*>(node->expressions()[0].get()),
                                          parameters,
                                          &left_schema.value(),
                                          &right_schema.value());
                if (expr_res.has_error()) {
                    return expr_res;
                }
                if (exposed_keys > 0 && right_schema.value().size() >= exposed_keys) {
                    // The ON has read the twins; above the join they are service columns under names no
                    // outer level holds, so the outer query's own bare namesakes stay alone in the row.
                    auto& right = right_schema.value();
                    for (size_t i = 0; i < exposed_keys; i++) {
                        right[right.size() - 1 - i].type.set_alias("__scalar_key" + std::to_string(i));
                    }
                }

                // TODO: merge using join type, because some join types allow duplicate names in result, while others do not
                if (join_node->type() == join_type::semi || join_node->type() == join_type::anti) {
                    result = std::move(left_schema.value());
                } else {
                    result = validation::merge_schemas(resource,
                                                       std::move(left_schema.value()),
                                                       std::move(right_schema.value()));
                }
                break;
            }
            case node_type::insert_on_conflict_t: {
                auto* statement = static_cast<node_insert_on_conflict_t*>(node);
                auto inserted = validate_schema(context, statement->insert(), parameters, cte_schemas);
                if (inserted.has_error()) {
                    return inserted;
                }
                if (auto resolved = impl::resolve_on_conflict(context, statement, parameters);
                    resolved.contains_error()) {
                    return resolved;
                }
                if (statement->children().size() > 1) {
                    auto updated = validate_schema(context, statement->children()[1].get(), parameters, cte_schemas);
                    if (updated.has_error()) {
                        return updated;
                    }
                }
                return inserted;
            }
            case node_type::insert_t: {
                auto* insert_node = reinterpret_cast<node_insert_t*>(node);
                if (insert_node->is_catalog_write()) {
                    RETURN_IF_ERROR(check_catalog_write(resource, *insert_node));
                    return named_schema(resource);
                }
                if (auto guard = check_dml_target_not_catalog(resource, node); guard.contains_error()) {
                    return guard;
                }
                const auto* tbl_ins = insert_node->table_metadata();
                if (!tbl_ins) {
                    return core::error_t(
                        core::error_code_t::table_not_exists,
                        std::pmr::string{"relation \"" + node->target().to_string() + "\" does not exist", resource});
                }

                // The target columns type the literals of the source (PostgreSQL: p_resolve_unknowns off).
                auto incoming_schema = validate_schema(context,
                                                       node->children().front().get(),
                                                       parameters,
                                                       cte_schemas,
                                                       untyped_literals::stay_untyped);
                if (incoming_schema.has_error()) {
                    return incoming_schema;
                }
                named_schema table_schema(resource);
                bool is_computed = false;
                const std::string target_relname_ins = tbl_ins ? tbl_ins->name.t : std::string{};
                if (tbl_ins && tbl_ins->relkind != 'g') {
                    for (const auto& column : tbl_ins->columns) {
                        table_schema.emplace_back(
                            type_from_t{node->result_alias().empty() ? target_relname_ins : node->result_alias(),
                                        column.type});
                    }
                } else if (tbl_ins && tbl_ins->relkind == 'g') {
                    is_computed = true;
                    for (const auto& column : tbl_ins->columns) {
                        table_schema.emplace_back(type_from_t{target_relname_ins, column.type});
                    }
                }
                // ARRAY/STRUCT/UNION/LIST/MAP crash table_storage_t::adopt_schema (SIGSEGV).
                auto is_simple_chunk = [&]() {
                    for (const auto& nt : incoming_schema.value()) {
                        const auto lt = nt.type.type();
                        if (lt == components::types::logical_type::ARRAY ||
                            lt == components::types::logical_type::LIST ||
                            lt == components::types::logical_type::STRUCT ||
                            lt == components::types::logical_type::UNION ||
                            lt == components::types::logical_type::MAP) {
                            return false;
                        }
                    }
                    return true;
                };
                if (is_computed && !is_simple_chunk()) {
                    return core::error_t(
                        core::error_code_t::unimplemented_yet,
                        std::pmr::string{"insert_node: complex types (ARRAY/STRUCT/UNION/LIST/MAP) "
                                         "are not yet supported on relkind='g' (dynamic-schema) tables",
                                         resource});
                }
                // Unchecked, this crashes column_segment_t ("no segment storage for physical type 127").
                if (is_computed) {
                    const auto& source_columns = incoming_schema.value();
                    const bool written_names_align = insert_node->key_translation().size() == source_columns.size();
                    for (size_t i = 0; i < source_columns.size(); i++) {
                        if (source_columns[i].type.type() != components::types::logical_type::NA) {
                            continue;
                        }
                        std::string column_name;
                        if (written_names_align) {
                            column_name = insert_node->key_translation()[i].as_string();
                        } else if (source_columns[i].type.has_alias()) {
                            column_name = std::string(source_columns[i].type.alias());
                        }
                        std::string named =
                            column_name.empty() ? std::string{} : std::string{" \""} + column_name + "\"";
                        return core::error_t(
                            core::error_code_t::indeterminate_datatype,
                            std::pmr::string{"insert_node: INSERT into dynamic-schema table '" + target_relname_ins +
                                                 "': source column " + std::to_string(i + 1) + named +
                                                 " is NULL in every row, so there is no type to create the "
                                                 "column from",
                                             resource});
                    }
                }
                auto bind_computed_rename = [&]() -> core::error_t {
                    if (insert_node->key_translation().empty()) {
                        return core::error_t::no_error();
                    }
                    if (insert_node->key_translation().size() != incoming_schema.value().size()) {
                        return core::error_t(
                            core::error_code_t::sql_parse_error,
                            std::pmr::string{insert_arity_disagreement(insert_node->key_translation().size(),
                                                                       incoming_schema.value().size()),
                                             resource});
                    }
                    components::logical_plan::insert_column_bindings_t bindings(insert_node->resource());
                    bindings.reserve(incoming_schema.value().size());
                    for (size_t i = 0; i < incoming_schema.value().size(); i++) {
                        std::string target_name = insert_node->key_translation()[i].as_string();
                        // The column takes the written type; an untyped literal is stored as text.
                        const auto& incoming_type = incoming_schema.value()[i].type;
                        components::logical_plan::insert_column_binding_t binding{
                            .target_index = i,
                            .target_name = std::pmr::string{target_name.c_str(), insert_node->resource()},
                            .target_type = incoming_type,
                            .source_type = incoming_type,
                            .cast = {}};
                        if (incoming_type.type() == logical_type::STRING_LITERAL) {
                            binding.target_type = complex_logical_type{logical_type::TEXT};
                            binding.target_type.set_alias(std::string(incoming_type.alias()));
                            auto cast = cast_registry->resolve(incoming_type,
                                                               binding.target_type,
                                                               components::casts::cast_type::implicit);
                            assert(cast.has_value() && "a literal always reaches text");
                            binding.cast = std::move(*cast);
                        }
                        bindings.emplace_back(std::move(binding));
                    }
                    insert_node->set_column_bindings(std::move(bindings));
                    auto* source_child = node->children().front().get();
                    if (source_child->has_output_types()) {
                        auto renamed = source_child->output_types();
                        const size_t bound = std::min(renamed.size(), insert_node->key_translation().size());
                        for (size_t i = 0; i < bound; i++) {
                            renamed[i].set_alias(insert_node->key_translation()[i].as_string());
                        }
                        source_child->set_output_types(std::move(renamed));
                    }
                    return core::error_t::no_error();
                };
                // VALUES without a column list names its columns by position only; a dynamic-schema table
                // takes its column names from the INSERT.
                auto* source_values = node->children().front()->type() == node_type::data_t
                                          ? static_cast<node_data_t*>(node->children().front().get())
                                          : nullptr;
                if (is_computed && source_values != nullptr && !source_values->deferred_cells().empty()) {
                    return core::error_t(core::error_code_t::datatype_mismatch,
                                         std::pmr::string{"INSERT into dynamic-schema table \"" + target_relname_ins +
                                                              "\": a column holds values of differing types, so "
                                                              "there is no declared type to coerce them to",
                                                          resource});
                }
                if (is_computed && insert_node->key_translation().empty() &&
                    node->children().front()->type() == node_type::data_t) {
                    return core::error_t(core::error_code_t::unimplemented_yet,
                                         std::pmr::string{"INSERT into dynamic-schema table \"" + target_relname_ins +
                                                              "\" needs a column list: its columns are named "
                                                              "by the INSERT",
                                                          resource});
                }
                if (table_schema.empty()) {
                    // Must stay relkind='r' (test_persistence::zero_column_regular_table_stays_regular).
                    if (!is_computed) {
                        return core::error_t(core::error_code_t::sql_parse_error,
                                             std::pmr::string{"insert_node: table '" + target_relname_ins +
                                                                  "' has no columns; INSERT needs at least one column",
                                                              resource});
                    }
                    if (auto rename_err = bind_computed_rename(); rename_err.contains_error()) {
                        return rename_err;
                    }
                } else if (is_computed && is_simple_chunk()) {
                    if (auto rename_err = bind_computed_rename(); rename_err.contains_error()) {
                        return rename_err;
                    }
                } else {
                    // PostgreSQL 18 transformInsertRow: the target columns are the list, or every column of the
                    // table; more values than targets is refused, fewer only with a list.
                    const auto& listed = insert_node->key_translation();
                    const std::size_t targets = listed.empty() ? table_schema.size() : listed.size();
                    // COPY's rows give a field to every target column; no rows give none.
                    const std::size_t incoming_width = incoming_schema.value().size();
                    if (insert_node->from_copy() && source_values != nullptr && source_values->size() > 0) {
                        if (incoming_width > targets) {
                            return core::error_t(core::error_code_t::bad_copy_file_format,
                                                 std::pmr::string{"extra data after last expected column", resource});
                        }
                        if (incoming_width < targets) {
                            return core::error_t(core::error_code_t::bad_copy_file_format,
                                                 std::pmr::string{"missing data for column \"" +
                                                                      tbl_ins->columns[incoming_width].attname + "\"",
                                                                  resource});
                        }
                    }
                    if (incoming_schema.value().size() > targets) {
                        return core::error_t(
                            core::error_code_t::sql_parse_error,
                            std::pmr::string{"INSERT has more expressions than target columns", resource});
                    }
                    if (!listed.empty() && incoming_schema.value().size() < targets) {
                        return core::error_t(
                            core::error_code_t::sql_parse_error,
                            std::pmr::string{"INSERT has more target columns than expressions", resource});
                    }
                    for (auto& key : insert_node->key_translation()) {
                        auto key_res =
                            validation::validate_key(resource, key, &table_schema, nullptr, context.column_uses);
                        if (key_res.has_error()) {
                            return key_res.convert_error<named_schema>();
                        }
                    }
                    const bool source_is_raw_values = node->children().front()->type() == node_type::data_t;
                    components::logical_plan::insert_column_bindings_t bindings(insert_node->resource());
                    bindings.reserve(incoming_schema.value().size());
                    for (size_t i = 0; i < incoming_schema.value().size(); i++) {
                        // TODO: support partial inserts into complex types
                        size_t key_pos = i;
                        if (!insert_node->key_translation().empty() && source_is_raw_values &&
                            incoming_schema.value()[i].type.has_alias()) {
                            const std::string written_name{incoming_schema.value()[i].type.alias()};
                            const auto& keys = insert_node->key_translation();
                            auto key_it = std::find_if(keys.begin(), keys.end(), [&written_name](const auto& key) {
                                return key.as_string() == written_name;
                            });
                            if (key_it == keys.end()) {
                                return core::error_t(core::error_code_t::undefined_column,
                                                     std::pmr::string{"insert_node: VALUES column '" + written_name +
                                                                          "' is not in the INSERT column list",
                                                                      resource});
                            }
                            key_pos = static_cast<size_t>(key_it - keys.begin());
                        }
                        size_t index = insert_node->key_translation().empty()
                                           ? i
                                           : insert_node->key_translation()[key_pos].path().front();
                        const auto& corresponding_table_type = table_schema[index].type;
                        const auto& incoming_type = incoming_schema.value()[i].type;

                        std::string target_name = insert_node->key_translation().empty()
                                                      ? tbl_ins->columns[index].attname
                                                      : insert_node->key_translation()[key_pos].as_string();
                        components::logical_plan::insert_column_binding_t binding{
                            .target_index = index,
                            .target_name = std::pmr::string{target_name.c_str(), insert_node->resource()},
                            .target_type = corresponding_table_type,
                            .source_type = incoming_type,
                            .cast = {}};
                        if (incoming_type != corresponding_table_type) {
                            auto cast = cast_registry->resolve(incoming_type,
                                                               corresponding_table_type,
                                                               components::casts::cast_type::assignment);
                            if (!cast.has_value()) {
                                return core::error_t(
                                    core::error_code_t::datatype_mismatch,
                                    std::pmr::string{"insert_node: column '" + tbl_ins->columns[index].attname +
                                                         "' is of type " +
                                                         components::catalog::describe_type(corresponding_table_type) +
                                                         " but the inserted value is of type " +
                                                         components::catalog::describe_type(incoming_type) +
                                                         "; no cast between them may be applied on assignment",
                                                     resource});
                            }
                            binding.cast = std::move(*cast);
                        }
                        bindings.emplace_back(std::move(binding));
                    }
                    insert_node->set_column_bindings(std::move(bindings));
                    if (source_values == nullptr) {
                        // INSERT ... SELECT: only an untyped literal (or NULL) takes the target column's declared
                        // type — otherwise a backend's type would be converted by conformance instead of the
                        // insert's own cast. Every other source type stays as planned.
                        auto* source_child = node->children().front().get();
                        if (source_child->has_output_types()) {
                            auto source_types = source_child->output_types();
                            const auto& bound = insert_node->column_bindings();
                            const size_t width = std::min(source_types.size(), bound.size());
                            for (size_t i = 0; i < width; ++i) {
                                const auto kind = source_types[i].type();
                                if (kind != logical_type::STRING_LITERAL && kind != logical_type::NA) {
                                    continue;
                                }
                                auto type = bound[i].target_type;
                                type.set_alias(std::string(bound[i].target_name));
                                source_types[i] = std::move(type);
                            }
                            source_child->set_output_types(std::move(source_types));
                        }
                    }

                    // Each deferred cell is cast to the TABLE column's type by assignment, as PostgreSQL's
                    // transformInsertRow does.
                    components::logical_plan::deferred_cells_t no_cells(resource);
                    auto& cells = source_values != nullptr ? source_values->deferred_cells() : no_cells;
                    for (auto& cell : cells) {
                        if (cell.column >= insert_node->column_bindings().size()) {
                            return core::error_t(core::error_code_t::internal_error,
                                                 std::pmr::string{"insert_node: a deferred VALUES cell points outside "
                                                                  "the INSERT columns",
                                                                  resource});
                        }
                        const auto& binding = insert_node->column_bindings()[cell.column];
                        if (cell.value.type() == binding.target_type) {
                            continue;
                        }
                        auto cast = cast_registry->resolve(cell.value.type(),
                                                           binding.target_type,
                                                           components::casts::cast_type::assignment);
                        if (!cast.has_value()) {
                            return core::error_t(
                                core::error_code_t::datatype_mismatch,
                                std::pmr::string{"column \"" + std::string(binding.target_name) + "\" is of type " +
                                                     components::catalog::format_type_be(binding.target_type, false) +
                                                     " but expression is of type " +
                                                     components::catalog::format_type_be(cell.value.type(), false),
                                                 resource});
                        }
                        cell.cast = std::move(*cast);
                    }
                }
                // PostgreSQL 18 transforms VALUES before RETURNING and ON CONFLICT: a $n of a VALUES column has
                // its type there (analyze.c:830-984, then :1040 and :1237).
                RETURN_IF_ERROR(impl::type_values_parameters(context, insert_node));
                if (!insert_node->returning().empty() && !table_schema.empty()) {
                    auto ret_err = impl::resolve_returning_columns(context,
                                                                   &insert_node->returning(),
                                                                   &table_schema,
                                                                   nullptr,
                                                                   parameters);
                    if (ret_err.contains_error()) {
                        return ret_err;
                    }
                    if (context.returning != nullptr) {
                        VALUE_OR_RETURN(*context.returning,
                                        impl::returning_schema(context,
                                                               node,
                                                               insert_node->returning(),
                                                               &table_schema,
                                                               nullptr,
                                                               parameters));
                    }
                }
            }
                return result;
            case node_type::delete_t:
            case node_type::update_t: {
                if (auto guard = check_dml_target_not_catalog(resource, node); guard.contains_error()) {
                    return guard;
                }
                node_match_t* node_match = nullptr;
                node_t* node_data = nullptr;
                for (const auto& child : node->children()) {
                    if (child->type() == node_type::match_t) {
                        node_match = reinterpret_cast<node_match_t*>(child.get());
                    } else if (child->type() != node_type::limit_t) {
                        node_data = child.get();
                    }
                }

                named_schema table_schema(resource);
                named_schema incoming_schema(resource);
                const named_schema* source_schema = &incoming_schema;
                const auto* tbl_upd = node->table_metadata();
                const std::string target_relname = tbl_upd ? tbl_upd->name.t : std::string{};
                if (tbl_upd && tbl_upd->relkind != 'g') {
                    for (const auto& column : tbl_upd->columns) {
                        table_schema.emplace_back(
                            type_from_t{node->result_alias().empty() ? target_relname : node->result_alias(),
                                        column.type});
                    }
                } else if (tbl_upd && tbl_upd->relkind == 'g') {
                    //
                    // TODO(task #106): consider Mongo-style auto-registration of
                    // unknown SET targets on UPDATE (option (a) in the policy decision). That
                    // requires extending the UPDATE coroutine to allocate a new attnum and
                    // append a pg_computed_column row before the row-level update is applied.
                    if (node->type() == node_type::update_t) {
                        std::set<std::string> live_columns;
                        for (const auto& column : tbl_upd->columns) {
                            live_columns.insert(column.attname);
                        }
                        auto* node_update = reinterpret_cast<node_update_t*>(node);
                        for (const auto& expr : node_update->updates()) {
                            if (!expr || expr->key().is_null()) {
                                continue;
                            }
                            const auto& storage = expr->key().storage();
                            const std::string column_name(storage.front().data(), storage.front().size());
                            if (live_columns.find(column_name) == live_columns.end()) {
                                return core::error_t{
                                    core::error_code_t::undefined_column,
                                    std::pmr::string{
                                        ("UPDATE on dynamic-schema (relkind='g') table '" + target_relname +
                                         "' references column '" + column_name +
                                         "' that is not registered. Insert with this field first to register it. "
                                         "(Auto-registration on UPDATE may be added in a future Phase, see task #106.)")
                                            .c_str(),
                                        resource}};
                            }
                        }
                    }
                    for (const auto& column : tbl_upd->columns) {
                        table_schema.emplace_back(
                            type_from_t{node->result_alias().empty() ? target_relname : node->result_alias(),
                                        column.type});
                    }
                } else {
                    return core::error_t(
                        core::error_code_t::table_not_exists,
                        std::pmr::string{"could not find table in update/delete validation", resource});
                }
                stamp_source_element(table_schema, node->source_element());
                if (node_data) {
                    auto source_res = validate_schema(context, node_data, parameters, cte_schemas);
                    if (source_res.has_error()) {
                        return source_res;
                    }
                    incoming_schema = std::move(source_res.value());
                } else if (node->type() == node_type::update_t &&
                           !reinterpret_cast<node_update_t*>(node)->excluded_alias().empty()) {
                    // ON CONFLICT DO UPDATE: the proposed rows carry the target's own columns.
                    const auto* conflict_update = reinterpret_cast<node_update_t*>(node);
                    for (const auto& column : tbl_upd->columns) {
                        incoming_schema.emplace_back(type_from_t{conflict_update->excluded_alias(), column.type});
                    }
                    stamp_source_element(incoming_schema, conflict_update->excluded_element());
                } else {
                    incoming_schema = table_schema;
                    source_schema = nullptr;
                }
                if (node_match) {
                    auto node_match_res =
                        impl::validate_schema(context, node_match, parameters, &table_schema, source_schema);
                    if (node_match_res.has_error()) {
                        return node_match_res;
                    }
                } else {
                    return core::error_t(
                        core::error_code_t::internal_error,
                        std::pmr::string{"update_node: invalid node, node_match is not present", resource});
                }
                if (node->type() == node_type::update_t) {
                    auto* node_update = reinterpret_cast<node_update_t*>(node);
                    for (auto& expr : node_update->updates()) {
                        auto target_res =
                            validation::find_types(resource, expr->key(), table_schema, context.column_uses);
                        if (target_res.has_error()) {
                            return target_res.convert_error<named_schema>();
                        }
                        expr->key().set_path(target_res.value().front().path);
                        const auto& target_type = target_res.value().front().type;

                        // The value is resolved toward the column it is assigned to, so an untyped literal takes
                        // the column's type (PostgreSQL transformAssignedExpr).
                        validation::expression_context_t assignment_context{
                            resource,
                            table_schema,
                            parameters,
                            context.cast_registry,
                            context.function_registry,
                            context.execution_context,
                            components::compute::create_mask(components::compute::function_type_t::vector),
                            context.column_uses,
                            context.parameter_types,
                            source_schema,
                            nullptr,
                            target_type,
                            components::casts::cast_type::assignment};
                        assignment_context.reg_names = context.reg_names;
                        // The target column rides on the root expression; a cast wrapped around the value takes it.
                        const auto target_key = expr->key();
                        if (auto error = validation::resolve_expression(expr, assignment_context);
                            error.contains_error()) {
                            return error;
                        }
                        expr->key() = target_key;
                        RETURN_IF_ERROR(impl::assign_parameter(context, expr, target_type));

                        const auto& value_type = expr->result_type();
                        if (value_type.type() != logical_type::INVALID && value_type != target_type) {
                            auto cast = cast_registry->resolve(value_type,
                                                               target_type,
                                                               components::casts::cast_type::assignment);
                            if (!cast.has_value()) {
                                return core::error_t(
                                    core::error_code_t::datatype_mismatch,
                                    std::pmr::string{("update_node: column '" + expr->key().as_string() +
                                                      "' is of type " +
                                                      components::catalog::describe_type(target_type) +
                                                      " but the assigned value is of type " +
                                                      components::catalog::describe_type(value_type) +
                                                      "; no cast between them may be applied on assignment")
                                                         .c_str(),
                                                     resource});
                            }
                            auto conversion =
                                components::expressions::make_cast_expression(resource,
                                                                              param_storage{expr},
                                                                              target_type,
                                                                              *cast,
                                                                              components::casts::cast_kind::cast,
                                                                              /*inserted=*/true);
                            conversion->key() = expr->key();
                            expr = components::expressions::expression_ptr{conversion.get()};
                        }
                    }
                }
                // TODO: check updates for update_t
                auto* returning = node->type() == node_type::update_t
                                      ? &reinterpret_cast<node_update_t*>(node)->returning()
                                      : &reinterpret_cast<node_delete_t*>(node)->returning();
                if (!returning->empty() && !table_schema.empty()) {
                    const bool has_join = node_data != nullptr && !incoming_schema.empty();
                    auto ret_err = impl::resolve_returning_columns(context,
                                                                   returning,
                                                                   &table_schema,
                                                                   has_join ? &incoming_schema : nullptr,
                                                                   parameters);
                    if (ret_err.contains_error()) {
                        return ret_err;
                    }
                    if (context.returning != nullptr) {
                        VALUE_OR_RETURN(*context.returning,
                                        impl::returning_schema(context,
                                                               node,
                                                               *returning,
                                                               &table_schema,
                                                               has_join ? &incoming_schema : nullptr,
                                                               parameters));
                    }
                }
                return result;
            }
            case node_type::create_index_t: {
                auto* idx_node = static_cast<node_create_index_t*>(node);
                if (idx_node->table_metadata() != nullptr &&
                    components::catalog::in_system_schema(idx_node->table_metadata()->namespace_oid)) {
                    return core::error_t(
                        core::error_code_t::sql_parse_error,
                        std::pmr::string{"cannot create an index on a system catalog table", resource});
                }
                const auto* tbl_idx = idx_node->table_metadata();
                if (!tbl_idx) {
                    return core::error_t(core::error_code_t::table_not_exists,
                                         std::pmr::string{"CREATE INDEX target collection does not exist", resource});
                }

                named_schema table_schema{resource};
                if (tbl_idx && tbl_idx->relkind == 'g' && tbl_idx->columns.empty()) {
                    return core::error_t{core::error_code_t::undefined_column,
                                         "CREATE INDEX requires at least one column registered on the table; "
                                         "INSERT data first to register a schema on this dynamic-schema "
                                         "(relkind='g') table."};
                } else if (tbl_idx) {
                    for (const auto& column : tbl_idx->columns) {
                        table_schema.emplace_back(type_from_t{tbl_idx->name.t, column.type});
                    }
                }
                auto& keys = idx_node->keys();
                // The encoders below have no error channel (abort in Debug, wrong rows under NDEBUG).
                const bool ordered_index = idx_node->type() != components::logical_plan::index_type::hashed;
                for (auto& key : keys) {
                    auto key_res = validation::validate_key(resource, key, &table_schema, nullptr, context.column_uses);
                    if (key_res.has_error()) {
                        return key_res.convert_error<named_schema>();
                    }
                    const auto& key_type = key_res.value().front().type;
                    if (!components::index::codec::is_representable_index_key_type(key_type.type(), ordered_index)) {
                        std::string message = "CREATE INDEX: key '" + key.as_string() + "' has type " +
                                              components::catalog::describe_type(key_type) +
                                              ", which the index key encoders cannot represent";
                        if (ordered_index && key_type.type() == components::types::logical_type::DECIMAL) {
                            message += " in an ordered index (USING hash carries DECIMAL)";
                        }
                        return core::error_t{core::error_code_t::undefined_object,
                                             std::pmr::string{message.c_str(), resource}};
                    }
                }
                return named_schema{resource};
            }
            case node_type::create_constraint_t: {
                auto* constraint_node = static_cast<node_create_constraint_t*>(node);
                if (constraint_node->kind() != constraint_kind::check) {
                    break;
                }
                const auto* constrained = constraint_node->table_metadata();
                if (!constrained) {
                    return core::error_t(
                        core::error_code_t::table_not_exists,
                        std::pmr::string{"CHECK constraint target collection does not exist", resource});
                }
                auto expression = constraint_node->check_expression();
                if (!expression) {
                    return core::error_t(core::error_code_t::sql_parse_error,
                                         std::pmr::string{"CHECK constraint carries no expression", resource});
                }

                named_schema constraint_schema{resource};
                for (const auto& column : constrained->columns) {
                    constraint_schema.emplace_back(type_from_t{constrained->name.t, column.type});
                }

                validation::expression_context_t constraint_context{resource,
                                                                    constraint_schema,
                                                                    parameters,
                                                                    context.cast_registry,
                                                                    context.function_registry,
                                                                    context.execution_context,
                                                                    check_expr_allowed_functions(),
                                                                    context.column_uses,
                                                                    context.parameter_types};
                constraint_context.reg_names = context.reg_names;
                constraint_context.required_type = components::types::complex_logical_type{logical_type::BOOLEAN};
                bool saw_reduction = false;
                if (auto error = validation::resolve_expression(expression, constraint_context, &saw_reduction);
                    error.contains_error()) {
                    return error;
                }
                if (saw_reduction) {
                    return core::error_t(
                        core::error_code_t::grouping_error,
                        std::pmr::string{"CHECK constraint \"" + constraint_node->name().t +
                                             "\" uses an aggregate; a CHECK is evaluated for one row at a time",
                                         resource});
                }
                constraint_node->set_check_expression(std::move(expression));
                return named_schema{resource};
            }
            case node_type::drop_t:
                break;
            case node_type::refresh_matview_t:
                break;
            case node_type::union_t: {
                if (node->children().size() < 2 || !node->children()[0] || !node->children()[1]) {
                    return core::error_t(core::error_code_t::sql_parse_error,
                                         std::pmr::string{"UNION requires both operands to be present", resource});
                }
                auto left_res = validate_schema(context, node->children()[0].get(), parameters, cte_schemas);
                if (left_res.has_error()) {
                    return left_res;
                }
                auto right_res = validate_schema(context, node->children()[1].get(), parameters, cte_schemas);
                if (right_res.has_error()) {
                    return right_res;
                }
                auto& left_schema = left_res.value();
                const auto& right_schema = right_res.value();
                if (left_schema.size() != right_schema.size()) {
                    return core::error_t(
                        core::error_code_t::sql_parse_error,
                        std::pmr::string{"UNION operands must have the same number of columns", resource});
                }
                for (size_t i = 0; i < left_schema.size(); ++i) {
                    if (left_schema[i].type == right_schema[i].type) {
                        continue;
                    }
                    if (right_schema[i].from_null_literal) {
                        continue;
                    }
                    if (left_schema[i].from_null_literal) {
                        auto adopted = right_schema[i].type;
                        adopted.set_alias(left_schema[i].type.has_alias() ? left_schema[i].type.alias()
                                                                          : std::string{});
                        left_schema[i].type = std::move(adopted);
                        continue;
                    }
                    return core::error_t(
                        core::error_code_t::sql_parse_error,
                        std::pmr::string{"UNION column type mismatch at position " + std::to_string(i), resource});
                }
                return left_res;
            }
            case node_type::sequence_t: {
                auto is_catalog_resolve = [](node_type t) { return t == node_type::catalog_resolve_t; };
                for (auto it = node->children().rbegin(); it != node->children().rend(); ++it) {
                    if (!*it)
                        continue;
                    if (!is_catalog_resolve((*it)->type())) {
                        return validate_schema(context, it->get(), parameters, cte_schemas);
                    }
                }
                break;
            }
            case node_type::recursive_cte_t: {
                if (node->children().size() < 2 || !node->children()[0] || !node->children()[1]) {
                    return core::error_t(
                        core::error_code_t::sql_parse_error,
                        std::pmr::string{"recursive CTE requires both anchor and recursive members", resource});
                }
                const auto* cte_node = static_cast<const components::logical_plan::node_recursive_cte_t*>(node);
                auto anchor_res = validate_schema(context, node->children()[0].get(), parameters, cte_schemas);
                if (anchor_res.has_error()) {
                    return anchor_res;
                }

                if (!cte_schemas) {
                    return core::error_t(core::error_code_t::sql_parse_error,
                                         std::pmr::string{"recursive CTE reached without a CTE schema map", resource});
                }
                cte_schema_t cte_cols;
                for (const auto& entry : anchor_res.value()) {
                    cte_cols.push_back(
                        {std::pmr::string{entry.type.has_alias() ? entry.type.alias() : "", resource}, entry.type});
                }
                (*cte_schemas)[cte_node->cte_name()] = std::move(cte_cols);
                auto recursive_res = validate_schema(context, node->children()[1].get(), parameters, cte_schemas);
                if (recursive_res.has_error()) {
                    return recursive_res;
                }

                const auto& anchor_cols = anchor_res.value();
                const auto& step_cols = recursive_res.value();
                const std::string cte_label{cte_node->cte_name()};
                if (anchor_cols.size() != step_cols.size()) {
                    return core::error_t(
                        core::error_code_t::sql_parse_error,
                        std::pmr::string{"each UNION query must have the same number of columns", resource});
                }
                // The recursive term's rows join the anchor's as they are: every column must already be of the
                // anchor's type, and a mismatch is the query's to cast.
                for (size_t i = 0; i < anchor_cols.size(); ++i) {
                    const auto& anchor_type = anchor_cols[i].type;
                    const auto& step_type = step_cols[i].type;
                    if (anchor_type == step_type) {
                        continue;
                    }
                    const std::string anchor_name = anchor_type.type() == components::types::logical_type::NA
                                                        ? std::string{"text"}
                                                        : components::catalog::format_type_be(anchor_type);
                    return core::error_t(
                        core::error_code_t::sql_parse_error,
                        std::pmr::string{"recursive query \"" + cte_label + "\" column " + std::to_string(i + 1) +
                                             " has type " + anchor_name + " in non-recursive term but type " +
                                             components::catalog::format_type_be(step_type, false) +
                                             " overall. Cast the output of the non-recursive term to the "
                                             "correct type.",
                                         resource});
                }

                if (!node->result_alias().empty()) {
                    for (auto& entry : anchor_res.value()) {
                        entry.result_alias = node->result_alias();
                    }
                }
                return anchor_res;
            }
            case node_type::cte_scan_t: {
                if (!cte_schemas) {
                    return core::error_t(core::error_code_t::sql_parse_error,
                                         std::pmr::string{"cte_scan_t reached without a CTE schema map", resource});
                }
                const auto* scan_node = static_cast<const components::logical_plan::node_cte_scan_t*>(node);
                auto it = cte_schemas->find(scan_node->cte_name());
                if (it == cte_schemas->end()) {
                    return core::error_t(
                        core::error_code_t::sql_parse_error,
                        std::pmr::string{"cte_scan_t: no schema for CTE '" + scan_node->cte_name() + "'", resource});
                }
                std::string_view alias = node->result_alias().empty() ? std::string_view(scan_node->cte_name())
                                                                      : std::string_view(node->result_alias());
                named_schema cte_result{resource};
                for (const auto& col : it->second) {
                    type_from_t entry;
                    entry.result_alias = alias;
                    entry.type = col.type;
                    cte_result.push_back(std::move(entry));
                }
                return cte_result;
            }
            case node_type::window_t: {
                auto* window = static_cast<node_window_t*>(node);
                if (window->children().size() != 1 || !window->children().front()) {
                    return core::error_t(core::error_code_t::internal_error,
                                         std::pmr::string{"a window needs exactly one input", resource});
                }
                auto child =
                    validate_schema(context, window->children().front().get(), parameters, cte_schemas, literals);
                if (child.has_error()) {
                    return child;
                }
                auto input_schema = std::move(child.value());
                validation::expression_context_t expression_context{
                    context.resource,
                    input_schema,
                    parameters,
                    context.cast_registry,
                    context.function_registry,
                    context.execution_context,
                    components::compute::create_mask(components::compute::function_type_t::vector),
                    context.column_uses,
                    context.parameter_types};
                expression_context.literals = literals;
                expression_context.reg_names = context.reg_names;
                for (auto& expression : window->partition_by()) {
                    if (auto error = validation::resolve_expression(expression, expression_context);
                        error.contains_error()) {
                        return error;
                    }
                    if (expression->group() != expression_group::scalar) {
                        return core::error_t(core::error_code_t::unimplemented_yet,
                                             std::pmr::string{"a window PARTITION BY key must be a column", resource});
                    }
                    auto* scalar = static_cast<scalar_expression_t*>(expression.get());
                    if (scalar->params().size() != 1 || !is_key(scalar->params().front())) {
                        return core::error_t(
                            core::error_code_t::unimplemented_yet,
                            std::pmr::string{"computed PARTITION BY keys are not supported yet: use a column",
                                             resource});
                    }
                    auto& key = as_key(scalar->params().front());
                    if (auto paths = validation::find_types(context.resource, key, input_schema, context.column_uses);
                        paths.has_error()) {
                        return paths.convert_error<named_schema>();
                    }
                }
                for (auto& expression : window->order_by()) {
                    if (!expression || expression->group() != expression_group::sort) {
                        return core::error_t(
                            core::error_code_t::internal_error,
                            std::pmr::string{"a window ORDER BY key is not a sort expression", resource});
                    }
                    auto* sort = static_cast<sort_expression_t*>(expression.get());
                    auto& operand = sort->operand();
                    if (!is_key(operand)) {
                        return core::error_t(
                            core::error_code_t::unimplemented_yet,
                            std::pmr::string{"a window ORDER BY key must be a plain column", resource});
                    }
                    auto& key = as_key(operand);
                    if (auto paths = validation::find_types(context.resource, key, input_schema, context.column_uses);
                        paths.has_error()) {
                        return paths.convert_error<named_schema>();
                    }
                }
                result.assign(input_schema.begin(), input_schema.end());
                components::types::complex_logical_type number_type{components::types::logical_type::BIGINT};
                number_type.set_alias(window->result_alias());
                result.emplace_back(type_from_t{window->result_alias(), std::move(number_type)});
                break;
            }
            default:
                return core::error_t(core::error_code_t::unimplemented_yet,
                                     std::pmr::string{"encountered an unknown state during plan validation", resource});
        }

        return result;
    }

    // Resolves output column types and stamps them onto the node. Error/empty results leave
    // it unstamped by design; every consumer must check has_output_types() before reading it.
    core::result_wrapper_t<named_schema> validate_schema(const validation::validation_context_t& context,
                                                         node_t* node,
                                                         const components::logical_plan::storage_parameters& parameters,
                                                         cte_schemas_t* cte_schemas,
                                                         validation::untyped_literals literals) {
        OTB_ZONE_N("validate::schema");
        cte_schemas_t local_cte_schemas;
        if (cte_schemas == nullptr) {
            cte_schemas = &local_cte_schemas;
        }
        auto res = validate_schema_impl(context, node, parameters, cte_schemas, literals);
        if (!res.has_error() && !node->column_aliases().empty()) {
            const auto& names = node->column_aliases();
            if (names.size() > res.value().size()) {
                return core::error_t(core::error_code_t::sql_parse_error,
                                     std::pmr::string{"table \"" + node->result_alias() + "\" has " +
                                                          std::to_string(res.value().size()) +
                                                          " columns available but " + std::to_string(names.size()) +
                                                          " columns specified",
                                                      context.resource});
            }
            for (size_t index = 0; index < names.size(); ++index) {
                res.value()[index].type.set_alias(names[index]);
            }
            // Propagate column renames into the physical projection (synthesizing one for a bare star).
            if (node->type() == node_type::aggregate_t) {
                node_select_t* select = nullptr;
                for (const auto& child : node->children()) {
                    if (child && child->type() == node_type::select_t) {
                        select = static_cast<node_select_t*>(child.get());
                        break;
                    }
                }
                if (select == nullptr) {
                    auto synthesized = make_node_select(node->resource());
                    for (size_t index = 0; index < res.value().size(); ++index) {
                        const auto& name = index < names.size() ? names[index]
                                                                : (res.value()[index].type.has_alias()
                                                                       ? std::string{res.value()[index].type.alias()}
                                                                       : std::string{});
                        components::expressions::key_t key{node->resource(), name};
                        key.set_path(column_path{{index}, node->resource()});
                        synthesized->append_expression(
                            make_scalar_expression(node->resource(),
                                                   components::expressions::scalar_type::get_field,
                                                   std::move(key)));
                    }
                    node->append_child(std::move(synthesized));
                } else {
                    const size_t visible = select->expressions().size() - select->hidden_count;
                    for (size_t index = 0; index < names.size() && index < visible; ++index) {
                        // Only the name changes: the key's path and source element are the resolution the
                        // graph below is built on, so the rename rewrites the last storage link in place.
                        auto& key = select->expressions()[index]->key();
                        if (key.storage().empty()) {
                            key.storage().push_back(std::pmr::string{names[index], node->resource()});
                        } else {
                            key.storage().back() = std::pmr::string{names[index], node->resource()};
                        }
                    }
                }
            }
        }
        // A source element answers for its output; a join's columns keep the ids of the elements it joins.
        if (!res.has_error() && node->type() != node_type::join_t) {
            stamp_source_element(res.value(), node->source_element());
        }
        if (!res.has_error() && !res.value().empty()) {
            std::pmr::vector<complex_logical_type> types{node->resource()};
            types.reserve(res.value().size());
            for (const auto& c : res.value()) {
                types.push_back(c.type);
            }
            node->set_output_types(std::move(types));
        }
        return res;
    }
} // namespace services::dispatcher
