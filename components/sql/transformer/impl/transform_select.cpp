#include <algorithm>
#include <limits>
#include <unordered_set>

#include <components/expressions/aggregate_expression.hpp>
#include <components/expressions/expression.hpp>
#include <components/expressions/function_expression.hpp>
#include <components/expressions/jsonb_path.hpp>
#include <components/expressions/scalar_expression.hpp>
#include <components/expressions/sort_expression.hpp>
#include <components/logical_plan/node_aggregate.hpp>
#include <components/logical_plan/node_cte_scan.hpp>
#include <components/logical_plan/node_function.hpp>
#include <components/logical_plan/node_group.hpp>
#include <components/logical_plan/node_having.hpp>
#include <components/logical_plan/node_join.hpp>
#include <components/logical_plan/node_limit.hpp>
#include <components/logical_plan/node_match.hpp>
#include <components/logical_plan/node_recursive_cte.hpp>
#include <components/logical_plan/node_select.hpp>
#include <components/logical_plan/node_sort.hpp>
#include <components/logical_plan/node_union.hpp>
#include <components/logical_plan/node_window.hpp>
#include <components/sql/parser/pg_functions.h>
#include <components/sql/transformer/transformer.hpp>
#include <components/sql/transformer/utils.hpp>
#include <components/vector/vector_builders.hpp>
#include <components/vector/vector_operations.hpp>
#include <core/pmr.hpp>

#include <cstring>
#include <functional>

using namespace components::expressions;

namespace components::sql::transform {
    namespace {
        // False on non-integer text or a value outside int64 range; caller reports its own refusal.
        bool exact_int64_literal(Value* value, int64_t& out) {
            types::int128_t wide{0};
            if (parse_exact_integer(strVal(value), wide) != integer_text_t::exact) {
                return false;
            }
            if (wide < types::int128_t{std::numeric_limits<int64_t>::min()} ||
                wide > types::int128_t{std::numeric_limits<int64_t>::max()}) {
                return false;
            }
            out = static_cast<int64_t>(wide);
            return true;
        }

        expressions::sort_null_order map_sortby_nulls(SortByNulls nulls) {
            switch (nulls) {
                case SORTBY_NULLS_FIRST:
                    return expressions::sort_null_order::nulls_first;
                case SORTBY_NULLS_LAST:
                    return expressions::sort_null_order::nulls_last;
                default:
                    return expressions::sort_null_order::nulls_default;
            }
        }

        expressions::expression_ptr
        using_predicate(std::pmr::memory_resource* resource, PGList* using_clause, const name_collection_t& names) {
            auto equate = [resource, &names](const char* column) {
                expressions::key_t left{resource, column};
                left.set_source_element(names.left_element);
                expressions::key_t right{resource, column};
                right.set_source_element(names.right_element);
                return make_compare_expression(resource, compare_type::eq, std::move(left), std::move(right));
            };
            if (using_clause->lst.size() == 1) {
                return equate(strVal(using_clause->lst.front().data));
            }
            auto conjunction = make_compare_union_expression(resource, compare_type::union_and);
            for (const auto& column : using_clause->lst) {
                conjunction->append_child(equate(strVal(column.data)));
            }
            return conjunction;
        }

        bool has_using_join(Node* item) {
            if (!item || nodeTag(item) != T_JoinExpr) {
                return false;
            }
            auto* join = pg_ptr_cast<JoinExpr>(item);
            if (join->usingClause && !join->usingClause->lst.empty()) {
                return true;
            }
            return has_using_join(join->larg) || has_using_join(join->rarg);
        }

        core::result_wrapper_t<std::string> range_function_name(std::pmr::memory_resource* resource,
                                                                RangeFunction& node) {
            if (!node.functions || node.functions->lst.empty()) {
                return std::string{};
            }
            auto* list = pg_ptr_cast<List>(node.functions->lst.front().data);
            if (!list || list->lst.empty()) {
                return std::string{};
            }
            auto* call = pg_ptr_cast<FuncCall>(list->lst.front().data);
            if (!call) {
                return std::string{};
            }
            VALUE_OR_RETURN(auto called, called_function(resource, call->funcname));
            return std::move(called.function.t);
        }
    } // namespace

    core::error_t
    transformer::record_aggregate_order(const FuncCall& call,
                                        const std::function<core::result_wrapper_t<param_storage>(Node*)>& transform) {
        if (call.agg_order == nullptr || call.agg_order->lst.empty()) {
            return core::error_t::no_error();
        }
        if (call.agg_distinct) {
            return core::error_t(
                core::error_code_t::unimplemented_yet,
                std::pmr::string{"DISTINCT with ORDER BY inside an aggregate is not supported yet", resource_});
        }
        std::vector<expression_ptr> sort_keys;
        sort_keys.reserve(call.agg_order->lst.size());
        for (const auto& item : call.agg_order->lst) {
            auto* sortby = pg_ptr_cast<SortBy>(item.data);
            if (sortby->sortby_dir == SORTBY_USING) {
                return core::error_t(
                    core::error_code_t::unimplemented_yet,
                    std::pmr::string{"ORDER BY ... USING inside an aggregate is not supported yet", resource_});
            }
            VALUE_OR_RETURN(auto key, transform(pg_ptr_cast<Node>(sortby->node)));
            if (!std::holds_alternative<expressions::key_t>(key)) {
                key = param_storage{as_expression(std::move(key))};
            }
            sort_keys.emplace_back(
                make_sort_expression(resource_,
                                     key,
                                     sortby->sortby_dir == SORTBY_DESC ? sort_order::desc : sort_order::asc,
                                     map_sortby_nulls(sortby->sortby_nulls)));
        }
        if (aggregate_input_order_.empty()) {
            aggregate_input_order_ = std::move(sort_keys);
            return core::error_t::no_error();
        }
        const bool same_order =
            std::equal(aggregate_input_order_.begin(),
                       aggregate_input_order_.end(),
                       sort_keys.begin(),
                       sort_keys.end(),
                       [](const expression_ptr& left, const expression_ptr& right) { return *left == *right; });
        if (!same_order) {
            return core::error_t(
                core::error_code_t::unimplemented_yet,
                std::pmr::string{"aggregates with different ORDER BY in one SELECT are not supported yet", resource_});
        }
        return core::error_t::no_error();
    }

    transformer::aggregate_order_scope_t::aggregate_order_scope_t(transformer* owner)
        : owner_(owner)
        , saved_(std::move(owner->aggregate_input_order_)) {
        owner_->aggregate_input_order_.clear();
    }

    transformer::aggregate_order_scope_t::~aggregate_order_scope_t() {
        owner_->aggregate_input_order_ = std::move(saved_);
    }

    void transformer::sort_aggregate_input(logical_plan::node_aggregate_t& agg) {
        if (aggregate_input_order_.empty()) {
            return;
        }
        auto& children = agg.children();
        const auto source_end = std::find_if(children.begin(), children.end(), [](const logical_plan::node_ptr& child) {
            return child->type() == logical_plan::node_type::group_t;
        });
        auto input = logical_plan::make_node_aggregate(resource_, agg.target());
        input->set_result_alias(agg.result_alias());
        for (auto child = children.begin(); child != source_end; ++child) {
            input->append_child(std::move(*child));
        }
        children.erase(children.begin(), source_end);
        input->append_child(logical_plan::make_node_sort(resource_, aggregate_input_order_));
        agg.clear_source_identity();
        children.insert(children.begin(), std::move(input));
    }

    core::result_wrapper_t<logical_plan::node_aggregate_ptr>
    transformer::build_recursive_cte_ref(const std::string& cte_name,
                                         const std::string& effective_alias,
                                         logical_plan::execution_plan_t* plan) {
        auto agg = logical_plan::make_node_aggregate(resource_, qualified_name_t{});
        if (transforming_recursive_member_) {
            auto scan = logical_plan::make_node_cte_scan(resource_, std::pmr::string{cte_name, resource_});
            scan->set_result_alias(effective_alias);
            agg->append_child(std::move(scan));
        } else {
            auto cte_it = recursive_cte_queries_.find(cte_name);
            if (cte_it == recursive_cte_queries_.end()) {
                return core::error_t(core::error_code_t::sql_parse_error,
                                     std::pmr::string{"recursive CTE not found: " + cte_name, resource_});
            }
            SelectStmt* union_stmt = cte_it->second;
            VALUE_OR_RETURN(auto anchor_plan, transform_select(*union_stmt->larg, plan));
            transforming_recursive_member_ = true;
            auto recursive_plan = transform_select(*union_stmt->rarg, plan);
            transforming_recursive_member_ = false;
            if (recursive_plan.has_error()) {
                return recursive_plan.error();
            }
            auto recursive_cte = logical_plan::make_node_recursive_cte(resource_,
                                                                       std::pmr::string{cte_name, resource_},
                                                                       union_stmt->all,
                                                                       std::move(anchor_plan),
                                                                       std::move(recursive_plan.value()));
            recursive_cte->set_result_alias(effective_alias);
            agg->append_child(std::move(recursive_cte));
        }
        return agg;
    }

    core::result_wrapper_t<logical_plan::node_ptr>
    transformer::transform_from_element(Node* item,
                                        qualified_name_t& slot_name,
                                        std::string& slot_alias,
                                        name_collection_t& names,
                                        logical_plan::node_join_ptr& node_join,
                                        logical_plan::execution_plan_t* plan) {
        slot_name = qualified_name_t{};
        slot_alias.clear();
        switch (nodeTag(item)) {
            case T_RangeVar: {
                auto* table = pg_ptr_cast<RangeVar>(item);
                auto written = rangevar_to_qualified_name(table);
                slot_alias = construct_alias(table->alias);
                const std::string& visible = slot_alias.empty() ? written.collection.t : slot_alias;
                const bool unqualified =
                    written.database.t.empty() && written.schema.t.empty() && written.connection.t.empty();
                if (unqualified) {
                    if (const auto* cte = visible_cte(written.collection.t); cte != nullptr) {
                        slot_name.collection = written.collection.t;
                        names.cte_names.push_back(written.collection.t);
                        auto agg = logical_plan::make_node_aggregate(resource_, qualified_name_t{});
                        hidden_ctes_.push_back(hidden_ctes_t{cte->clause, cte->position});
                        auto transformed = transform_select(*cte->body, plan);
                        hidden_ctes_.pop_back();
                        VALUE_OR_RETURN(auto body, std::move(transformed));
                        agg->append_child(std::move(body));
                        agg->children().back()->set_result_alias(visible);
                        return agg;
                    }
                    if (recursive_cte_queries_.count(written.collection.t)) {
                        slot_name.collection = written.collection.t;
                        names.cte_names.push_back(written.collection.t);
                        VALUE_OR_RETURN(auto agg, build_recursive_cte_ref(written.collection.t, visible, plan));
                        return agg;
                    }
                }
                slot_name = std::move(written);
                auto agg = logical_plan::make_node_aggregate(resource_, slot_name);
                if (!slot_alias.empty()) {
                    agg->set_result_alias(slot_alias);
                }
                return agg;
            }
            case T_RangeSubselect: {
                auto* sub = pg_ptr_cast<RangeSubselect>(item);
                slot_alias = construct_alias(sub->alias);
                auto agg = logical_plan::make_node_aggregate(resource_, qualified_name_t{});
                if (sub->lateral && node_join) {
                    node_join->set_lateral(true);
                    auto* prev_outer = lateral_outer_names_;
                    auto* prev_join = lateral_join_;
                    auto* prev_plan = lateral_plan_;
                    auto prev_map = std::move(lateral_correlation_map_);
                    lateral_correlation_map_.clear();
                    lateral_outer_names_ = &names;
                    lateral_join_ = node_join.get();
                    lateral_plan_ = plan;
                    auto body = transform_select(*pg_ptr_cast<SelectStmt>(sub->subquery), plan);
                    lateral_outer_names_ = prev_outer;
                    lateral_join_ = prev_join;
                    lateral_plan_ = prev_plan;
                    lateral_correlation_map_ = std::move(prev_map);
                    if (body.has_error()) {
                        return body.error();
                    }
                    agg->append_child(std::move(body.value()));
                } else {
                    VALUE_OR_RETURN(auto body, transform_select(*pg_ptr_cast<SelectStmt>(sub->subquery), plan));
                    agg->append_child(std::move(body));
                }

                if (sub->alias) {
                    auto* body = agg->children().back().get();
                    body->set_result_alias(sub->alias->aliasname);
                    if (sub->alias->colnames && body->type() == logical_plan::node_type::data_t) {
                        auto* data_node = reinterpret_cast<logical_plan::node_data_t*>(body);
                        if (sub->alias->colnames->lst.size() != data_node->data_chunk().column_count()) {
                            return core::error_t(
                                core::error_code_t::sql_parse_error,
                                std::pmr::string{"column names count has to equal actual column count", resource_});
                        }
                        for (auto& chunk : data_node->chunks()) {
                            size_t column_index = 0;
                            for (auto colname : sub->alias->colnames->lst) {
                                chunk.data[column_index].set_type_alias(strVal(colname.data));
                                column_index++;
                            }
                        }
                    } else if (sub->alias->colnames) {
                        std::vector<std::string> names;
                        names.reserve(sub->alias->colnames->lst.size());
                        for (auto colname : sub->alias->colnames->lst) {
                            names.emplace_back(strVal(colname.data));
                        }
                        body->set_result_alias(sub->alias->aliasname, std::move(names));
                    }
                }
                return agg;
            }
            case T_RangeFunction: {
                auto* func = pg_ptr_cast<RangeFunction>(item);
                slot_alias = construct_alias(func->alias);
                if (slot_alias.empty()) {
                    VALUE_OR_RETURN(slot_name.collection.t, range_function_name(resource_, *func));
                }
                VALUE_OR_RETURN(auto element,
                                node_join ? transform_from_function(*func, names, node_join, plan)
                                          : transform_function(*func, names, plan->parameters.get()));
                if (element && !slot_alias.empty()) {
                    element->set_result_alias(slot_alias);
                }
                if (element && func->alias && func->alias->colnames) {
                    const auto& column_names = func->alias->colnames->lst;
                    if (column_names.size() != 1) {
                        return core::error_t(
                            core::error_code_t::sql_parse_error,
                            std::pmr::string{"column names count has to equal actual column count", resource_});
                    }
                    static_cast<logical_plan::node_function_t*>(element.get())
                        ->set_column_name(strVal(column_names.front().data));
                }
                return element;
            }
            default:
                return core::error_t(
                    core::error_code_t::sql_parse_error,
                    std::pmr::string{"unsupported FROM element " + node_tag_to_string(nodeTag(item)), resource_});
        }
    }

    core::error_t transformer::join_dfs(std::pmr::memory_resource* resource,
                                        JoinExpr* join,
                                        logical_plan::node_join_ptr& node_join,
                                        name_collection_t& names,
                                        logical_plan::execution_plan_t* plan) {
        if (join->isNatural) {
            // TODO: the transformer has no schemas yet, so the column lists cannot be worked out here.
            return core::error_t(core::error_code_t::unimplemented_yet,
                                 std::pmr::string{"NATURAL JOIN is not supported: it needs the column lists of "
                                                  "both sides. Name the columns with USING, or write the ON clause",
                                                  resource_});
        }
        const auto j_type = jointype_to_ql(join);
        if (j_type == logical_plan::join_type::invalid) {
            return core::error_t(core::error_code_t::sql_parse_error, std::pmr::string{"invalid join type", resource_});
        }

        if (nodeTag(join->larg) == T_JoinExpr) {
            name_collection_t inner;
            RETURN_IF_ERROR(join_dfs(resource, pg_ptr_cast<JoinExpr>(join->larg), node_join, inner, plan));
            auto carry = [&](const qualified_name_t& nm,
                             const std::string& alias,
                             expressions::source_element_id_t source_element) {
                if (!nm.collection.t.empty() || !alias.empty()) {
                    names.extra_left.push_back({nm, alias, source_element});
                }
            };
            carry(inner.left_name, inner.left_alias, inner.left_element);
            carry(inner.right_name, inner.right_alias, inner.right_element);
            for (const auto& element : inner.extra_left) {
                carry(element.name, element.alias, element.source_element);
            }
            names.cte_names.insert(names.cte_names.end(), inner.cte_names.begin(), inner.cte_names.end());

            auto prev = node_join;
            names.left_element = number_source_element(*prev);
            node_join = logical_plan::make_node_join(resource, j_type);
            node_join->append_child(prev);
        } else {
            assert(!node_join);
            node_join = logical_plan::make_node_join(resource, j_type);
            VALUE_OR_RETURN(
                auto left,
                transform_from_element(join->larg, names.left_name, names.left_alias, names, node_join, plan));
            if (!left) {
                return core::error_t(core::error_code_t::sql_parse_error,
                                     std::pmr::string{"left side of a join lowered to an empty plan", resource});
            }
            names.left_element = number_source_element(*left);
            node_join->append_child(left);
        }

        VALUE_OR_RETURN(
            auto right,
            transform_from_element(join->rarg, names.right_name, names.right_alias, names, node_join, plan));
        if (!right) {
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{"right side of a join lowered to an empty plan", resource});
        }
        names.right_element = number_source_element(*right);
        node_join->append_child(right);

        RETURN_IF_ERROR(names.refuse_indistinguishable_elements(resource_));
        node_join->set_single_match(single_match_joins_.count(join) != 0);
        if (join->quals) {
            VALUE_OR_RETURN(auto expr, transform_predicate(join->quals, names, plan));
            node_join->append_expression(expr);
        } else if (join->usingClause && !join->usingClause->lst.empty()) {
            node_join->append_expression(using_predicate(resource, join->usingClause, names));
            for (const auto& column : join->usingClause->lst) {
                const auto join_kind = jointype_to_ql(join);
                names.using_columns.push_back(
                    {strVal(column.data),
                     join_kind,
                     join_kind == logical_plan::join_type::right ? names.right_element : names.left_element});
            }
        } else {
            node_join->append_expression(make_compare_expression(resource, compare_type::all_true));
        }
        return core::error_t::no_error();
    }

    core::result_wrapper_t<logical_plan::node_aggregate_ptr>
    transformer::transform_from_source(List* from_items,
                                       name_collection_t& names,
                                       logical_plan::execution_plan_t* plan) {
        logical_plan::node_aggregate_ptr agg = nullptr;
        logical_plan::node_join_ptr join = nullptr;

        // libpg_query does not synthesize a JoinExpr for a comma FROM list; jointype_to_ql promotes
        // the synthesized quals=NULL JOIN_INNER to join_type::cross, and WHERE supplies the predicate.
        if (from_items->lst.size() > 1) {
            // The synthesized node lives with the parse tree it joins, not on the transformer's resource.
            std::pmr::memory_resource* parse_arena = from_items->lst.get_allocator().resource();
            auto it = from_items->lst.begin();
            Node* acc = pg_ptr_cast<Node>(it->data);
            ++it;
            for (; it != from_items->lst.end(); ++it) {
                auto* rhs = pg_ptr_cast<Node>(it->data);
                JoinExpr* synth = makeNode(parse_arena, JoinExpr);
                synth->jointype = JOIN_INNER;
                synth->isNatural = false;
                synth->larg = acc;
                synth->rarg = rhs;
                synth->usingClause = nullptr;
                synth->quals = nullptr;
                synth->alias = nullptr;
                synth->rtindex = 0;
                acc = reinterpret_cast<Node*>(synth);
            }
            from_items->lst.clear();
            from_items->lst.push_back({acc});
        }

        auto from_first = from_items->lst.front().data;
        if (nodeTag(from_first) == T_JoinExpr) {
            agg = logical_plan::make_node_aggregate(resource_, qualified_name_t{});
            RETURN_IF_ERROR(join_dfs(resource_, pg_ptr_cast<JoinExpr>(from_first), join, names, plan));
            agg->append_child(join);
        } else {
            logical_plan::node_join_ptr no_join;
            VALUE_OR_RETURN(auto element,
                            transform_from_element(pg_ptr_cast<Node>(from_first),
                                                   names.left_name,
                                                   names.left_alias,
                                                   names,
                                                   no_join,
                                                   plan));
            if (!element) {
                return core::error_t(core::error_code_t::sql_parse_error,
                                     std::pmr::string{"FROM element lowered to an empty plan", resource_});
            }
            names.left_element = number_source_element(*element);
            if (element->type() == logical_plan::node_type::aggregate_t) {
                agg = logical_plan::node_aggregate_ptr(static_cast<logical_plan::node_aggregate_t*>(element.get()));
            } else {
                agg = logical_plan::make_node_aggregate(resource_, qualified_name_t{});
                agg->append_child(element);
            }
        }
        return agg;
    }

    transformer::with_scope_t::with_scope_t(transformer* owner)
        : owner_(owner)
        , names_(owner->resource_) {}

    transformer::with_scope_t::~with_scope_t() {
        for (const auto name : names_) {
            owner_->cte_queries_.erase(name);
            owner_->recursive_cte_queries_.erase(std::string(name));
        }
    }

    core::error_t transformer::register_with_ctes(WithClause* with_clause, with_scope_t* scope) {
        if (!with_clause) {
            return core::error_t::no_error();
        }
        std::pmr::unordered_set<std::string_view> this_clause{resource_};
        const size_t clause = with_clause_counter_++;
        for (const auto& item : with_clause->ctes->lst) {
            auto* cte = pg_ptr_cast<CommonTableExpr>(item.data);
            if (nodeTag(cte->ctequery) != T_SelectStmt) {
                return core::error_t(core::error_code_t::unimplemented_yet,
                                     std::pmr::string{"data-modifying WITH (CTE) is not supported", resource_});
            }
            // unordered_map::emplace silently no-ops on a duplicate key, so it's refused explicitly here.
            if (this_clause.count(cte->ctename) != 0) {
                std::pmr::string msg{"WITH query name \"", resource_};
                msg += cte->ctename;
                msg += "\" specified more than once";
                return core::error_t(core::error_code_t::sql_parse_error, std::move(msg));
            }
            if (cte_queries_.count(cte->ctename) != 0 || recursive_cte_queries_.count(cte->ctename) != 0) {
                std::pmr::string msg{"WITH query name \"", resource_};
                msg += cte->ctename;
                msg += "\" is already defined in this statement: WITH scoping is not supported yet";
                return core::error_t(core::error_code_t::unimplemented_yet, std::move(msg));
            }
            this_clause.emplace(cte->ctename);
            scope->names_.push_back(cte->ctename);
            if (with_clause->recursive) {
                recursive_cte_queries_.emplace(cte->ctename, pg_ptr_cast<SelectStmt>(cte->ctequery));
            } else {
                cte_queries_.emplace(
                    cte->ctename,
                    cte_definition_t{pg_ptr_cast<SelectStmt>(cte->ctequery), clause, this_clause.size() - 1});
            }
        }
        return core::error_t::no_error();
    }

    const transformer::cte_definition_t* transformer::visible_cte(std::string_view name) const {
        const auto found = cte_queries_.find(name);
        if (found == cte_queries_.end()) {
            return nullptr;
        }
        for (const auto& hidden : hidden_ctes_) {
            if (hidden.clause == found->second.clause && found->second.position >= hidden.from_position) {
                return nullptr;
            }
        }
        return &found->second;
    }

    core::result_wrapper_t<logical_plan::node_ptr>
    transformer::build_limit_node(Node* limit_count, Node* limit_offset, logical_plan::execution_plan_t* plan) {
        if (!limit_count && !limit_offset) {
            return nullptr;
        }
        // Stored as written: a negative value is refused when the Limit node starts to run, not here.
        int64_t limit_val = 0;
        bool has_count = false; // false = LIMIT ALL / LIMIT NULL
        int64_t offset_val = 0;
        std::optional<core::parameter_id_t> limit_param;
        std::optional<core::parameter_id_t> offset_param;

        if (limit_count) {
            switch (nodeTag(limit_count)) {
                case T_A_Const: {
                    auto* value = &(pg_ptr_cast<A_Const>(limit_count)->val);
                    switch (nodeTag(value)) {
                        case T_Null:
                            break;
                        case T_Integer:
                            limit_val = intVal(value);
                            has_count = true;
                            break;
                        case T_Float:
                            // Past-int32 literals don't fit the scanner's `ival` and land here as T_Float
                            // (scan.l); read the digits exactly rather than truncating.
                            if (!exact_int64_literal(value, limit_val)) {
                                return core::error_t(
                                    core::error_code_t::sql_parse_error,
                                    std::pmr::string{
                                        "Forbidden expression in limit clause: allowed only LIMIT <integer>/ALL",
                                        resource_});
                            }
                            has_count = true;
                            break;
                        default:
                            return core::error_t(
                                core::error_code_t::sql_parse_error,
                                std::pmr::string{
                                    "Forbidden expression in limit clause: allowed only LIMIT <integer>/ALL",
                                    resource_});
                    }
                    break;
                }
                case T_ParamRef: {
                    VALUE_OR_RETURN(auto param, add_param_value(limit_count, plan->parameters.get()));
                    limit_param = param;
                    break;
                }
                default:
                    return core::error_t(core::error_code_t::sql_parse_error,
                                         std::pmr::string{"Unknown node type in limit clause: " +
                                                              node_tag_to_string(nodeTag(limit_count)),
                                                          resource_});
            }
        }

        if (limit_offset) {
            switch (nodeTag(limit_offset)) {
                case T_A_Const: {
                    auto* value = &(pg_ptr_cast<A_Const>(limit_offset)->val);
                    switch (nodeTag(value)) {
                        case T_Null:
                            break;
                        case T_Integer:
                            offset_val = intVal(value);
                            break;
                        case T_Float:
                            if (!exact_int64_literal(value, offset_val)) {
                                return core::error_t(
                                    core::error_code_t::sql_parse_error,
                                    std::pmr::string{
                                        "Forbidden expression in offset clause: allowed only OFFSET <integer>",
                                        resource_});
                            }
                            break;
                        default:
                            return core::error_t(
                                core::error_code_t::sql_parse_error,
                                std::pmr::string{"Forbidden expression in offset clause: allowed only OFFSET <integer>",
                                                 resource_});
                    }
                    break;
                }
                case T_ParamRef: {
                    VALUE_OR_RETURN(auto param, add_param_value(limit_offset, plan->parameters.get()));
                    offset_param = param;
                    break;
                }
                default:
                    return core::error_t(core::error_code_t::sql_parse_error,
                                         std::pmr::string{"Unknown node type in offset clause: " +
                                                              node_tag_to_string(nodeTag(limit_offset)),
                                                          resource_});
            }
        }

        const auto limit =
            has_count ? logical_plan::limit_t(limit_val, offset_val) : logical_plan::limit_t::all_from(offset_val);
        // A window that changes nothing needs no Limit node; a parameter may still turn into one.
        if (!limit.is_effective() && !limit_param && !offset_param) {
            return nullptr;
        }
        auto limit_node = logical_plan::make_node_limit(resource_, limit);
        if (limit_param || offset_param) {
            deferred_limits_.push_back(deferred_limit_t{limit_node.get(), limit_param, offset_param});
        }
        return limit_node;
    }

    core::result_wrapper_t<logical_plan::node_limit_ptr>
    transformer::build_dml_limit(Node* limit_count, logical_plan::execution_plan_t* plan) {
        if (!limit_count) {
            return logical_plan::make_node_limit(resource_, logical_plan::limit_t::all());
        }
        VALUE_OR_RETURN(auto built, build_limit_node(limit_count, nullptr, plan));
        if (!built) {
            return logical_plan::make_node_limit(resource_, logical_plan::limit_t::all());
        }
        return logical_plan::node_limit_ptr{static_cast<logical_plan::node_limit_t*>(built.get())};
    }

    core::result_wrapper_t<logical_plan::node_ptr> transformer::transform_select(SelectStmt& node,
                                                                                 logical_plan::execution_plan_t* plan) {
        if (node.intoClause) {
            return core::error_t(
                core::error_code_t::unimplemented_yet,
                std::pmr::string{
                    "SELECT ... INTO is not supported yet: rows would have come back and no table would have "
                    "been created",
                    resource_});
        }
        if (node.lockingClause && !node.lockingClause->lst.empty()) {
            return core::error_t(
                core::error_code_t::unimplemented_yet,
                std::pmr::string{"the locking clause (FOR UPDATE / FOR SHARE) is not supported yet: rows would "
                                 "not have been locked",
                                 resource_});
        }
        if (node.windowClause && !node.windowClause->lst.empty()) {
            return core::error_t(core::error_code_t::unimplemented_yet,
                                 std::pmr::string{"the WINDOW clause is not supported yet", resource_});
        }
        // A SETOP_* node has a null targetList, so the loop below would SIGSEGV without this bail-out.
        // The n-th (1-based) entry of a select list, or nullptr when `n` addresses nothing.
        auto positional_target = [](List* target_list, int64_t n) -> ResTarget* {
            int64_t count = 0;
            if (target_list) {
                for (auto t : target_list->lst) {
                    if (++count == n) {
                        return pg_ptr_cast<ResTarget>(t.data);
                    }
                }
            }
            return nullptr;
        };
        auto positional_sort_key =
            [&](int64_t n, sort_order order, sort_null_order null_order) -> core::result_wrapper_t<expression_ptr> {
            if (n < 1) {
                return core::error_t(
                    core::error_code_t::sql_parse_error,
                    std::pmr::string{"ORDER BY position is out of range of the select list", resource_});
            }
            return expression_ptr{make_ordinal_sort_expression(resource_, static_cast<size_t>(n), order, null_order)};
        };

        if (node.op == SETOP_UNION) {
            // WITH must be registered before the arms so both can see the CTEs.
            with_scope_t with_scope{this};
            RETURN_IF_ERROR(register_with_ctes(node.withClause, &with_scope));
            VALUE_OR_RETURN(auto left, transform_select(*node.larg, plan));
            VALUE_OR_RETURN(auto right, transform_select(*node.rarg, plan));
            logical_plan::node_ptr union_node =
                logical_plan::make_node_union(resource_, std::move(left), std::move(right), node.all);

            const bool has_sort = node.sortClause && !node.sortClause->lst.empty();
            const bool has_distinct = node.distinctClause && !node.distinctClause->lst.empty();
            if (!has_sort && !node.limitCount && !node.limitOffset && !has_distinct) {
                return union_node;
            }

            auto agg = logical_plan::make_node_aggregate(resource_, qualified_name_t{});
            agg->append_child(std::move(union_node));
            if (has_distinct) {
                if (nodeTag(node.distinctClause->lst.front().data) != T_List) {
                    return core::error_t(
                        core::error_code_t::unimplemented_yet,
                        std::pmr::string{"DISTINCT ON is not supported over a UNION query", resource_});
                }
                agg->set_distinct(true);
            }
            if (has_sort) {
                name_collection_t union_names;
                std::vector<expression_ptr> sort_exprs;
                sort_exprs.reserve(node.sortClause->lst.size());
                for (auto sort_it : node.sortClause->lst) {
                    auto sortby = pg_ptr_cast<SortBy>(sort_it.data);
                    bool is_desc = sortby->sortby_dir == SORTBY_DESC;
                    const auto order = is_desc ? sort_order::desc : sort_order::asc;
                    column_ref_t field(resource_);
                    if (nodeTag(sortby->node) == T_ColumnRef) {
                        VALUE_OR_RETURN(auto resolved,
                                        columnref_to_field(resource_,
                                                           pg_ptr_cast<ColumnRef>(sortby->node),
                                                           union_names,
                                                           &catalog_resolves_));
                        field = std::move(resolved);
                    } else if (nodeTag(sortby->node) == T_A_Indirection) {
                        VALUE_OR_RETURN(field,
                                        indirection_to_field(resource_,
                                                             pg_ptr_cast<A_Indirection>(sortby->node),
                                                             union_names,
                                                             &catalog_resolves_));
                    } else if (nodeTag(sortby->node) == T_A_Const) {
                        auto* value = &(pg_ptr_cast<A_Const>(sortby->node)->val);
                        if (nodeTag(value) != T_Integer) {
                            return core::error_t(core::error_code_t::sql_parse_error,
                                                 std::pmr::string{"non-integer constant in ORDER BY", resource_});
                        }
                        VALUE_OR_RETURN(
                            auto positional,
                            positional_sort_key(intVal(value), order, map_sortby_nulls(sortby->sortby_nulls)));
                        sort_exprs.emplace_back(std::move(positional));
                        continue;
                    } else {
                        return core::error_t(core::error_code_t::unimplemented_yet,
                                             std::pmr::string{"invalid UNION/INTERSECT/EXCEPT ORDER BY clause: only "
                                                              "result column names can be used, not expressions or "
                                                              "functions",
                                                              resource_});
                    }
                    sort_exprs.emplace_back(
                        make_sort_expression(resource_, field.field, order, map_sortby_nulls(sortby->sortby_nulls)));
                }
                agg->append_child(logical_plan::make_node_sort(resource_, sort_exprs));
            }
            VALUE_OR_RETURN(auto limit_node, build_limit_node(node.limitCount, node.limitOffset, plan));
            if (limit_node) {
                agg->append_child(std::move(limit_node));
            }
            return agg;
        }
        if (node.op != SETOP_NONE || (node.targetList == nullptr && node.valuesLists == nullptr)) {
            return core::error_t(
                core::error_code_t::unimplemented_yet,
                std::pmr::string{
                    "SELECT set operations (INTERSECT / EXCEPT) are not yet supported by the SQL transformer",
                    resource_});
        }
        with_scope_t with_scope{this};
        aggregate_order_scope_t aggregate_order_scope{this};
        RETURN_IF_ERROR(register_with_ctes(node.withClause, &with_scope));
        RETURN_IF_ERROR(pull_up_sublinks(node));
        logical_plan::node_aggregate_ptr agg = nullptr;
        name_collection_t names;

        if (node.fromClause && !node.fromClause->lst.empty()) {
            VALUE_OR_RETURN(agg, transform_from_source(node.fromClause, names, plan));
        } else {
            agg = logical_plan::make_node_aggregate(resource_, qualified_name_t{});
        }
        if (node.valuesLists) {
            const uint64_t cap = vector::DEFAULT_VECTOR_CAPACITY;
            const uint64_t total = node.valuesLists->lst.size();
            std::pmr::vector<vector::data_chunk_t> chunks(resource_);
            std::pmr::vector<types::complex_logical_type> schema(resource_);
            // A value of another type than its column took from the first one waits for validation, which picks the
            // column's common type.
            logical_plan::deferred_cells_t deferred_cells(resource_);
            auto row_it = node.valuesLists->lst.begin();
            uint64_t global_row = 0;
            while (global_row < total) {
                const uint64_t batch = std::min<uint64_t>(cap, total - global_row);
                // The columns carry over, so the types fixed by earlier chunks bind later ones too.
                vector::data_chunk_t chunk(resource_, schema, batch);
                chunk.set_cardinality(batch);
                for (uint64_t chunk_row = 0; chunk_row < batch; ++chunk_row, ++row_it, ++global_row) {
                    auto values = pg_ptr_cast<List>(row_it->data)->lst;
                    size_t column_index = 0;
                    for (auto it_value = values.begin(); it_value != values.end(); ++it_value, ++column_index) {
                        auto* cell = pg_ptr_cast<Node>(it_value->data);
                        VALUE_OR_RETURN(auto value, get_value(resource_, cell));
                        VALUE_OR_RETURN(const bool waits,
                                        defer_written_cast(cell, value, global_row, column_index, deferred_cells));
                        if (waits) {
                            if (column_index >= chunk.data.size()) {
                                chunk.data.emplace_back(
                                    resource_,
                                    types::complex_logical_type{types::logical_type::NA,
                                                                "column" + std::to_string(column_index + 1)},
                                    chunk.capacity());
                            }
                            chunk.data[column_index].set_null(chunk_row, true);
                            continue;
                        }
                        if (column_index >= chunk.data.size()) {
                            chunk.data.emplace_back(resource_, value.type(), chunk.capacity());
                            // PostgreSQL names unlabeled VALUES columns column1, column2, ... (unaliased
                            // else aborts complex_logical_type::alias()).
                            if (!chunk.data[column_index].type().has_alias()) {
                                chunk.data[column_index].set_type_alias("column" + std::to_string(column_index + 1));
                            }
                        }
                        auto& column = chunk.data[column_index];
                        if (value.type().type() == types::logical_type::NA) {
                            column.set_null(chunk_row, true);
                            continue;
                        }
                        if (column.type().type() == types::logical_type::NA) {
                            // The rows before this one were all NULL: the column takes the type of its first value.
                            auto retyped_type = value.type();
                            retyped_type.set_alias(std::string(column.type().alias()));
                            vector::vector_t retyped(resource_, std::move(retyped_type), chunk.capacity());
                            for (uint64_t row = 0; row < chunk_row; ++row) {
                                retyped.set_null(row, true);
                            }
                            column = std::move(retyped);
                        } else if (column.type() != value.type()) {
                            column.set_null(chunk_row, true);
                            deferred_cells.push_back(
                                logical_plan::deferred_cell_t{global_row, column_index, std::move(value), {}});
                            continue;
                        }
                        vector::vector_ops::copy(value, column, 1, 0, chunk_row);
                    }
                }
                schema = chunk.types();
                chunks.emplace_back(std::move(chunk));
            }
            // A chunk of only NULLs ahead of the first value still has the NA column.
            for (auto& chunk : chunks) {
                for (size_t i = 0; i < chunk.data.size() && i < schema.size(); ++i) {
                    if (chunk.data[i].type() != schema[i]) {
                        vector::vector_t typed(resource_, schema[i], chunk.capacity());
                        for (uint64_t row = 0; row < chunk.size(); ++row) {
                            typed.set_null(row, true);
                        }
                        chunk.data[i] = std::move(typed);
                    }
                }
            }

            auto raw = logical_plan::make_node_raw_data(resource_, std::move(chunks));
            raw->set_deferred_cells(std::move(deferred_cells));
            const bool values_has_sort = node.sortClause && !node.sortClause->lst.empty();
            if (!values_has_sort && !node.limitCount && !node.limitOffset) {
                return raw;
            }
            if (values_has_sort) {
                return core::error_t(
                    core::error_code_t::unimplemented_yet,
                    std::pmr::string{"ORDER BY over a top-level VALUES list is not yet supported", resource_});
            }
            auto values_agg = logical_plan::make_node_aggregate(resource_, qualified_name_t{});
            values_agg->append_child(std::move(raw));
            VALUE_OR_RETURN(auto limit_node, build_limit_node(node.limitCount, node.limitOffset, plan));
            if (limit_node) {
                values_agg->append_child(std::move(limit_node));
            }
            return values_agg;
        }

        auto group = logical_plan::make_node_group(resource_);
        auto select_node = logical_plan::make_node_select(resource_);

        // Star expressions are skipped; an empty select_node means passthrough (SELECT *).
        bool has_non_star = false;
        logical_plan::node_window_ptr window_node;
        std::string window_output;
        std::string window_alias;
        {
            for (auto target : node.targetList->lst) {
                auto res = pg_ptr_cast<ResTarget>(target.data);
                res->val = strip_unary_plus(res->val);
                if (!res->val) {
                    return core::error_t(core::error_code_t::sql_parse_error,
                                         std::pmr::string{"operator is missing its operand", resource_});
                }
                switch (nodeTag(res->val)) {
                    case T_FuncCall: {
                        auto func = pg_ptr_cast<FuncCall>(res->val);
                        if (func->over) {
                            auto* over = func->over;
                            std::string function_name;
                            if (func->funcname && !func->funcname->lst.empty() &&
                                nodeTag(func->funcname->lst.back().data) == T_String) {
                                function_name = strVal(func->funcname->lst.back().data);
                            }
                            if (over->refname) {
                                return core::error_t(
                                    core::error_code_t::unimplemented_yet,
                                    std::pmr::string{"named windows are not supported yet", resource_});
                            }
                            if (over->frameOptions & FRAMEOPTION_NONDEFAULT) {
                                return core::error_t(
                                    core::error_code_t::unimplemented_yet,
                                    std::pmr::string{"window frame clauses are not supported yet", resource_});
                            }
                            if (func->agg_filter) {
                                return core::error_t(
                                    core::error_code_t::unimplemented_yet,
                                    std::pmr::string{"FILTER on a window function is not supported yet", resource_});
                            }
                            if (function_name != "row_number" || (func->args && !func->args->lst.empty())) {
                                return core::error_t(
                                    core::error_code_t::unimplemented_yet,
                                    std::pmr::string{"window function OVER is not supported yet: " + function_name +
                                                         "(...) would have been computed as a plain aggregate",
                                                     resource_});
                            }
                            if (window_node) {
                                return core::error_t(
                                    core::error_code_t::unimplemented_yet,
                                    std::pmr::string{"more than one window function is not supported yet", resource_});
                            }
                            window_node = logical_plan::make_node_window(resource_);
                            window_output = "__otx_row_number_" + std::to_string(select_node->expressions().size());
                            window_node->set_result_alias(window_output);
                            if (over->partitionClause) {
                                for (auto item : over->partitionClause->lst) {
                                    auto* sortby = pg_ptr_cast<SortBy>(item.data);
                                    logical_plan::node_ptr key_scope = select_node;
                                    VALUE_OR_RETURN(auto key,
                                                    resolve_select_operand(pg_ptr_cast<Node>(sortby->node),
                                                                           names,
                                                                           plan,
                                                                           key_scope));
                                    window_node->append_partition(as_expression(std::move(key)));
                                }
                            }
                            if (over->orderClause) {
                                for (auto item : over->orderClause->lst) {
                                    auto* sortby = pg_ptr_cast<SortBy>(item.data);
                                    if (sortby->sortby_dir == SORTBY_USING) {
                                        return core::error_t(
                                            core::error_code_t::unimplemented_yet,
                                            std::pmr::string{"ORDER BY ... USING in a window is not supported yet",
                                                             resource_});
                                    }
                                    auto order = sortby->sortby_dir == SORTBY_DESC ? sort_order::desc : sort_order::asc;
                                    logical_plan::node_ptr key_scope = select_node;
                                    VALUE_OR_RETURN(auto key,
                                                    resolve_select_operand(pg_ptr_cast<Node>(sortby->node),
                                                                           names,
                                                                           plan,
                                                                           key_scope));
                                    window_node->append_order(
                                        make_sort_expression(resource_,
                                                             key,
                                                             order,
                                                             map_sortby_nulls(sortby->sortby_nulls)));
                                }
                            }
                            window_alias = res->name ? res->name : "row_number";
                            auto output_key = expressions::key_t{resource_, window_alias};
                            auto input_key = expressions::key_t{resource_, window_output};
                            select_node->append_expression(
                                make_scalar_expression(resource_, scalar_type::get_field, output_key, input_key));
                            has_non_star = true;
                            break;
                        }
                        RETURN_IF_ERROR(refuse_dropped_call_decorations(resource_, *func));
                        VALUE_OR_RETURN(auto called, called_function(resource_, func->funcname));
                        std::pmr::vector<param_storage> args{resource_};
                        args.reserve(func->args->lst.size());
                        for (const auto& arg : func->args->lst) {
                            logical_plan::node_ptr arg_scope = select_node;
                            VALUE_OR_RETURN(
                                auto resolved,
                                resolve_select_operand(pg_ptr_cast<Node>(arg.data), names, plan, arg_scope));
                            args.emplace_back(std::move(resolved));
                        }

                        VALUE_OR_RETURN(args, apply_aggregate_filter(func->agg_filter, std::move(args), names, plan));
                        RETURN_IF_ERROR(
                            record_aggregate_order(*func, [&](Node* key) -> core::result_wrapper_t<param_storage> {
                                return transform_expression(key, expression_context_t{names, plan});
                            }));

                        std::string expr_name;
                        if (res->name) {
                            expr_name = res->name;
                        } else {
                            expr_name = called.function.t;
                        }

                        auto expr = make_function_expression(resource_, std::move(called), std::move(args));
                        expr->set_key(expressions::key_t{resource_, std::move(expr_name)});
                        if (func->agg_distinct) {
                            expr->set_distinct(true);
                        }
                        expr->set_star_argument(func->agg_star);
                        select_node->append_expression(expr);
                        has_non_star = true;
                        break;
                    }
                    case T_ColumnRef: {
                        auto col_ref = pg_ptr_cast<ColumnRef>(res->val);
                        if (col_ref->fields->lst.size() == 1 && nodeTag(col_ref->fields->lst.back().data) == T_A_Star) {
                            if (node.fromClause && !node.fromClause->lst.empty() &&
                                has_using_join(pg_ptr_cast<Node>(node.fromClause->lst.front().data))) {
                                return core::error_t(
                                    core::error_code_t::unimplemented_yet,
                                    std::pmr::string{"SELECT * over a USING join is not supported yet: the joined "
                                                     "column would come back twice. Name the columns you want",
                                                     resource_});
                            }
                            select_node->append_expression(make_scalar_expression(resource_,
                                                                                  scalar_type::star_expand,
                                                                                  expressions::key_t{resource_}));
                            has_non_star = true;
                            break;
                        }
                        // Emitted as a constant param (not a baked value): create_plan_select keeps the id.
                        if (auto corr = try_lateral_correlate(col_ref, names)) {
                            has_non_star = true;
                            std::string out_name =
                                res->name ? res->name : std::string(strVal(col_ref->fields->lst.back().data));
                            auto expr = make_scalar_expression(resource_,
                                                               scalar_type::constant,
                                                               expressions::key_t{resource_, out_name});
                            expr->append_param(*corr);
                            select_node->append_expression(expr);
                            break;
                        }
                        has_non_star = true;
                        {
                            VALUE_OR_RETURN(auto col,
                                            columnref_to_field(resource_, col_ref, names, &catalog_resolves_));
                            if (nodeTag(col_ref->fields->lst.back().data) == T_A_Star && col.is_qualified()) {
                                std::pmr::vector<std::pmr::string> star_path{resource_};
                                star_path.emplace_back(std::pmr::string{col.table.collection.t, resource_});
                                star_path.emplace_back(std::pmr::string{"*", resource_});
                                if (res->name) {
                                    return core::error_t(
                                        core::error_code_t::sql_parse_error,
                                        std::pmr::string{"a column alias cannot be given to '*'", resource_});
                                }
                                expressions::key_t star_key{std::move(star_path)};
                                star_key.set_source_element(col.field.source_element());
                                select_node->append_expression(
                                    make_scalar_expression(resource_, scalar_type::star_expand, std::move(star_key)));
                                break;
                            }
                            if (res->name) {
                                expressions::key_t out_key{resource_, res->name};
                                select_node->append_expression(make_scalar_expression(resource_,
                                                                                      scalar_type::get_field,
                                                                                      std::move(out_key),
                                                                                      col.field));
                            } else {
                                select_node->append_expression(
                                    make_scalar_expression(resource_, scalar_type::get_field, col.field));
                            }
                        }
                        break;
                    }
                    case T_ParamRef: {
                        // A bound value, like a literal: a constant column, not a field of the input.
                        has_non_star = true;
                        auto expr = make_scalar_expression(resource_,
                                                           scalar_type::constant,
                                                           res->name ? expressions::key_t{resource_, res->name}
                                                                     : expressions::key_t{resource_});
                        VALUE_OR_RETURN(auto param, add_param_value(res->val, plan->parameters.get()));
                        expr->append_param(param);
                        select_node->append_expression(expr);
                        break;
                    }
                    case T_TypeCast: {
                        auto cast = pg_ptr_cast<TypeCast>(res->val);
                        if (cast->arg && nodeTag(cast->arg) == T_ColumnRef) {
                            VALUE_OR_RETURN(auto target_type_res, get_type(resource_, cast->typeName));
                            VALUE_OR_RETURN(auto col_ref,
                                            columnref_to_field(resource_,
                                                               pg_ptr_cast<ColumnRef>(cast->arg),
                                                               names,
                                                               &catalog_resolves_));
                            auto field_name = std::string(col_ref.field.storage().back());
                            std::string alias = res->name ? res->name : field_name;
                            has_non_star = true;
                            // 'col ::? type' is a variant selection, not a cast.
                            if (cast->variant_select) {
                                auto field_key = std::move(col_ref.field);
                                field_key.set_cast_type(target_type_res);
                                field_key.set_variant_select(true);
                                select_node->append_expression(
                                    make_scalar_expression(resource_,
                                                           scalar_type::get_field,
                                                           expressions::key_t{resource_, alias},
                                                           std::move(field_key)));
                                break;
                            }
                            auto conversion =
                                make_written_cast(param_storage{std::move(col_ref.field)},
                                                  target_type_res,
                                                  cast->try_cast ? casts::cast_kind::try_cast : casts::cast_kind::cast);
                            conversion->key() = expressions::key_t{resource_, alias};
                            select_node->append_expression(conversion);
                            break;
                        }
                        // '<jsonb chain> ::? type' attaches the type to the chain's flattened key.
                        if (cast->arg && nodeTag(cast->arg) == T_A_Expr) {
                            auto* sub = pg_ptr_cast<A_Expr>(cast->arg);
                            if (sub->kind == AEXPR_OP && sub->name &&
                                nodeTag(sub->name->lst.front().data) == T_String &&
                                is_jsonb_nav_operator(strVal(sub->name->lst.front().data))) {
                                VALUE_OR_RETURN(auto target_type_res, get_type(resource_, cast->typeName));
                                VALUE_OR_RETURN(auto field_key_res, resolve_jsonb_scalar_key(sub, names));
                                auto& field_key = field_key_res;
                                field_key.set_cast_type(target_type_res);
                                if (cast->variant_select) {
                                    field_key.set_variant_select(true);
                                }
                                std::string alias = res->name ? res->name : std::string(field_key.storage().back());
                                has_non_star = true;
                                select_node->append_expression(
                                    make_scalar_expression(resource_,
                                                           scalar_type::get_field,
                                                           expressions::key_t{resource_, alias},
                                                           std::move(field_key)));
                                break;
                            }
                        }
                        has_non_star = true;
                        logical_plan::node_ptr cast_node = select_node;
                        VALUE_OR_RETURN(auto cast_operand, resolve_select_operand(res->val, names, plan, cast_node));
                        auto cast_expr = as_expression(std::move(cast_operand));
                        if (res->name) {
                            cast_expr->key() = expressions::key_t{resource_, res->name};
                        }
                        select_node->append_expression(std::move(cast_expr));
                        break;
                    }
                    case T_A_Const: {
                        has_non_star = true;
                        auto expr = make_scalar_expression(resource_,
                                                           scalar_type::constant,
                                                           res->name ? expressions::key_t{resource_, res->name}
                                                                     : expressions::key_t{resource_});
                        VALUE_OR_RETURN(auto param, add_param_value(res->val, plan->parameters.get()));
                        expr->append_param(param);
                        select_node->append_expression(expr);
                        break;
                    }
                    case T_A_Expr: {
                        auto a_expr = pg_ptr_cast<A_Expr>(res->val);
                        if (a_expr->kind == AEXPR_OP) {
                            auto op_str = std::string_view(strVal(a_expr->name->lst.front().data));
                            // '-' is JSONB delete only when the left side is the table itself, else arithmetic.
                            if (op_str == "#-" ||
                                (op_str == "-" && a_expr->lexpr && jsonb_lhs_is_table(a_expr->lexpr, names))) {
                                has_non_star = true;
                                // A text-array operand ('-' only) deletes several keys (PostgreSQL `jsonb - text[]`).
                                if (op_str == "-") {
                                    VALUE_OR_RETURN(auto rhs_res, get_str_value(a_expr->rexpr));
                                    const std::string& rhs = rhs_res;
                                    if (rhs.size() >= 2 && rhs.front() == '{' && rhs.back() == '}') {
                                        auto source_element = expressions::NO_SOURCE_ELEMENT;
                                        std::pmr::vector<std::pmr::string> base(resource_);
                                        RETURN_IF_ERROR(resolve_jsonb_base(a_expr->lexpr, names, base, source_element));
                                        auto del = make_scalar_expression(resource_, scalar_type::jsonb_delete);
                                        for (auto& k : jsonb_path::split_operand(rhs, resource_)) {
                                            std::pmr::vector<std::pmr::string> segs(base);
                                            segs.emplace_back(std::move(k));
                                            expressions::key_t deleted(resource_, jsonb_path::flatten(segs, resource_));
                                            deleted.set_source_element(source_element);
                                            del->append_param(std::move(deleted));
                                        }
                                        select_node->append_expression(del);
                                        break;
                                    }
                                }
                                VALUE_OR_RETURN(auto prefix_key, resolve_jsonb_prefix_key(a_expr, names));
                                select_node->append_expression(
                                    make_scalar_expression(resource_, scalar_type::jsonb_delete, prefix_key));
                                break;
                            }
                            if (!is_match_expression(a_expr, op_str) &&
                                (is_arithmetic_operator(op_str) || !operator_function(op_str).name.empty())) {
                                has_non_star = true;
                                logical_plan::node_ptr sel_node = select_node;
                                RETURN_IF_ERROR(transform_select_a_expr(a_expr, res->name, names, plan, sel_node));
                                break;
                            }
                            if (auto compare_op = get_compare_type(op_str); compare_op != compare_type::invalid &&
                                                                            compare_op != compare_type::regex &&
                                                                            a_expr->lexpr) {
                                has_non_star = true;
                                logical_plan::node_ptr sel_node = select_node;
                                VALUE_OR_RETURN(auto operand, resolve_select_operand(res->val, names, plan, sel_node));
                                auto expr = as_expression(std::move(operand));
                                if (res->name) {
                                    expr->key() = expressions::key_t{resource_, res->name};
                                }
                                select_node->append_expression(std::move(expr));
                                break;
                            }
                            if (is_jsonb_nav_operator(op_str)) {
                                has_non_star = true;
                                if (jsonb_nav_returns_scalar(op_str)) {
                                    VALUE_OR_RETURN(auto field_key, resolve_jsonb_scalar_key(a_expr, names));
                                    if (res->name) {
                                        select_node->append_expression(
                                            make_scalar_expression(resource_,
                                                                   scalar_type::get_field,
                                                                   expressions::key_t{resource_, res->name},
                                                                   field_key));
                                    } else {
                                        select_node->append_expression(
                                            make_scalar_expression(resource_, scalar_type::get_field, field_key));
                                    }
                                } else {
                                    VALUE_OR_RETURN(auto prefix_key, resolve_jsonb_prefix_key(a_expr, names));
                                    select_node->append_expression(
                                        make_scalar_expression(resource_, scalar_type::jsonb_expand, prefix_key));
                                }
                                break;
                            }
                        }
                        has_non_star = true;
                        logical_plan::node_ptr operator_node = select_node;
                        VALUE_OR_RETURN(auto operand, resolve_select_operand(res->val, names, plan, operator_node));
                        auto operator_expr = as_expression(std::move(operand));
                        if (res->name) {
                            operator_expr->key() = expressions::key_t{resource_, res->name};
                        }
                        select_node->append_expression(std::move(operator_expr));
                        break;
                    }
                    case T_A_Indirection: {
                        auto* indirection = pg_ptr_cast<A_Indirection>(res->val);
                        Node* base = indirection->arg;
                        while (nodeTag(base) == T_A_Indirection) {
                            base = pg_ptr_cast<A_Indirection>(base)->arg;
                        }
                        VALUE_OR_RETURN(auto lowered, lower_current_schemas_first(indirection, plan));
                        if (lowered) {
                            has_non_star = true;
                            if (res->name) {
                                lowered->key() = expressions::key_t{resource_, res->name};
                            }
                            select_node->append_expression(std::move(lowered));
                            break;
                        }
                        if (nodeTag(base) == T_FuncCall) {
                            // TODO: proper expression chaining support.
                            return core::error_t(
                                core::error_code_t::unimplemented_yet,
                                std::pmr::string{
                                    "Otterbrix does not support field selection from function results for now",
                                    resource_});
                        }
                        if (nodeTag(indirection->indirection->lst.back().data) == T_A_Star &&
                            nodeTag(base) == T_ColumnRef && pg_ptr_cast<ColumnRef>(base)->fields->lst.size() > 1) {
                            return core::error_t(
                                core::error_code_t::unimplemented_yet,
                                std::pmr::string{"struct field wildcard (alias.struct).* not supported", resource_});
                        }
                        VALUE_OR_RETURN(auto col, node_to_field(resource_, res->val, names, &catalog_resolves_));
                        auto& field = col.field;
                        if (field.storage().size() == 1 && field.storage().front() == "*") {
                            break;
                        }
                        has_non_star = true;
                        select_node->append_expression(
                            make_scalar_expression(resource_, scalar_type::get_field, std::move(field)));
                        break;
                    }
                    case T_CaseExpr: {
                        has_non_star = true;
                        logical_plan::node_ptr sel_node = select_node;
                        if (auto err = transform_select_case_expr(pg_ptr_cast<CaseExpr>(res->val),
                                                                  res->name,
                                                                  names,
                                                                  plan,
                                                                  sel_node);
                            err.contains_error()) {
                            return err;
                        }
                        break;
                    }
                    case T_CoalesceExpr: {
                        has_non_star = true;
                        logical_plan::node_ptr coalesce_node = select_node;
                        VALUE_OR_RETURN(auto operand, resolve_select_operand(res->val, names, plan, coalesce_node));
                        auto expr = as_expression(std::move(operand));
                        if (res->name) {
                            expr->key() = expressions::key_t{resource_, res->name};
                        }
                        select_node->append_expression(std::move(expr));
                        break;
                    }
                    default: {
                        has_non_star = true;
                        logical_plan::node_ptr sel_node = select_node;
                        VALUE_OR_RETURN(auto operand, resolve_select_operand(res->val, names, plan, sel_node));
                        auto expr = as_expression(std::move(operand));
                        if (res->name) {
                            expr->key() = expressions::key_t{resource_, res->name};
                        }
                        select_node->append_expression(std::move(expr));
                        break;
                    }
                }
            }

            // A qualified star (t.x.*) carries an alias key and must reach the validator's pre-expand loop.
            auto& sel_exprs = select_node->expressions();
            if (sel_exprs.size() == 1 && sel_exprs[0]->group() == expression_group::scalar) {
                auto* s = static_cast<const scalar_expression_t*>(sel_exprs[0].get());
                if (s->type() == scalar_type::star_expand && s->key().storage().empty()) {
                    sel_exprs.clear();
                    has_non_star = false;
                }
            }
        }

        // WHERE EXISTS lowers to a LATERAL semi join (NOT EXISTS an anti join); since the flatten path
        // can't resolve an outer column, the body is speculatively transformed with correlation scope active.
        // An EXISTS conjunct of an AND is extracted into a semi/anti join; the remaining WHERE stays a filter.
        core::pmr::arena_resource_t nodes_arena{resource_};
        bool where_consumed_by_semi_anti = false;
        // Only bodies with a bare column equality enter the speculative join path; validation decides correlation.
        const auto body_holds_column_equality = [](const SelectStmt* body) {
            if (body == nullptr || body->whereClause == nullptr) {
                return false;
            }
            const auto is_column = [](Node* side) {
                return side != nullptr && nodeTag(side) == T_ColumnRef &&
                       !pg_ptr_cast<ColumnRef>(side)->fields->lst.empty() &&
                       nodeTag(pg_ptr_cast<ColumnRef>(side)->fields->lst.back().data) != T_A_Star;
            };
            const auto is_equality = [&](Node* item) {
                if (item == nullptr || nodeTag(item) != T_A_Expr) {
                    return false;
                }
                auto* ae = pg_ptr_cast<A_Expr>(item);
                return ae->kind == AEXPR_OP && ae->name != nullptr && ae->name->lst.size() == 1 &&
                       std::string_view{strVal(ae->name->lst.front().data)} == "=" && is_column(ae->lexpr) &&
                       is_column(ae->rexpr);
            };
            std::vector<Node*> pending;
            pending.push_back(body->whereClause);
            while (!pending.empty()) {
                Node* item = pending.back();
                pending.pop_back();
                if (is_equality(item)) {
                    return true;
                }
                if (item != nullptr && nodeTag(item) == T_A_Expr && pg_ptr_cast<A_Expr>(item)->kind == AEXPR_AND) {
                    pending.push_back(pg_ptr_cast<A_Expr>(item)->lexpr);
                    pending.push_back(pg_ptr_cast<A_Expr>(item)->rexpr);
                }
            }
            return false;
        };
        if (node.whereClause && agg) {
            SubLink* exists_sub = nullptr;
            logical_plan::join_type semi_anti_type = logical_plan::join_type::invalid;
            const auto is_exists = [](Node* item) {
                return item != nullptr && nodeTag(item) == T_SubLink &&
                       pg_ptr_cast<SubLink>(item)->subLinkType == EXISTS_SUBLINK;
            };
            const auto is_not_exists = [](Node* item) {
                if (item == nullptr || nodeTag(item) != T_A_Expr) {
                    return false;
                }
                auto* ae = pg_ptr_cast<A_Expr>(item);
                return ae->kind == AEXPR_NOT && ae->rexpr != nullptr && nodeTag(ae->rexpr) == T_SubLink &&
                       pg_ptr_cast<SubLink>(ae->rexpr)->subLinkType == EXISTS_SUBLINK;
            };
            const std::function<SubLink*(Node*)> peek_exists = [&](Node* clause) -> SubLink* {
                if (is_exists(clause)) {
                    return pg_ptr_cast<SubLink>(clause);
                }
                if (is_not_exists(clause)) {
                    return pg_ptr_cast<SubLink>(pg_ptr_cast<A_Expr>(clause)->rexpr);
                }
                if (clause != nullptr && nodeTag(clause) == T_A_Expr) {
                    auto* ae = pg_ptr_cast<A_Expr>(clause);
                    if (ae->kind == AEXPR_AND) {
                        if (SubLink* found = peek_exists(ae->lexpr); found != nullptr) {
                            return found;
                        }
                        return peek_exists(ae->rexpr);
                    }
                }
                return nullptr;
            };
            // Flatten the AND spine, drop the EXISTS leaf, and rebuild left-associatively.
            const auto take_exists_flat = [&](Node*& clause, logical_plan::join_type& taken) -> SubLink* {
                std::vector<Node*> conjuncts;
                const auto flatten = [&](auto&& self, Node* item) -> void {
                    if (item != nullptr && nodeTag(item) == T_A_Expr && pg_ptr_cast<A_Expr>(item)->kind == AEXPR_AND) {
                        self(self, pg_ptr_cast<A_Expr>(item)->lexpr);
                        self(self, pg_ptr_cast<A_Expr>(item)->rexpr);
                        return;
                    }
                    conjuncts.push_back(item);
                };
                flatten(flatten, clause);
                SubLink* extracted = nullptr;
                std::vector<Node*> kept;
                for (Node* item : conjuncts) {
                    if (extracted == nullptr && (is_exists(item) || is_not_exists(item))) {
                        if (is_not_exists(item)) {
                            extracted = pg_ptr_cast<SubLink>(pg_ptr_cast<A_Expr>(item)->rexpr);
                            taken = logical_plan::join_type::anti;
                        } else {
                            extracted = pg_ptr_cast<SubLink>(item);
                            taken = logical_plan::join_type::semi;
                        }
                        continue;
                    }
                    kept.push_back(item);
                }
                if (extracted == nullptr) {
                    return nullptr;
                }
                if (kept.empty()) {
                    clause = nullptr;
                } else {
                    Node* folded = kept.front();
                    for (size_t index = 1; index < kept.size(); ++index) {
                        auto* and_node = makeNode(&nodes_arena, A_Expr);
                        and_node->kind = AEXPR_AND;
                        and_node->lexpr = folded;
                        and_node->rexpr = kept[index];
                        and_node->name = NIL;
                        folded = pg_ptr_cast<Node>(and_node);
                    }
                    clause = folded;
                }
                return extracted;
            };
            const SubLink* peeked = peek_exists(node.whereClause);
            if (peeked == nullptr || body_holds_column_equality(pg_ptr_cast<SelectStmt>(peeked->subselect))) {
                exists_sub = take_exists_flat(node.whereClause, semi_anti_type);
            }
            if (exists_sub && exists_sub->subselect && nodeTag(exists_sub->subselect) == T_SelectStmt) {
                auto join = logical_plan::make_node_join(resource_, semi_anti_type);
                join->set_lateral(true);
                join->append_child(agg);

                const std::size_t saved_subq = plan->sub_queries.size();

                auto* prev_outer = lateral_outer_names_;
                auto* prev_join = lateral_join_;
                auto* prev_plan = lateral_plan_;
                auto prev_map = std::move(lateral_correlation_map_);
                lateral_correlation_map_.clear();
                // Must not steal this level's pending internal aggregates even if this build is discarded.
                auto prev_pending = std::move(pending_internal_aggs_);
                pending_internal_aggs_.clear();
                lateral_outer_names_ = &names;
                lateral_join_ = join.get();
                lateral_plan_ = plan;
                auto body_res = transform_select(*pg_ptr_cast<SelectStmt>(exists_sub->subselect), plan);
                lateral_outer_names_ = prev_outer;
                lateral_join_ = prev_join;
                lateral_plan_ = prev_plan;
                lateral_correlation_map_ = std::move(prev_map);
                pending_internal_aggs_ = std::move(prev_pending);
                if (body_res.has_error()) {
                    return body_res.error();
                }
                auto body = std::move(body_res.value());

                // A body that already appended sub-queries keeps the lateral join too (avoids a duplicate).
                // An EXISTS keeps the join so validation can bind bare outer column references.
                const bool correlated = !join->correlations().empty();
                if (correlated || plan->sub_queries.size() != saved_subq || exists_sub != nullptr) {
                    // (exists_sub passed the column-equality gate above.)
                    auto inner_agg = logical_plan::make_node_aggregate(resource_, qualified_name_t{});
                    inner_agg->append_child(std::move(body));
                    join->append_child(inner_agg);
                    // ON = all_true: the inner sub-plan already filters, so any inner row is a match.
                    join->append_expression(make_compare_expression(resource_, compare_type::all_true));
                    auto container = logical_plan::make_node_aggregate(resource_, qualified_name_t{});
                    container->append_child(join);
                    agg = container;
                } else {
                    // Flattens the reused body like transform_sublink_expr's EXISTS_SUBLINK arm.
                    auto param_true = plan->parameters->add_parameter(vector::make_scalar(resource_, true),
                                                                      vector::parameter_kind::literal);
                    auto param_exists = plan->parameters->add_parameter(
                        vector::make_null(resource_, sub_query_placeholder(EXISTS_SUBLINK)),
                        vector::parameter_kind::execution);
                    plan->sub_query_results.push_back({&vector::compact_to_bool_value, param_exists});
                    if (body && body->type() == logical_plan::node_type::aggregate_t) {
                        const auto* body_agg = static_cast<const logical_plan::node_aggregate_t*>(body.get());
                        register_written_table(*body_agg);
                    }
                    plan->sub_queries.emplace_back(std::move(body));
                    auto exists_eq = make_compare_expression(resource_, compare_type::eq, param_true, param_exists);
                    exists_eq->make_unfoldable();
                    expression_ptr where_expr = exists_eq;
                    if (semi_anti_type == logical_plan::join_type::anti) {
                        auto not_expr = make_compare_union_expression(resource_, compare_type::union_not);
                        not_expr->append_child(std::move(exists_eq));
                        where_expr = std::move(not_expr);
                    }
                    agg->append_child(logical_plan::make_node_match(resource_, agg->target(), std::move(where_expr)));
                }
                where_consumed_by_semi_anti = node.whereClause == nullptr;
            }
        }

        logical_plan::node_aggregate_t* scalar_wrapper = nullptr;
        // Speculative LATERAL LEFT join for a bare-correlated scalar subquery in WHERE (one per statement).
        if (node.whereClause && !where_consumed_by_semi_anti && agg && lateral_join_ == nullptr) {
            const auto scalar_gate = [body_holds_column_equality](const SelectStmt* body) {
                // Only bodies holding a column equality can be bare-correlated; others stay on InitPlan.
                return body != nullptr && body->op == SETOP_NONE && body->whereClause != nullptr &&
                       body->withClause == nullptr && body->havingClause == nullptr && body->limitCount == nullptr &&
                       body->limitOffset == nullptr && is_empty_list(body->groupClause) &&
                       is_empty_list(body->distinctClause) && !is_empty_list(body->targetList) &&
                       body->targetList->lst.size() == 1 && body_holds_column_equality(body);
            };
            const std::function<bool(Node*)> rewrite_scalar = [&](Node* clause) -> bool {
                if (clause == nullptr || nodeTag(clause) != T_A_Expr) {
                    return false;
                }
                auto* ae = pg_ptr_cast<A_Expr>(clause);
                if (ae->kind == AEXPR_AND) {
                    return rewrite_scalar(ae->lexpr) || rewrite_scalar(ae->rexpr);
                }
                if (ae->kind != AEXPR_OP || ae->name == nullptr || ae->name->lst.size() != 1) {
                    return false;
                }
                const std::string_view op = strVal(ae->name->lst.front().data);
                if (op != "=" && op != "<>" && op != "<" && op != ">" && op != "<=" && op != ">=") {
                    return false;
                }
                for (Node** side : {&ae->lexpr, &ae->rexpr}) {
                    if (*side == nullptr || nodeTag(*side) != T_SubLink) {
                        continue;
                    }
                    auto* link = pg_ptr_cast<SubLink>(*side);
                    if (link->subLinkType != EXPR_SUBLINK || link->subselect == nullptr ||
                        nodeTag(link->subselect) != T_SelectStmt ||
                        !scalar_gate(pg_ptr_cast<SelectStmt>(link->subselect))) {
                        continue;
                    }
                    auto* body_stmt = pg_ptr_cast<SelectStmt>(link->subselect);
                    auto* name_copy = static_cast<char*>(nodes_arena.allocate(sizeof("__scalar_value"), alignof(char)));
                    std::memcpy(name_copy, "__scalar_value", sizeof("__scalar_value"));
                    auto* value_target = pg_ptr_cast<ResTarget>(body_stmt->targetList->lst.front().data);
                    value_target->name = name_copy;
                    // Keep constant factors (e.g. 0.2 * AVG(x)) outside the body so the body stays a plain aggregate.
                    auto* ref = makeNode(&nodes_arena, ColumnRef);
                    ref->fields = list_make1(&nodes_arena, makeString(&nodes_arena, name_copy));
                    ref->location = -1;
                    Node* replacement = pg_ptr_cast<Node>(ref);
                    if (value_target->val != nullptr && nodeTag(value_target->val) == T_A_Expr) {
                        auto* factored = pg_ptr_cast<A_Expr>(value_target->val);
                        const bool times = factored->name != nullptr && factored->name->lst.size() == 1 &&
                                           std::string_view{strVal(factored->name->lst.front().data)} == "*";
                        if (factored->kind == AEXPR_OP && times) {
                            const auto is_aggregate_call = [](Node* node) {
                                if (node == nullptr || nodeTag(node) != T_FuncCall) {
                                    return false;
                                }
                                auto* call = pg_ptr_cast<FuncCall>(node);
                                if (is_empty_list(call->funcname)) {
                                    return false;
                                }
                                const std::string_view name = strVal(call->funcname->lst.back().data);
                                return call->agg_star || name == "count" || name == "sum" || name == "min" ||
                                       name == "max" || name == "avg";
                            };
                            if (factored->lexpr != nullptr && nodeTag(factored->lexpr) == T_A_Const &&
                                is_aggregate_call(factored->rexpr)) {
                                value_target->val = factored->rexpr;
                                auto* scaled = makeNode(&nodes_arena, A_Expr);
                                scaled->kind = AEXPR_OP;
                                scaled->name =
                                    list_make1(&nodes_arena,
                                               makeString(&nodes_arena, strVal(factored->name->lst.front().data)));
                                scaled->lexpr = factored->lexpr;
                                scaled->rexpr = pg_ptr_cast<Node>(ref);
                                scaled->location = -1;
                                replacement = pg_ptr_cast<Node>(scaled);
                            } else if (factored->rexpr != nullptr && nodeTag(factored->rexpr) == T_A_Const &&
                                       is_aggregate_call(factored->lexpr)) {
                                value_target->val = factored->lexpr;
                                auto* scaled = makeNode(&nodes_arena, A_Expr);
                                scaled->kind = AEXPR_OP;
                                scaled->name =
                                    list_make1(&nodes_arena,
                                               makeString(&nodes_arena, strVal(factored->name->lst.front().data)));
                                scaled->lexpr = pg_ptr_cast<Node>(ref);
                                scaled->rexpr = factored->rexpr;
                                scaled->location = -1;
                                replacement = pg_ptr_cast<Node>(scaled);
                            }
                        }
                    }
                    auto join = logical_plan::make_node_join(resource_, logical_plan::join_type::left);
                    join->set_lateral(true);
                    join->append_child(agg);
                    const std::size_t saved_subq = plan->sub_queries.size();
                    auto* prev_outer = lateral_outer_names_;
                    auto* prev_join = lateral_join_;
                    auto* prev_plan = lateral_plan_;
                    auto prev_map = std::move(lateral_correlation_map_);
                    lateral_correlation_map_.clear();
                    auto prev_pending = std::move(pending_internal_aggs_);
                    pending_internal_aggs_.clear();
                    lateral_outer_names_ = &names;
                    lateral_join_ = join.get();
                    lateral_plan_ = plan;
                    auto body_res = transform_select(*body_stmt, plan);
                    lateral_outer_names_ = prev_outer;
                    lateral_join_ = prev_join;
                    lateral_plan_ = prev_plan;
                    lateral_correlation_map_ = std::move(prev_map);
                    pending_internal_aggs_ = std::move(prev_pending);
                    if (body_res.has_error()) {
                        return false;
                    }
                    if (!join->correlations().empty() || plan->sub_queries.size() != saved_subq) {
                        return false; // a path this narrow rewrite does not own
                    }
                    auto inner_agg = logical_plan::make_node_aggregate(resource_, qualified_name_t{});
                    inner_agg->append_child(std::move(body_res.value()));
                    // Tag inner side with its own source element so outer namesakes cannot capture it.
                    number_source_element(*inner_agg);
                    join->append_child(std::move(inner_agg));
                    join->append_expression(make_compare_expression(resource_, compare_type::all_true));
                    // Project outer columns + scalar value so upstream clauses never see service columns.
                    const auto outer_element = number_source_element(*agg);
                    auto projection = logical_plan::make_node_select(resource_);
                    auto star = expressions::make_scalar_expression(resource_,
                                                                    expressions::scalar_type::star_expand,
                                                                    expressions::key_t{resource_});
                    star->key().storage().push_back(std::pmr::string{"__scalar_outer", resource_});
                    star->key().set_source_element(outer_element);
                    projection->append_expression(std::move(star));
                    auto wrapper = logical_plan::make_node_aggregate(resource_, qualified_name_t{});
                    // Keep join as child[0] and projection after it so filter pushdown finds the join.
                    wrapper->append_child(std::move(join));
                    wrapper->append_child(std::move(projection));
                    scalar_wrapper = wrapper.get();
                    auto container = logical_plan::make_node_aggregate(resource_, qualified_name_t{});
                    container->append_child(std::move(wrapper));
                    agg = container;
                    *side = replacement;
                    return true;
                }
                return false;
            };
            if (!rewrite_scalar(node.whereClause)) {
                // nothing laid: the predicate keeps its ordinary path below.
            }
        }

        if (node.whereClause && !where_consumed_by_semi_anti) {
            VALUE_OR_RETURN(auto expr_res, transform_predicate(node.whereClause, names, plan));
            expression_ptr expr = std::move(expr_res);
            if (expr) {
                auto& match_owner = scalar_wrapper != nullptr && agg->children().size() == 1
                                        ? *static_cast<logical_plan::node_aggregate_t*>(agg->children().front().get())
                                        : *agg;
                match_owner.append_child(logical_plan::make_node_match(resource_, match_owner.target(), expr));
            }
        }

        if (window_node) {
            for (const auto& expression : select_node->expressions()) {
                if (expression->group() == expression_group::scalar &&
                    static_cast<const scalar_expression_t*>(expression.get())->type() == scalar_type::star_expand) {
                    return core::error_t(
                        core::error_code_t::unimplemented_yet,
                        std::pmr::string{"SELECT * with a window function is not supported yet", resource_});
                }
            }
            if ((node.groupClause && !node.groupClause->lst.empty()) || node.havingClause ||
                (node.distinctClause && !node.distinctClause->lst.empty()) || !aggregate_input_order_.empty()) {
                return core::error_t(core::error_code_t::unimplemented_yet,
                                     std::pmr::string{"window functions with GROUP BY, HAVING, DISTINCT or an "
                                                      "aggregate ORDER BY are not supported yet",
                                                      resource_});
            }
            auto outer = logical_plan::make_node_aggregate(resource_, qualified_name_t{});
            window_node->append_child(agg);
            outer->append_child(window_node);
            outer->append_child(select_node);
            if (node.sortClause && !node.sortClause->lst.empty()) {
                std::vector<expression_ptr> sort_exprs;
                sort_exprs.reserve(node.sortClause->lst.size());
                for (auto sort_it : node.sortClause->lst) {
                    auto sortby = pg_ptr_cast<SortBy>(sort_it.data);
                    const bool is_desc = sortby->sortby_dir == SORTBY_DESC;
                    const auto order = is_desc ? sort_order::desc : sort_order::asc;
                    const auto nulls = map_sortby_nulls(sortby->sortby_nulls);
                    Node* sort_node = strip_unary_plus(sortby->node);
                    if (!sort_node) {
                        return core::error_t(core::error_code_t::sql_parse_error,
                                             std::pmr::string{"ORDER BY operator is missing its operand", resource_});
                    }
                    if (nodeTag(sort_node) == T_A_Const && pg_ptr_cast<A_Const>(sort_node)->val.type == T_Integer) {
                        VALUE_OR_RETURN(
                            auto positional,
                            positional_sort_key(intVal(&pg_ptr_cast<A_Const>(sort_node)->val), order, nulls));
                        sort_exprs.emplace_back(std::move(positional));
                        continue;
                    }
                    if (nodeTag(sort_node) == T_ColumnRef) {
                        auto* col_ref = pg_ptr_cast<ColumnRef>(sort_node);
                        if (col_ref->fields->lst.size() == 1 && nodeTag(col_ref->fields->lst.back().data) == T_String &&
                            window_alias == strVal(col_ref->fields->lst.back().data)) {
                            sort_exprs.emplace_back(make_sort_expression(resource_,
                                                                         expressions::key_t{resource_, window_output},
                                                                         order,
                                                                         nulls));
                            continue;
                        }
                    }
                    logical_plan::node_ptr sort_scope = select_node;
                    VALUE_OR_RETURN(auto operand, resolve_select_operand(sort_node, names, plan, sort_scope));
                    if (!std::holds_alternative<expressions::key_t>(operand)) {
                        operand = param_storage{as_expression(std::move(operand))};
                    }
                    sort_exprs.emplace_back(make_sort_expression(resource_, operand, order, nulls));
                }
                outer->append_child(logical_plan::make_node_sort(resource_, sort_exprs));
            }
            VALUE_OR_RETURN(auto limit_node, build_limit_node(node.limitCount, node.limitOffset, plan));
            if (limit_node) {
                outer->append_child(std::move(limit_node));
            }
            return outer;
        }

        bool has_group_by = node.groupClause && !node.groupClause->lst.empty();

        // The grouping keys that compute something, in declaration order.
        std::pmr::vector<expression_ptr> computed_group_keys{resource_};

        if (has_group_by) {
            // TODO: check GROUP BY & SELECT field correctness: every non-agg, non-const field must be in GROUP BY.
            for (auto field : node.groupClause->lst) {
                // Unary plus is the identity, exactly as in ORDER BY.
                Node* key_node = strip_unary_plus(pg_ptr_cast<Node>(field.data));
                if (!key_node) {
                    return core::error_t(core::error_code_t::sql_parse_error,
                                         std::pmr::string{"GROUP BY operator is missing its operand", resource_});
                }
                // `GROUP BY <n>` groups by the n-th output expression instead of computing n.
                if (nodeTag(key_node) == T_A_Const && pg_ptr_cast<A_Const>(key_node)->val.type == T_Integer) {
                    const int64_t position = intVal(&pg_ptr_cast<A_Const>(key_node)->val);
                    ResTarget* target = positional_target(node.targetList, position);
                    if (target == nullptr) {
                        return core::error_t(
                            core::error_code_t::sql_parse_error,
                            std::pmr::string{"GROUP BY position " + std::to_string(position) + " is not in select list",
                                             resource_});
                    }
                    key_node = strip_unary_plus(target->val);
                    if (!key_node) {
                        return core::error_t(core::error_code_t::sql_parse_error,
                                             std::pmr::string{"GROUP BY operator is missing its operand", resource_});
                    }
                }
                // Everything else is an ordinary expression
                logical_plan::node_ptr key_scope = group;
                VALUE_OR_RETURN(auto operand, resolve_select_operand(key_node, names, plan, key_scope));
                if (std::holds_alternative<expressions::key_t>(operand)) {
                    group->append_expression(make_scalar_expression(resource_,
                                                                    scalar_type::group_field,
                                                                    std::get<expressions::key_t>(std::move(operand))));
                    continue;
                }
                // The marker's own name is how a hidden HAVING / ORDER BY output addresses the
                // key; it is deliberately NOT put on the operand, whose identity is what a
                // projected copy of the same expression is matched against.
                auto marker =
                    make_scalar_expression(resource_,
                                           scalar_type::group_field,
                                           expressions::key_t{resource_, group_key_alias(computed_group_keys.size())});
                auto key_expr = as_expression(std::move(operand));
                computed_group_keys.push_back(key_expr);
                marker->append_param(param_storage{std::move(key_expr)});
                group->append_expression(std::move(marker));
            }
        }

        // The parser can't tell a function from an aggregate, so both are routed into the group first.
        if (has_non_star) {
            for (auto& expr : select_node->expressions()) {
                group->append_expression(expr);
            }
            select_node->expressions().clear();
            group->internal_aggregate_count = 0;
        } else if (has_group_by) {
            // Snapshot the size first — the loop appends to the vector it reads.
            const size_t key_count = group->expressions().size();
            for (size_t i = 0; i < key_count; i++) {
                const auto& key_expr = group->expressions()[i];
                if (key_expr->group() != expression_group::scalar) {
                    continue;
                }
                const auto* key_scalar = static_cast<const scalar_expression_t*>(key_expr.get());
                if (key_scalar->type() != scalar_type::group_field) {
                    continue;
                }
                if (!key_scalar->params().empty()) {
                    // A computed key names no column of the table, so `*` cannot project it
                    continue;
                }
                group->append_expression(make_scalar_expression(resource_, scalar_type::get_field, key_scalar->key()));
            }
        }
        pending_internal_aggs_.clear();

        // HAVING is transformed after aggregates are routed to the group, so resolve_having_operand can
        // reuse them; snapshot the size first to tell its hidden __having_<fn>_<n> columns apart.
        size_t visible_group_count = group->expressions().size();
        expression_ptr having_expr;
        if (node.havingClause) {
            VALUE_OR_RETURN(having_expr,
                            transform_having_expr(node.havingClause, names, plan, group, &computed_group_keys));
        }
        size_t hidden_having_count = group->expressions().size() - visible_group_count;

        // A HAVING clause makes the query grouped (implicit GROUP BY ()) even with an empty group.
        if (!group->expressions().empty() || having_expr) {
            agg->append_child(group);
            if (having_expr) {
                agg->append_child(logical_plan::make_node_having(resource_, having_expr));
            }
        }

        if (node.distinctClause && !node.distinctClause->lst.empty()) {
            agg->set_distinct(true);
            // Plain DISTINCT is the grammar sentinel list_make1(resource, NIL) — a single element that
            // is the NIL List node (nodeTag == T_List); DISTINCT ON carries real ON expression nodes instead.
            if (nodeTag(node.distinctClause->lst.front().data) != T_List) {
                std::pmr::vector<expressions::key_t> on_keys(resource_);
                for (auto on_it : node.distinctClause->lst) {
                    if (nodeTag(on_it.data) == T_ColumnRef) {
                        VALUE_OR_RETURN(auto key,
                                        columnref_to_field(resource_,
                                                           pg_ptr_cast<ColumnRef>(on_it.data),
                                                           names,
                                                           &catalog_resolves_));
                        on_keys.emplace_back(std::move(key.field));
                    } else if (nodeTag(on_it.data) == T_A_Indirection) {
                        VALUE_OR_RETURN(auto res,
                                        indirection_to_field(resource_,
                                                             pg_ptr_cast<A_Indirection>(on_it.data),
                                                             names,
                                                             &catalog_resolves_));
                        on_keys.emplace_back(std::move(res.field));
                    } else {
                        return core::error_t(
                            core::error_code_t::unimplemented_yet,
                            std::pmr::string{"DISTINCT ON supports only plain column references", resource_});
                    }
                }
                // PostgreSQL: DISTINCT ON keys must lead ORDER BY when present, else first row per key wins.
                if (node.sortClause && !node.sortClause->lst.empty()) {
                    std::pmr::vector<std::pmr::string> lead_sort_names(resource_);
                    for (auto sort_it : node.sortClause->lst) {
                        auto* sortby = pg_ptr_cast<SortBy>(sort_it.data);
                        if (nodeTag(sortby->node) == T_ColumnRef) {
                            VALUE_OR_RETURN(auto key,
                                            columnref_to_field(resource_,
                                                               pg_ptr_cast<ColumnRef>(sortby->node),
                                                               names,
                                                               &catalog_resolves_));
                            lead_sort_names.emplace_back(key.field.as_pmr_string());
                        } else if (nodeTag(sortby->node) == T_A_Indirection) {
                            VALUE_OR_RETURN(auto res,
                                            indirection_to_field(resource_,
                                                                 pg_ptr_cast<A_Indirection>(sortby->node),
                                                                 names,
                                                                 &catalog_resolves_));
                            lead_sort_names.emplace_back(res.field.as_pmr_string());
                        } else {
                            lead_sort_names
                                .emplace_back(); // empty sentinel: a non-column sort key can't match an ON key
                        }
                    }
                    for (size_t i = 0; i < on_keys.size(); ++i) {
                        if (i >= lead_sort_names.size() || lead_sort_names[i] != on_keys[i].as_pmr_string()) {
                            return core::error_t(
                                core::error_code_t::sql_parse_error,
                                std::pmr::string{
                                    "SELECT DISTINCT ON expressions must match initial ORDER BY expressions",
                                    resource_});
                        }
                    }
                }
                agg->set_distinct_on_keys(std::move(on_keys));
            }
        }

        if (node.sortClause && !node.sortClause->lst.empty()) {
            std::vector<expression_ptr> sort_exprs;
            sort_exprs.reserve(node.sortClause->lst.size());
            for (auto sort_it : node.sortClause->lst) {
                auto sortby = pg_ptr_cast<SortBy>(sort_it.data);
                bool is_desc = sortby->sortby_dir == SORTBY_DESC;
                auto null_ord = map_sortby_nulls(sortby->sortby_nulls);
                // Unary plus is stripped before dispatch (`+v` sorts as v, `+2` as the positional constant).
                Node* sort_node = strip_unary_plus(sortby->node);
                if (!sort_node) {
                    return core::error_t(core::error_code_t::sql_parse_error,
                                         std::pmr::string{"ORDER BY operator is missing its operand", resource_});
                }
                const auto order = is_desc ? sort_order::desc : sort_order::asc;
                if (nodeTag(sort_node) == T_A_Const && pg_ptr_cast<A_Const>(sort_node)->val.type == T_Integer) {
                    VALUE_OR_RETURN(
                        auto positional,
                        positional_sort_key(intVal(&pg_ptr_cast<A_Const>(sort_node)->val), order, null_ord));
                    sort_exprs.emplace_back(std::move(positional));
                    continue;
                }
                logical_plan::node_ptr sort_scope = group;
                VALUE_OR_RETURN(auto operand,
                                resolve_select_operand(sort_node, names, plan, sort_scope, &computed_group_keys));
                if (!std::holds_alternative<expressions::key_t>(operand)) {
                    operand = param_storage{as_expression(std::move(operand))};
                }
                sort_exprs.emplace_back(make_sort_expression(resource_, operand, order, null_ord));
            }
            agg->append_child(logical_plan::make_node_sort(resource_, sort_exprs));
        }

        if (having_expr && !has_group_by) {
            for (const auto& ge : group->expressions()) {
                if (ge->group() == expression_group::scalar &&
                    static_cast<const scalar_expression_t*>(ge.get())->type() == scalar_type::get_field) {
                    return core::error_t(core::error_code_t::sql_parse_error,
                                         std::pmr::string{"column must appear in a GROUP BY clause or be "
                                                          "used in an aggregate function",
                                                          resource_});
                }
            }
        }
        if (!has_non_star && hidden_having_count > 0 && visible_group_count == 0) {
            // PostgreSQL and default-mode MySQL both error here rather than return the base rows.
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{"column must appear in a GROUP BY clause or be used in "
                                                  "an aggregate function",
                                                  resource_});
        }
        // ORDER BY is transformed after HAVING and can hoist a grouping key of its own, so what
        // the group grew by is only settled here.
        const size_t hidden_group_count = group->expressions().size() - visible_group_count;
        if (hidden_group_count > 0) {
            // Only the visible_group_count columns are re-added; hidden_count stays 0
            // (>0 makes the validator drop the __having_* column the HAVING match resolves against).
            select_node->expressions().clear();
            size_t output_ordinal = 0;
            for (size_t i = 0; i < visible_group_count; ++i) {
                const auto& ge = group->expressions()[i];
                if (ge->group() == expression_group::scalar &&
                    static_cast<const scalar_expression_t*>(ge.get())->type() == scalar_type::group_field) {
                    continue;
                }
                // Addressed by ORDINAL
                expressions::key_t column = ge->key();
                std::pmr::vector<size_t> path{resource_};
                path.push_back(output_ordinal);
                column.set_path(std::move(path));
                select_node->append_expression(make_scalar_expression(resource_, scalar_type::get_field, column));
                output_ordinal++;
            }
        }
        sort_aggregate_input(*agg);
        // TODO: do we even need it anymore?
        if (has_non_star || hidden_group_count > 0) {
            agg->append_child(select_node);
        }

        VALUE_OR_RETURN(auto limit_node, build_limit_node(node.limitCount, node.limitOffset, plan));
        if (limit_node) {
            agg->append_child(std::move(limit_node));
        }
        return agg;
    }
} // namespace components::sql::transform
