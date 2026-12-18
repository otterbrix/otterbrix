#include "view_body_text.hpp"

#include <components/logical_plan/node_create_view.hpp>
#include <components/sql/parser/pg_std_list.h>
#include <components/sql/transformer/transformer.hpp>
#include <components/sql/transformer/utils.hpp>
#include <core/pmr.hpp>

#include <cstring>

namespace components::sql::transform {
    namespace {
        char* view_text(std::pmr::memory_resource* arena, std::string_view value) {
            auto* out = static_cast<char*>(arena->allocate(value.size() + 1, alignof(char)));
            std::memcpy(out, value.data(), value.size());
            out[value.size()] = '\0';
            return out;
        }

        std::string quote_ident(std::string_view name) {
            std::string out = "\"";
            for (const char c : name) {
                out += c;
                if (c == '"') {
                    out += '"';
                }
            }
            out += '"';
            return out;
        }

        // Wrap view body as `SELECT * FROM (<body>) AS v (<names>)` so validation and stored SQL match.
        SelectStmt* wrap_with_column_names(std::pmr::memory_resource* arena,
                                           SelectStmt* body,
                                           const std::string& view,
                                           const std::vector<std::string>& names) {
            auto* star = makeNode(arena, ColumnRef);
            star->fields = list_make1(arena, makeNode(arena, A_Star));
            auto* target = makeNode(arena, ResTarget);
            target->val = pg_ptr_cast<Node>(star);
            target->location = -1;
            auto* alias = makeNode(arena, Alias);
            alias->aliasname = view_text(arena, view);
            List* colnames = NIL;
            for (const auto& name : names) {
                colnames = lappend(arena, colnames, makeString(arena, view_text(arena, name)));
            }
            alias->colnames = colnames;
            auto* sub = makeNode(arena, RangeSubselect);
            sub->subquery = pg_ptr_cast<Node>(body);
            sub->alias = alias;
            auto* wrapper = makeNode(arena, SelectStmt);
            wrapper->targetList = list_make1(arena, target);
            wrapper->fromClause = list_make1(arena, sub);
            return wrapper;
        }
    } // namespace

    core::result_wrapper_t<logical_plan::node_ptr>
    transformer::transform_create_view(ViewStmt& node, logical_plan::execution_plan_t* plan) {
        std::vector<std::string> column_names;
        if (node.aliases != nullptr) {
            for (auto cell : node.aliases->lst) {
                column_names.emplace_back(strVal(cell.data));
            }
        }
        if (!node.query || node.query->type != T_SelectStmt) {
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{"CREATE VIEW requires a SELECT body", resource_});
        }
        VALUE_OR_RETURN(auto v,
                        create_view_node(pg_cast<SelectStmt>(*node.query),
                                         node.query_location,
                                         node.query_end_location,
                                         node.view,
                                         false,
                                         node.replace,
                                         plan,
                                         std::move(column_names)));
        register_types(cast_type_names_);
        return v;
    }

    core::result_wrapper_t<logical_plan::node_ptr>
    transformer::create_view_node(SelectStmt& query,
                                  int query_location,
                                  int query_end_location,
                                  RangeVar* name,
                                  bool materialized,
                                  bool replace,
                                  logical_plan::execution_plan_t* plan,
                                  std::vector<std::string> column_names) {
        const std::string noun = materialized ? "materialized view" : "view";
        // Stored verbatim and re-parsed on every read, so it must match exactly what the user wrote.
        VALUE_OR_RETURN(auto body_sql,
                        view_body_text(resource_,
                                       raw_sql_,
                                       query_location,
                                       query_end_location,
                                       materialized ? "CREATE MATERIALIZED VIEW" : "CREATE VIEW"));

        // The body goes through the canonical path, so a broken body is refused here and not on the first read.
        // With a column list that path is the wrapper: the SELECT body keeps its own names inside, the list
        // renames the output, and the arity refusal comes from validate_schema where the width is known.
        auto qn = rangevar_to_qualified_name(name);
        core::pmr::arena_resource_t nodes_arena{resource_};
        SelectStmt* validated = &query;
        std::string stored_sql = body_sql;
        if (!column_names.empty()) {
            validated = wrap_with_column_names(&nodes_arena, &query, qn.collection.t, column_names);
            // The newline keeps a trailing line comment inside the body from swallowing the paren.
            stored_sql = "SELECT * FROM (" + body_sql + "\n) AS " + quote_ident(qn.collection.t) + " (";
            for (size_t index = 0; index < column_names.size(); ++index) {
                if (index != 0) {
                    stored_sql += ", ";
                }
                stored_sql += quote_ident(column_names[index]);
            }
            stored_sql += ")";
        }
        const auto sub_queries_before = plan->sub_queries.size();
        VALUE_OR_RETURN(auto body, transform_select(*validated, plan));
        if (!body) {
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{noun + " body lowered to an empty plan", resource_});
        }
        // Expansion refuses the same shape on every read (view_expansion.cpp); a view nobody can read is not created.
        if (plan->sub_queries.size() != sub_queries_before) {
            return core::error_t(
                core::error_code_t::sql_parse_error,
                std::pmr::string{"a " + noun + " body containing a sub-query is not supported yet", resource_});
        }

        auto v = logical_plan::make_node_create_view(resource_,
                                                     core::viewname_t{qn.collection.t},
                                                     core::query_sql_t{std::move(stored_sql)},
                                                     materialized,
                                                     replace);
        v->append_child(std::move(body));
        register_namespace(set_target(*v, qn, target_slots::schema));
        return logical_plan::node_ptr{std::move(v)};
    }
} // namespace components::sql::transform
