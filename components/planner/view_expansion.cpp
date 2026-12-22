#include "view_expansion.hpp"

#include <components/catalog/catalog_codes.hpp>
#include <components/catalog/catalog_oids.hpp>
#include <components/expressions/compare_expression.hpp>
#include <components/expressions/remap_parameter_ids.hpp>
#include <components/expressions/scalar_expression.hpp>
#include <components/logical_plan/node_delete.hpp>
#include <components/logical_plan/node_insert.hpp>
#include <components/logical_plan/node_join.hpp>
#include <components/logical_plan/node_select.hpp>
#include <components/logical_plan/node_update.hpp>
#include <components/sql/parser/parser.h>
#include <components/sql/transformer/transformer.hpp>
#include <components/sql/transformer/utils.hpp>
#include <components/vector/vector_builders.hpp>
#include <core/pmr.hpp>

#include <algorithm>
#include <core/tracy/tracy.hpp>
#include <queue>
#include <string>

namespace components::planner {

    namespace {

        using components::logical_plan::node_t;
        using components::logical_plan::node_type;

        core::error_t view_parse_error(std::pmr::memory_resource* resource, const std::string& what) {
            return core::error_t(core::error_code_t::sql_parse_error, std::pmr::string{what, resource});
        }

        bool writes_a_table(const node_t* n) {
            return n->type() == node_type::insert_t || n->type() == node_type::update_t ||
                   n->type() == node_type::delete_t;
        }

        // Does this resolved entry describe a plain view with a body we can re-parse?
        bool is_expandable_view(const logical_plan::resolve_entry_t* entry) {
            return entry != nullptr && entry->table_md.has_value() &&
                   entry->table_md->relkind == components::catalog::relkind::view && !entry->table_md->view_sql.empty();
        }

        // Any correlated (LATERAL) join anywhere in the body. Its correlation ids are
        // reachable only through a const accessor, so they cannot be renumbered.
        bool has_correlated_join(const node_t* n) {
            if (!n) {
                return false;
            }
            if (n->type() == node_type::join_t) {
                const auto* j = static_cast<const logical_plan::node_join_t*>(n);
                if (!j->correlations().empty()) {
                    return true;
                }
            }
            for (const auto& c : n->children()) {
                if (has_correlated_join(c.get())) {
                    return true;
                }
            }
            return false;
        }

        void remap_node_expressions(node_t* n, const expressions::parameter_id_map_t& id_map) {
            if (!n) {
                return;
            }
            for (auto& e : n->expressions()) {
                expressions::remap_parameter_ids(e, id_map);
            }
            for (const auto& c : n->children()) {
                remap_node_expressions(c.get(), id_map);
            }
        }

    } // namespace

    std::pmr::vector<view_reference_t> collect_view_references(std::pmr::memory_resource* resource,
                                                               const logical_plan::catalog_resolves_t& resolves,
                                                               logical_plan::node_t* root) {
        OTB_ZONE_N("view::collect_view_references");
        std::pmr::vector<view_reference_t> out{resource};
        if (!root || !resolves.tables) {
            return out;
        }
        std::queue<node_t*> q;
        q.push(root);
        while (!q.empty()) {
            auto* n = q.front();
            q.pop();
            if (n->type() == node_type::aggregate_t) {
                auto* agg = static_cast<logical_plan::node_aggregate_t*>(n);
                if (!agg->target().collection.t.empty()) {
                    const auto* entry = resolves.table_entry(agg->target());
                    if (is_expandable_view(entry)) {
                        out.push_back(view_reference_t{agg, entry});
                    }
                }
            }
            for (const auto& c : n->children()) {
                if (c) {
                    q.push(c.get());
                }
            }
        }
        return out;
    }

    core::result_wrapper_t<Node*> parse_stored_body(std::pmr::memory_resource* resource,
                                                    std::pmr::memory_resource* arena,
                                                    const std::string& text,
                                                    std::string_view what) {
        auto parse_tree = raw_parser(arena, text.c_str());
        if (parse_tree.has_error()) {
            // No position: it would count characters of the stored body, not of the statement being run.
            return view_parse_error(resource, parse_tree.error().what.c_str());
        }
        List* statements = parse_tree.value();
        // parser.h's list is never null (a `!statements` test proves nothing) but may be EMPTY or hold several
        // statements; linitial() alone would read past the end of an empty list, or silently drop every
        // statement after the first — so both counts are checked before it's called.
        if (list_length(statements) == 0) {
            return view_parse_error(resource, "the " + std::string{what} + " parsed into no statement");
        }
        if (list_length(statements) > 1) {
            return view_parse_error(resource,
                                    "the " + std::string{what} + " parsed into " +
                                        std::to_string(list_length(statements)) +
                                        " statements; exactly one is expected");
        }
        void* parse_cell = linitial(statements);
        if (!parse_cell) {
            return view_parse_error(resource, "the " + std::string{what} + " parsed into an empty statement");
        }
        return &components::sql::transform::pg_cell_to_node_cast(parse_cell);
    }

    core::result_wrapper_t<view_body_t> expand_view_body(std::pmr::memory_resource* resource,
                                                         const core::body_sql_t& view_sql) {
        OTB_ZONE_N("view::expand_view_body");
        core::pmr::arena_resource_t parser_arena(resource);
        auto statement = parse_stored_body(resource, &parser_arena, view_sql.t, "view body");
        if (statement.has_error()) {
            return statement.error();
        }
        components::sql::transform::transformer local_transformer(resource, view_sql.t.c_str());
        auto parsed = local_transformer.transform(*statement.value()).finalize();
        if (parsed.has_error()) {
            // error_on, not a bare copy: error_t's copy assignment rebuilds the message via std::pmr::string's
            // copy ctor, which doesn't propagate the allocator, landing it on the process default (see
            // error_t's own assignment operators).
            return core::error_on(resource, parsed.error());
        }
        // Taking only the last of several flattened plans (a sub-query in the view) would drop the
        // sub_query_results binding ids it carries in the OUTER plan's parameter space — refuse instead.
        if (parsed.value().sub_queries.size() > 1) {
            return view_parse_error(resource, "a view body containing a sub-query is not supported yet");
        }
        return view_body_t{std::move(parsed.value().sub_queries.back()),
                           std::move(parsed.value().parameters),
                           std::move(parsed.value().catalog_resolves)};
    }

    core::result_wrapper_t<view_body_t> bind_view_body(std::pmr::memory_resource* resource,
                                                       const logical_plan::resolved_table_metadata_t& view) {
        OTB_ZONE_N("view::bind_view_body");
        auto body = expand_view_body(resource, core::body_sql_t{view.view_sql});
        if (body.has_error()) {
            return body;
        }
        RETURN_IF_ERROR(pin_view_body_names(resource, body.value().resolves, view));
        return body;
    }

    core::error_t splice_view_body(logical_plan::node_aggregate_t* ref, logical_plan::node_ptr body) {
        OTB_ZONE_N("view::splice_view_body");
        if (!ref) {
            return core::error_t::no_error();
        }
        if (!body) {
            return view_parse_error(ref->resource(), "view body lowered to an empty plan");
        }
        if (has_correlated_join(body.get())) {
            return view_parse_error(ref->resource(),
                                    "a view body containing a correlated (LATERAL) join is not supported yet");
        }
        // The name the outer query addresses the body's columns by: the alias if the
        // reference was aliased (`FROM v AS x`), otherwise the view's own name.
        const std::string& visible = ref->result_alias().empty() ? ref->target().collection.t : ref->result_alias();
        body->set_result_alias(visible);
        // Position 0 — the source slot. See the header for why appending is wrong.
        ref->children().insert(ref->children().begin(), std::move(body));
        ref->clear_source_identity();
        return core::error_t::no_error();
    }

    core::error_t reject_view_dml_target(const logical_plan::catalog_resolves_t& resolves,
                                         const logical_plan::node_t* root) {
        if (!root || !resolves.tables) {
            return core::error_t::no_error();
        }
        std::queue<const node_t*> q;
        q.push(root);
        while (!q.empty()) {
            const auto* n = q.front();
            q.pop();
            const auto& target = n->target();
            if (writes_a_table(n) && !target.collection.t.empty()) {
                const auto* entry = resolves.table_entry(target);
                if (entry != nullptr && entry->table_md.has_value() &&
                    entry->table_md->relkind == components::catalog::relkind::view) {
                    // A pg_catalog view is a system catalog, refused as the validator refuses one.
                    if (components::catalog::in_system_schema(entry->table_md->namespace_oid)) {
                        return view_parse_error(n->resource(),
                                                "cannot modify system catalog \"" + target.collection.t + "\"");
                    }
                    return view_parse_error(n->resource(),
                                            "cannot INSERT / UPDATE / DELETE through view \"" + target.collection.t +
                                                "\"");
                }
            }
            for (const auto& c : n->children()) {
                if (c) {
                    q.push(c.get());
                }
            }
        }
        return core::error_t::no_error();
    }

    core::error_t view_stale_error(std::pmr::memory_resource* resource, std::string_view view, std::string_view why) {
        std::pmr::string msg{"view \"", resource};
        msg.append(view);
        msg.append("\" is stale: ");
        msg.append(why);
        msg.append("; recreate the view");
        return core::error_t(core::error_code_t::undefined_object, std::move(msg));
    }

    namespace {
        bool contains_star(const node_t* n) {
            if (!n) {
                return false;
            }
            if (n->type() == node_type::select_t) {
                for (const auto& e : n->expressions()) {
                    if (e && e->group() == expressions::expression_group::scalar &&
                        static_cast<const expressions::scalar_expression_t*>(e.get())->type() ==
                            expressions::scalar_type::star_expand) {
                        return true;
                    }
                }
            }
            for (const auto& c : n->children()) {
                if (contains_star(c.get())) {
                    return true;
                }
            }
            return false;
        }

        // The transformer drops a bare `SELECT *` projection: the aggregate then answers every source column.
        bool passes_every_column(const node_t* n) {
            if (!n) {
                return false;
            }
            if (n->type() == node_type::union_t) {
                return std::any_of(n->children().begin(), n->children().end(), [](const auto& c) {
                    return passes_every_column(c.get());
                });
            }
            if (n->type() != node_type::aggregate_t) {
                return false;
            }
            return std::none_of(n->children().begin(), n->children().end(), [](const auto& c) {
                return c && ((c->type() == node_type::select_t && !c->expressions().empty()) ||
                             c->type() == node_type::group_t);
            });
        }
    } // namespace

    core::error_t pin_view_body_names(std::pmr::memory_resource* resource,
                                      logical_plan::catalog_resolves_t& body_resolves,
                                      const logical_plan::resolved_table_metadata_t& view) {
        if (!body_resolves.tables) {
            return core::error_t::no_error();
        }
        for (auto& entry : body_resolves.tables->entries()) {
            const auto binding =
                std::find_if(view.view_bindings.begin(), view.view_bindings.end(), [&entry](const auto& b) {
                    return b.refkind == components::catalog::view_refkind::relation &&
                           b.connection == entry.written.connection && b.dbname == entry.written.database &&
                           b.schema == entry.written.schema && b.relname == entry.written.collection;
                });
            if (binding == view.view_bindings.end()) {
                return view_stale_error(resource,
                                        view.name.t,
                                        "its body names \"" + entry.written.to_string() +
                                            "\", which was not bound when the view was created");
            }
            entry.pin.kind = logical_plan::view_pin_t::kind_t::relation;
            entry.pin.oid = binding->refobjid;
            entry.pin.view = core::viewname_t{view.name.t};
        }
        return core::error_t::no_error();
    }

    core::error_t merge_view_body_resolves(std::pmr::memory_resource* resource,
                                           logical_plan::catalog_resolves_t& dest,
                                           logical_plan::catalog_resolves_t& body_resolves) {
        using logical_plan::resolve_kind;
        using pin_kind = logical_plan::view_pin_t::kind_t;
        for (const auto& [kind, slot] : {std::pair{resolve_kind::database, &body_resolves.database},
                                         std::pair{resolve_kind::namespace_, &body_resolves.namespaces},
                                         std::pair{resolve_kind::table, &body_resolves.tables},
                                         std::pair{resolve_kind::type, &body_resolves.types},
                                         std::pair{resolve_kind::constraint, &body_resolves.constraints},
                                         std::pair{resolve_kind::type_names, &body_resolves.type_names}}) {
            if (!*slot || (*slot)->empty()) {
                continue;
            }
            auto& target = dest.ensure(resource, kind);
            for (auto& entry : (*slot)->entries()) {
                const auto pin = entry.pin;
                const auto written = entry.written.to_string();
                const auto before = target.entries().size();
                const auto index = target.add(std::move(entry));
                if (index == before || kind != resolve_kind::table) {
                    continue;
                }
                auto& existing = target.entries()[index];
                const bool resolved_elsewhere =
                    existing.table_md.has_value() && existing.table_md->table_oid != pin.oid;
                const bool pinned_elsewhere = existing.pin.kind == pin_kind::relation && existing.pin.oid != pin.oid;
                if (pin.kind == pin_kind::relation) {
                    if (resolved_elsewhere || pinned_elsewhere) {
                        return view_stale_error(resource,
                                                pin.view.t,
                                                "\"" + written +
                                                    "\" in this statement no longer names the relation it was bound "
                                                    "to (oid " +
                                                    std::to_string(static_cast<unsigned>(pin.oid)) + ")");
                    }
                    existing.pin = pin;
                }
            }
        }
        return core::error_t::no_error();
    }

    logical_plan::node_ptr project_view_body(std::pmr::memory_resource* resource,
                                             logical_plan::node_ptr body,
                                             const logical_plan::resolved_table_metadata_t& view) {
        OTB_ZONE_N("view::project_view_body");
        if (!contains_star(body.get()) && !passes_every_column(body.get())) {
            return body;
        }
        auto wrapper = logical_plan::make_node_aggregate(resource, qualified_name_t{});
        wrapper->append_child(std::move(body));
        auto select = logical_plan::make_node_select(resource);
        for (const auto& column : view.columns) {
            select->append_expression(
                expressions::make_scalar_expression(resource,
                                                    expressions::scalar_type::get_field,
                                                    expressions::key_t{resource, column.attname}));
        }
        wrapper->append_child(std::move(select));
        return wrapper;
    }

    namespace {
        // The matview the REFRESH found, by the name the catalog has for it.
        qualified_name_t matview_name_of(const logical_plan::resolved_table_metadata_t& matview) {
            return qualified_name_t{matview.database, matview.schema, matview.name};
        }

        // Read again by its oid, never looked up by name.
        void register_matview(std::pmr::memory_resource* resource,
                              logical_plan::catalog_resolves_t& resolves,
                              const logical_plan::resolved_table_metadata_t& matview) {
            logical_plan::resolve_entry_t entry;
            entry.written = matview_name_of(matview);
            entry.relation_oid = matview.table_oid;
            resolves.ensure(resource, logical_plan::resolve_kind::table).add(std::move(entry));
        }
    } // namespace

    core::result_wrapper_t<refresh_matview_plan_t>
    refresh_matview_plan(std::pmr::memory_resource* resource, const logical_plan::resolved_table_metadata_t& matview) {
        OTB_ZONE_N("view::refresh_matview_plan");
        auto bound = bind_view_body(resource, matview);
        if (bound.has_error()) {
            return bound.error();
        }
        auto& body = bound.value();

        auto reference = logical_plan::make_node_aggregate(resource, qualified_name_t{});
        RETURN_IF_ERROR(splice_view_body(reference.get(), project_view_body(resource, std::move(body.plan), matview)));
        const auto target = matview_name_of(matview);
        auto insert = logical_plan::make_node_insert(resource);
        insert->set_target(target);
        insert->append_child(reference);

        logical_plan::execution_plan_t plan{resource,
                                            insert,
                                            body.params ? body.params : logical_plan::make_parameter_node(resource)};
        plan.catalog_resolves = std::move(body.resolves);
        register_matview(resource, plan.catalog_resolves, matview);
        return refresh_matview_plan_t{std::move(plan), std::move(reference)};
    }

    logical_plan::execution_plan_t refresh_matview_delete_plan(std::pmr::memory_resource* resource,
                                                               const logical_plan::resolved_table_metadata_t& matview) {
        const auto target = matview_name_of(matview);
        auto del = logical_plan::make_node_delete(
            resource,
            logical_plan::make_node_match(
                resource,
                target,
                expressions::make_compare_expression(resource, expressions::compare_type::all_true)),
            logical_plan::make_node_limit(resource, logical_plan::limit_t::all()));
        del->set_target(target);
        logical_plan::execution_plan_t plan{resource, std::move(del), logical_plan::make_parameter_node(resource)};
        register_matview(resource, plan.catalog_resolves, matview);
        return plan;
    }

    void renumber_body_parameters(std::pmr::memory_resource* resource,
                                  logical_plan::node_t* body,
                                  const logical_plan::parameter_node_ptr& body_params,
                                  const logical_plan::parameter_node_ptr& out_params) {
        if (!body || !body_params || !out_params) {
            return;
        }
        expressions::parameter_id_map_t id_map{resource};
        const auto& source = body_params->parameters();
        for (size_t index = 0; index < source.size(); ++index) {
            const core::parameter_id_t old_id(static_cast<uint32_t>(index));
            // add_parameter allocates the next free id in the OUTER plan.
            const auto new_id = out_params->add_parameter(
                vector::make_constant_copy(out_params->parameters().resource(), source.at(old_id)),
                source.kind(old_id));
            id_map.emplace(old_id, new_id);
        }
        remap_node_expressions(body, id_map);
    }

} // namespace components::planner
