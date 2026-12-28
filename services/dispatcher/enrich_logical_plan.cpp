// Runs after SQL parsing and before physical plan generation, from the resolve idx operator_resolve_*_t populated.

#include "enrich_logical_plan.hpp"

#include "resolve_type.hpp"

#include <core/executor.hpp>
#include <core/tracy/tracy.hpp>

#include <components/catalog/catalog_codes.hpp>
#include <components/catalog/system_table_schemas.hpp>
#include <components/catalog/type_display.hpp>
#include <components/cursor/cursor.hpp>
#include <components/expressions/aggregate_expression.hpp>
#include <components/expressions/cast_expression.hpp>
#include <components/expressions/compare_expression.hpp>
#include <components/expressions/expression_keys.hpp>
#include <components/expressions/function_expression.hpp>
#include <components/expressions/scalar_expression.hpp>
#include <components/logical_plan/node_aggregate.hpp>
#include <components/logical_plan/node_alter_column.hpp>
#include <components/logical_plan/node_alter_table.hpp>
#include <components/logical_plan/node_catalog_resolve.hpp>
#include <components/logical_plan/node_create_collection.hpp>
#include <components/logical_plan/node_create_constraint.hpp>
#include <components/logical_plan/node_create_database.hpp>
#include <components/logical_plan/node_create_index.hpp>
#include <components/logical_plan/node_create_macro.hpp>
#include <components/logical_plan/node_create_schema.hpp>
#include <components/logical_plan/node_create_sequence.hpp>
#include <components/logical_plan/node_create_type.hpp>
#include <components/logical_plan/node_create_view.hpp>
#include <components/logical_plan/node_data.hpp>
#include <components/logical_plan/node_delete.hpp>
#include <components/logical_plan/node_drop.hpp>
#include <components/logical_plan/node_group.hpp>
#include <components/logical_plan/node_having.hpp>
#include <components/logical_plan/node_insert.hpp>
#include <components/logical_plan/node_join.hpp>
#include <components/logical_plan/node_limit.hpp>
#include <components/logical_plan/node_match.hpp>
#include <components/logical_plan/node_refresh_matview.hpp>
#include <components/logical_plan/node_sort.hpp>
#include <components/logical_plan/node_update.hpp>
#include <components/planner/view_expansion.hpp>
#include <components/sql/parser/parser.h>
#include <components/sql/transformer/transformer.hpp>
#include <components/sql/transformer/utils.hpp>
#include <components/vector/vector_builders.hpp>
#include <components/vector/vector_operations.hpp>
#include <services/index/manager_index.hpp>

#include <algorithm>
#include <cassert>
#include <limits>
#include <optional>
#include <queue>
#include <string>
#include <string_view>
#include <unordered_map>

namespace services::dispatcher { namespace {
    using components::logical_plan::catalog_resolves_t;

    // A column's DEFAULT, or a NULL of its type when it has none.
    core::result_wrapper_t<components::vector::vector_t>
    column_default(std::pmr::memory_resource* resource,
                   const components::logical_plan::resolved_column_metadata_t& col) {
        if (col.atthasdefault) {
            return components::catalog::decode_adbin(resource, col.type, col.adbin);
        }
        return components::vector::make_null(resource, col.type);
    }

    // The DEFAULT cells of each written column, with the default of the column it is bound to.
    core::error_t build_insert_written_defaults(components::logical_plan::node_insert_t* node,
                                                const components::logical_plan::resolved_table_metadata_t& md) {
        auto* resource = node->resource();
        components::logical_plan::insert_written_defaults_t written(resource);
        const auto& bindings = node->column_bindings();
        for (const auto& cell : node->default_cells()) {
            if (cell.column >= bindings.size() || bindings[cell.column].target_index >= md.columns.size()) {
                return core::error_t(
                    core::error_code_t::internal_error,
                    std::pmr::string{"INSERT: a VALUES cell written as DEFAULT points outside the INSERT columns",
                                     resource});
            }
            auto entry = std::find_if(written.begin(), written.end(), [&cell](const auto& column) {
                return column.column == cell.column;
            });
            if (entry == written.end()) {
                auto value = column_default(resource, md.columns[bindings[cell.column].target_index]);
                if (value.has_error()) {
                    return value.error();
                }
                written.push_back(
                    components::logical_plan::insert_written_default_t{cell.column,
                                                                       std::pmr::vector<uint64_t>{resource},
                                                                       std::move(value.value())});
                entry = written.end() - 1;
            }
            entry->rows.push_back(cell.row);
        }
        for (auto& column : written) {
            std::sort(column.rows.begin(), column.rows.end());
        }
        node->set_written_defaults(std::move(written));
        return core::error_t::no_error();
    }

    core::error_t build_insert_fill_list(components::logical_plan::node_insert_t* node,
                                         const components::logical_plan::resolved_table_metadata_t& md) {
        OTB_ZONE_N("enrich::build_insert_fill_list");
        auto* resource = node->resource();
        components::logical_plan::insert_fill_list_t fill(resource);
        std::pmr::vector<uint64_t> slots(resource);
        const auto& bindings = node->column_bindings();
        // VALUES rows of no columns (DEFAULT VALUES) write none: every column is omitted.
        const auto* source = node->children().empty() ? nullptr : node->children().front().get();
        const bool writes_no_column =
            source != nullptr && source->type() == components::logical_plan::node_type::data_t &&
            static_cast<const components::logical_plan::node_data_t*>(source)->data_chunk().column_count() == 0;
        // A dynamic-schema table's bindings name source positions, not its columns; the storage
        // fills what such a payload lacks by name (data_table_t::widen_by_name). It declares no defaults: a DEFAULT
        // cell stays NULL.
        if ((bindings.empty() && !writes_no_column) || md.relkind == 'g') {
            node->set_fill_list(std::move(fill));
            node->set_column_slots(std::move(slots));
            return core::error_t::no_error();
        }
        if (auto ec = build_insert_written_defaults(node, md); ec.contains_error()) {
            return ec;
        }
        slots.reserve(md.columns.size());
        for (std::size_t i = 0; i < md.columns.size(); ++i) {
            const auto& col = md.columns[i];
            auto written = std::find_if(bindings.begin(), bindings.end(), [i](const auto& binding) {
                return binding.target_index == i;
            });
            if (written != bindings.end()) {
                slots.push_back(static_cast<uint64_t>(written - bindings.begin()));
                continue;
            }
            slots.push_back(bindings.size() + fill.size());
            auto value = column_default(resource, col);
            if (value.has_error()) {
                return value.error();
            }
            fill.push_back(
                components::logical_plan::insert_fill_column_t{i,
                                                               std::pmr::string{col.attname.c_str(), resource},
                                                               col.type,
                                                               std::move(value.value())});
        }
        node->set_fill_list(std::move(fill));
        node->set_column_slots(std::move(slots));
        return core::error_t::no_error();
    }

    std::vector<std::pair<std::string, uint64_t>>
    collect_array_size_reqs(const components::logical_plan::resolved_table_metadata_t& md) {
        std::vector<std::pair<std::string, uint64_t>> array_reqs;
        for (const auto& col : md.columns) {
            if (col.type.type() == components::types::logical_type::ARRAY && col.attnotnull) {
                const auto size =
                    static_cast<const components::types::array_logical_type_extension*>(col.type.extension())->size();
                array_reqs.emplace_back(col.attname, size);
            }
        }
        return array_reqs;
    }

    [[nodiscard]] core::error_t
    parse_check_predicates(std::pmr::memory_resource* resource,
                           const std::vector<std::pair<std::string, std::string>>& stored,
                           std::vector<std::pair<std::string, components::expressions::expression_ptr>>* predicates,
                           components::logical_plan::parameter_node_ptr* params) {
        OTB_ZONE_N("enrich::parse_check_predicates");
        predicates->clear();
        if (stored.empty()) {
            return core::error_t::no_error();
        }
        *params = components::logical_plan::make_parameter_node(resource);
        components::sql::transform::transformer local(resource);
        for (const auto& [name, text] : stored) {
            auto parsed = local.parse_where_expr(text, *params);
            if (parsed.has_error()) {
                return core::error_t{
                    core::error_code_t::internal_error,
                    std::pmr::string{"stored CHECK constraint \"" + name + "\" no longer parses: " + text, resource}};
            }
            predicates->emplace_back(name, std::move(parsed.value().expr));
        }
        return core::error_t::no_error();
    }

    core::error_t spend_literal_digits(components::logical_plan::node_insert_t* node) {
        OTB_ZONE_N("enrich::spend_literal_digits");
        using components::types::logical_type;
        const auto& digits = node->literal_digits();
        if (digits.empty() || node->column_bindings().empty() || node->children().empty()) {
            return core::error_t::no_error();
        }
        auto* source = node->children().front().get();
        if (source->type() != components::logical_plan::node_type::data_t) {
            return core::error_t::no_error();
        }
        auto* resource = node->resource();
        auto& chunks = static_cast<components::logical_plan::node_data_t*>(source)->chunks();
        std::vector<uint64_t> chunk_start(chunks.size() + 1, 0);
        for (std::size_t i = 0; i < chunks.size(); ++i) {
            chunk_start[i + 1] = chunk_start[i] + chunks[i].size();
        }
        const uint64_t total_rows = chunk_start.back();

        std::unordered_map<uint64_t, std::vector<const std::pmr::string*>> by_column;
        for (const auto& record : digits) {
            if (record.row >= total_rows || record.column >= node->column_bindings().size()) {
                return core::error_t::no_error();
            }
            auto& rows = by_column[record.column];
            if (rows.empty()) {
                rows.assign(total_rows, nullptr);
            }
            rows[record.row] = &record.text;
        }

        for (const auto& [column, rows] : by_column) {
            const auto& target_type = node->column_bindings()[column].target_type;
            if (target_type.type() != logical_type::DECIMAL || target_type.extension() == nullptr) {
                continue;
            }
            bool applicable = true;
            for (const auto& chunk : chunks) {
                if (column >= chunk.data.size() || chunk.data[column].type().type() != logical_type::DOUBLE) {
                    applicable = false;
                    break;
                }
            }
            for (std::size_t ci = 0; applicable && ci < chunks.size(); ++ci) {
                const auto& stored = chunks[ci].data[column];
                for (uint64_t row = 0; row < chunks[ci].size(); ++row) {
                    if (!stored.is_null(row) && rows[chunk_start[ci] + row] == nullptr) {
                        applicable = false;
                        break;
                    }
                }
            }
            if (!applicable) {
                continue;
            }
            const auto* decimal =
                static_cast<const components::types::decimal_logical_type_extension*>(target_type.extension());
            auto rebuilt_type = target_type;
            rebuilt_type.set_alias(std::string(chunks.front().data[column].type().alias()));
            const auto storage = rebuilt_type.to_physical_type();
            for (std::size_t ci = 0; ci < chunks.size(); ++ci) {
                auto& chunk = chunks[ci];
                components::vector::vector_t rebuilt(resource, rebuilt_type, chunk.capacity());
                for (uint64_t row = 0; row < chunk.size(); ++row) {
                    if (chunk.data[column].is_null(row)) {
                        rebuilt.set_null(row, true);
                        continue;
                    }
                    auto scaled = components::sql::transform::parse_exact_decimal(resource,
                                                                                  *rows[chunk_start[ci] + row],
                                                                                  decimal->width(),
                                                                                  decimal->scale());
                    if (scaled.has_error()) {
                        return scaled.error();
                    }
                    switch (storage) {
                        case components::types::physical_type::INT16:
                            rebuilt.set_value(row, static_cast<int16_t>(scaled.value()));
                            break;
                        case components::types::physical_type::INT32:
                            rebuilt.set_value(row, static_cast<int32_t>(scaled.value()));
                            break;
                        case components::types::physical_type::INT64:
                            rebuilt.set_value(row, static_cast<int64_t>(scaled.value()));
                            break;
                        default:
                            rebuilt.set_value(row, scaled.value());
                            break;
                    }
                }
                chunk.data[column] = std::move(rebuilt);
            }
            node->column_bindings()[column].source_type = rebuilt_type;
            node->column_bindings()[column].cast = {};
            if (source->has_output_types()) {
                auto declared = source->output_types();
                if (column < declared.size()) {
                    declared[column] = rebuilt_type;
                    source->set_output_types(std::move(declared));
                }
            }
        }
        return core::error_t::no_error();
    }

    // A cell that did not share its column's type is cast to the TABLE column's type here (validate stamped the
    // cast), as PostgreSQL's transformInsertRow coerces every row. The column is rebuilt in that type for every
    // chunk, so the binding's cast, resolved against the typed rows, no longer applies.
    core::error_t spend_deferred_cells(components::logical_plan::node_insert_t* node,
                                       const components::graph_execution_context& settings) {
        OTB_ZONE_N("enrich::spend_deferred_cells");
        auto* resource = node->resource();
        auto* source = node->children().empty() ? nullptr : node->children().front().get();
        if (source == nullptr || source->type() != components::logical_plan::node_type::data_t) {
            return core::error_t::no_error();
        }
        auto* data = static_cast<components::logical_plan::node_data_t*>(source);
        if (data->deferred_cells().empty()) {
            return core::error_t::no_error();
        }
        std::pmr::vector<uint64_t> columns(resource);
        for (const auto& cell : data->deferred_cells()) {
            if (cell.column >= node->column_bindings().size()) {
                return core::error_t(
                    core::error_code_t::internal_error,
                    std::pmr::string{"INSERT: a deferred VALUES cell points outside the VALUES list", resource});
            }
            columns.push_back(cell.column);
        }
        std::sort(columns.begin(), columns.end());
        columns.erase(std::unique(columns.begin(), columns.end()), columns.end());

        for (const auto column : columns) {
            auto& binding = node->column_bindings()[column];
            if (auto error = data->settle_column(column, binding.target_type, binding.cast, settings);
                error.contains_error()) {
                // Worded as PostgreSQL words an INSERT overflow.
                if (error.type == core::error_code_t::numeric_value_out_of_range &&
                    components::types::is_arithmetic_numeric(binding.target_type.type())) {
                    return core::error_t(
                        error.type,
                        std::pmr::string{components::catalog::format_type_be(binding.target_type, false) +
                                             " out of range",
                                         resource});
                }
                return error;
            }
            auto target_type = binding.target_type;
            target_type.set_alias(std::string(data->data_chunk().data[column].type().alias()));
            binding.source_type = target_type;
            binding.cast = {};
            if (source->has_output_types()) {
                auto declared = source->output_types();
                if (column < declared.size()) {
                    declared[column] = target_type;
                    source->set_output_types(std::move(declared));
                }
            }
        }
        return core::error_t::no_error();
    }

    void enrich_insert_sync(components::logical_plan::node_insert_t* node) {
        const auto* md = node->table_metadata();
        if (!md)
            return;
        node->set_array_size_reqs(collect_array_size_reqs(*md));
    }

    void enrich_update_sync(components::logical_plan::node_update_t* node) {
        const auto* md = node->table_metadata();
        if (!md)
            return;
        node->set_array_size_reqs(collect_array_size_reqs(*md));
    }

}} // namespace services::dispatcher::

namespace services::catalog_resolve {

    using components::logical_plan::catalog_resolves_t;
    using components::logical_plan::resolve_entry_t;

    namespace {

        struct entry_view_t {
            const resolve_entry_t* entry{nullptr};

            explicit operator bool() const noexcept { return entry != nullptr; }
            const entry_view_t* operator->() const noexcept { return this; }
            components::catalog::oid_t namespace_oid() const noexcept { return entry->namespace_oid; }
            components::catalog::oid_t database_oid() const noexcept { return entry->database_oid; }
            components::catalog::oid_t type_oid() const noexcept { return entry->type_oid; }
            components::catalog::oid_t table_oid() const noexcept {
                return entry->table_md.has_value() ? entry->table_md->table_oid : components::catalog::INVALID_OID;
            }
            const core::relname_t& relname() const noexcept { return entry->written.collection; }
            const std::optional<components::logical_plan::resolved_table_metadata_t>&
            resolved_metadata() const noexcept {
                return entry->table_md;
            }
        };

        // What a node names: its table (or schema, or database) as its target spells it, the second relation it
        // names (DROP/CREATE INDEX: the index; a FOREIGN KEY: the referenced table) and a type.
        struct target_names_t {
            qualified_name_t table{};
            qualified_name_t secondary{};
            std::string_view type_name{};
        };

        target_names_t target_names_of(const components::logical_plan::node_t* node) {
            using namespace components::logical_plan;
            const auto& target = node->target();
            target_names_t names{.table = target};
            switch (node->type()) {
                case node_type::drop_t: {
                    const auto* d = static_cast<const node_drop_t*>(node);
                    if (d->kind() == drop_target_kind::type) {
                        names.type_name = target.collection.t;
                        names.table.collection = core::relname_t{};
                    } else if (!d->index_name().t.empty()) {
                        names.secondary = qualified_name_t{target.connection,
                                                           target.database,
                                                           target.schema,
                                                           core::relname_t{d->index_name().t}};
                    }
                    return names;
                }
                case node_type::create_type_t:
                    names.type_name = static_cast<const node_create_type_t*>(node)->type().type_name();
                    return names;
                case node_type::create_view_t: {
                    // CREATE OR REPLACE finds the view it replaces in the schema it creates in.
                    const auto* view = static_cast<const node_create_view_t*>(node);
                    if (view->replace()) {
                        names.secondary = qualified_name_t{target.connection,
                                                           target.database,
                                                           target.schema,
                                                           core::relname_t{view->viewname().t}};
                    }
                    return names;
                }
                case node_type::create_index_t:
                    names.secondary =
                        qualified_name_t{target.connection,
                                         target.database,
                                         target.schema,
                                         core::relname_t{static_cast<const node_create_index_t*>(node)->indexname().t}};
                    return names;
                case node_type::create_constraint_t:
                    names.secondary = static_cast<const node_create_constraint_t*>(node)->ref();
                    return names;
                case node_type::aggregate_t:
                case node_type::match_t:
                case node_type::insert_t:
                case node_type::update_t:
                case node_type::delete_t:
                case node_type::create_database_t:
                case node_type::create_schema_t:
                case node_type::create_collection_t:
                case node_type::create_sequence_t:
                case node_type::create_macro_t:
                case node_type::alter_table_t:
                case node_type::refresh_matview_t:
                    return names;
                default:
                    return {};
            }
        }

        std::optional<components::logical_plan::resolve_direction>
        constraint_direction_of(components::logical_plan::node_type type) noexcept {
            using components::logical_plan::node_type;
            using components::logical_plan::resolve_direction;
            switch (type) {
                case node_type::insert_t:
                case node_type::update_t:
                    return resolve_direction::outgoing;
                case node_type::delete_t:
                    return resolve_direction::referencing;
                default:
                    return std::nullopt;
            }
        }

        // Breadth-first over the plan: every node once, a node before its children.
        template<typename Node, typename Visit>
        void for_each_node(Node* root, Visit&& visit) {
            std::queue<Node*> q;
            q.push(root);
            while (!q.empty()) {
                auto* n = q.front();
                q.pop();
                visit(n);
                for (const auto& child : n->children()) {
                    if (child) {
                        q.push(child.get());
                    }
                }
            }
        }
    } // namespace

    void stamp_table_has_indexes(components::logical_plan::node_t* root,
                                 components::catalog::oid_t table_oid,
                                 bool has_indexes) {
        OTB_ZONE_N("catalog_resolve::stamp_table_has_indexes");
        using namespace components::logical_plan;
        if (root == nullptr || table_oid == components::catalog::INVALID_OID) {
            return;
        }
        for_each_node(root, [table_oid, has_indexes](node_t* n) {
            if (n->table_oid() == table_oid) {
                n->set_table_has_indexes(has_indexes);
            }
        });
    }

    // A DELETE's index mirror removes the old entries by value, so we have to read every key column.
    void stamp_index_key_columns(components::logical_plan::node_t* root,
                                 components::catalog::oid_t table_oid,
                                 const std::pmr::vector<components::index::keys_base_storage_t>& indexes) {
        OTB_ZONE_N("catalog_resolve::stamp_index_key_columns");
        using namespace components::logical_plan;
        if (root == nullptr || table_oid == components::catalog::INVALID_OID || indexes.empty()) {
            return;
        }
        for_each_node(root, [table_oid, &indexes](node_t* n) {
            if (n->type() != node_type::delete_t || n->table_oid() != table_oid || n->table_metadata() == nullptr) {
                return;
            }
            const auto& columns = n->table_metadata()->columns;
            std::vector<size_t> key_columns;
            for (const auto& keys : indexes) {
                for (const auto& key : keys) {
                    auto name = key.as_string();
                    auto found = std::find_if(columns.begin(), columns.end(), [&name](const auto& column) {
                        return column.attname == name;
                    });
                    if (found == columns.end()) {
                        key_columns.clear();
                        for (size_t column = 0; column < columns.size(); ++column) {
                            key_columns.push_back(column);
                        }
                        static_cast<node_delete_t*>(n)->set_index_key_columns(std::move(key_columns));
                        return;
                    }
                    key_columns.push_back(static_cast<size_t>(found - columns.begin()));
                }
            }
            static_cast<node_delete_t*>(n)->set_index_key_columns(std::move(key_columns));
        });
    }

    void bind_catalog_data(components::logical_plan::node_t* root, const catalog_resolves_t& resolves) {
        OTB_ZONE_N("catalog_resolve::bind_catalog_data");
        using namespace components::logical_plan;
        if (!root)
            return;
        for_each_node(root, [&resolves](node_t* n) {
            const auto names = target_names_of(n);
            {
                const entry_view_t rn{resolves.namespace_entry(names.table)};
                const entry_view_t rt{resolves.table_entry(names.table)};
                const entry_view_t rt_index{resolves.table_entry(names.secondary)};
                const entry_view_t ry{
                    resolves.type_entry(qualified_name_t{names.table.database,
                                                         names.table.schema,
                                                         core::relname_t{std::string{names.type_name}}})};
                // Pasted whole, except relkind='v': a view's oid would make create_plan_match_ scan the empty heap.
                const bool targets_a_view = rt && rt.resolved_metadata().has_value() &&
                                            rt.resolved_metadata()->relkind == components::catalog::relkind::view;
                if (rt && !targets_a_view) {
                    if (rt.table_oid() != components::catalog::INVALID_OID) {
                        n->set_table_oid(rt.table_oid());
                    }
                    if (rt.resolved_metadata().has_value()) {
                        n->set_table_metadata(&*rt.resolved_metadata());
                    }
                }
                {
                    switch (n->type()) {
                        case node_type::drop_t: {
                            auto* d = static_cast<node_drop_t*>(n);
                            switch (d->kind()) {
                                case drop_target_kind::database: {
                                    if (const auto* database =
                                            resolves.database_entry(names.table.connection.t, names.table.database.t)) {
                                        d->set_database_oid(database->database_oid);
                                    }
                                    break;
                                }
                                case drop_target_kind::schema: {
                                    if (rn && rn->namespace_oid() != components::catalog::INVALID_OID) {
                                        d->set_namespace_oid(rn->namespace_oid());
                                    }
                                    break;
                                }
                                case drop_target_kind::collection: {
                                    if (rn && rn->namespace_oid() != components::catalog::INVALID_OID) {
                                        d->set_namespace_oid(rn->namespace_oid());
                                    } else if (rt && rt->namespace_oid() != components::catalog::INVALID_OID) {
                                        d->set_namespace_oid(rt->namespace_oid());
                                    }
                                    if (rt && rt->table_oid() != components::catalog::INVALID_OID) {
                                        d->set_table_oid(rt->table_oid());
                                    }
                                    break;
                                }
                                case drop_target_kind::view:
                                case drop_target_kind::materialized_view:
                                case drop_target_kind::sequence:
                                case drop_target_kind::macro: {
                                    if (rt && rt->table_oid() != components::catalog::INVALID_OID) {
                                        d->set_table_oid(rt->table_oid());
                                    }
                                    break;
                                }
                                case drop_target_kind::index: {
                                    if (rn && rn->namespace_oid() != components::catalog::INVALID_OID) {
                                        d->set_namespace_oid(rn->namespace_oid());
                                    } else if (rt && rt->namespace_oid() != components::catalog::INVALID_OID) {
                                        d->set_namespace_oid(rt->namespace_oid());
                                    }
                                    if (rt && rt->table_oid() != components::catalog::INVALID_OID) {
                                        d->set_table_oid(rt->table_oid());
                                    }
                                    // Name -> indexrelid resolved only here; rt_index's table_oid is the index's oid.
                                    if (rt_index && rt_index->table_oid() != components::catalog::INVALID_OID) {
                                        d->set_index_oid(rt_index->table_oid());
                                    }
                                    break;
                                }
                                case drop_target_kind::type: {
                                    if (ry && ry->type_oid() != components::catalog::INVALID_OID) {
                                        d->set_type_oid(ry->type_oid());
                                    }
                                    break;
                                }
                                case drop_target_kind::role: {
                                    if (const auto* names = resolves.type_names_entry()) {
                                        for (const auto& role : names->role_names) {
                                            if (role.name == d->target().collection.t) {
                                                d->set_role_oid(role.oid);
                                            }
                                        }
                                    }
                                    break;
                                }
                            }
                            break;
                        }
                        case node_type::create_schema_t: {
                            if (rn) {
                                static_cast<node_create_schema_t*>(n)->set_database_oid(rn->database_oid());
                            }
                            break;
                        }
                        case node_type::create_collection_t: {
                            auto* d = static_cast<node_create_collection_t*>(n);
                            if (rn && rn->namespace_oid() != components::catalog::INVALID_OID) {
                                d->set_namespace_oid(rn->namespace_oid());
                            }
                            break;
                        }
                        case node_type::create_sequence_t: {
                            auto* d = static_cast<node_create_sequence_t*>(n);
                            if (rn && rn->namespace_oid() != components::catalog::INVALID_OID) {
                                d->set_namespace_oid(rn->namespace_oid());
                            }
                            break;
                        }
                        case node_type::create_view_t: {
                            auto* d = static_cast<node_create_view_t*>(n);
                            if (rn && rn->namespace_oid() != components::catalog::INVALID_OID) {
                                d->set_namespace_oid(rn->namespace_oid());
                            }
                            break;
                        }
                        case node_type::create_macro_t: {
                            auto* d = static_cast<node_create_macro_t*>(n);
                            if (rn && rn->namespace_oid() != components::catalog::INVALID_OID) {
                                d->set_namespace_oid(rn->namespace_oid());
                            }
                            break;
                        }
                        case node_type::refresh_matview_t: {
                            // mv_oid + view_sql already ride on rt's resolved_metadata (relkind='m').
                            break;
                        }
                        case node_type::create_index_t: {
                            auto* d = static_cast<node_create_index_t*>(n);
                            if (rt && rt->namespace_oid() != components::catalog::INVALID_OID) {
                                d->set_namespace_oid(rt->namespace_oid());
                            } else if (rn && rn->namespace_oid() != components::catalog::INVALID_OID) {
                                d->set_namespace_oid(rn->namespace_oid());
                            }
                            if (rt && rt->table_oid() != components::catalog::INVALID_OID) {
                                d->set_table_oid(rt->table_oid());
                            }
                            if (rt_index && rt_index->table_oid() != components::catalog::INVALID_OID) {
                                d->set_name_conflict_oid(rt_index->table_oid());
                            }
                            break;
                        }
                        case node_type::create_constraint_t: {
                            auto* d = static_cast<node_create_constraint_t*>(n);
                            if (rt_index && rt_index->table_oid() != components::catalog::INVALID_OID) {
                                d->set_ref_table_oid(rt_index->table_oid());
                            }
                            break;
                        }
                        case node_type::alter_table_t:
                        case node_type::alter_column_t: {
                            if (rt && rt->table_oid() != components::catalog::INVALID_OID) {
                                n->set_table_oid(rt->table_oid());
                            }
                            break;
                        }
                        default:
                            break;
                    }
                }
            }
        });
    }

    void register_plan_targets(std::pmr::memory_resource* resource,
                               const components::logical_plan::node_t* root,
                               catalog_resolves_t* resolves) {
        OTB_ZONE_N("catalog_resolve::register_plan_targets");
        using namespace components::logical_plan;
        if (!root || !resolves) {
            return;
        }
        for_each_node(root, [resource, resolves](const node_t* n) {
            const auto names = target_names_of(n);
            components::sql::transform::register_catalog_resolve_namespace(resource, resolves, names.table);
            if (n->type() == node_type::create_database_t || n->type() == node_type::drop_t) {
                components::sql::transform::register_catalog_resolve_database(resource,
                                                                              resolves,
                                                                              names.table.connection.t,
                                                                              names.table.database.t);
            }
            std::size_t primary_index = resolve_entry_t::no_target;
            if (!names.table.collection.t.empty()) {
                resolve_entry_t entry;
                entry.written = names.table;
                primary_index = resolves->ensure(resource, resolve_kind::table).add(std::move(entry));
                const auto direction = constraint_direction_of(n->type());
                if (direction.has_value()) {
                    resolve_entry_t constraint_entry;
                    constraint_entry.target = primary_index;
                    constraint_entry.direction = *direction;
                    resolves->ensure(resource, resolve_kind::constraint).add(std::move(constraint_entry));
                }
            }
            if (!names.secondary.collection.t.empty()) {
                resolve_entry_t entry;
                entry.written = names.secondary;
                // An unqualified REFERENCES target lives where the table owning the key is found.
                if (n->type() == node_type::create_constraint_t && names.secondary.schema.t.empty()) {
                    entry.namespace_of = primary_index;
                }
                resolves->ensure(resource, resolve_kind::table).add(std::move(entry));
            }
            if (!names.type_name.empty()) {
                resolve_entry_t entry;
                entry.written = qualified_name_t{names.table.database,
                                                 names.table.schema,
                                                 core::relname_t{std::string{names.type_name}}};
                resolves->ensure(resource, resolve_kind::type).add(std::move(entry));
            }
        });
    }

    // PostgreSQL 18 (namespace.c, RangeVarGetRelidExtended) refuses a relation of another database before looking it
    // up; here only a FOREIGN KEY may not cross databases.
    core::error_t refuse_cross_database_references(std::pmr::memory_resource* resource,
                                                   const catalog_resolves_t& resolves) {
        OTB_ZONE_N("catalog_resolve::refuse_cross_database_references");
        // A database is named by its connection and name; a name without a database is in the place's.
        const auto database_of = [&resolves](const qualified_name_t& written) {
            return written.database.t.empty()
                       ? std::pair<std::string, std::string>{resolves.place.connection, resolves.place.database}
                       : std::pair<std::string, std::string>{written.connection.t, written.database.t};
        };
        for (const auto& [owner, target] : resolves.referenced_tables) {
            if (target.schema.t.empty() && target.connection.t.empty()) {
                continue;
            }
            if (database_of(target) == database_of(owner)) {
                continue;
            }
            std::pmr::string msg{"cross-database references are not implemented: \"", resource};
            msg += target.to_string();
            msg += '"';
            return core::error_t{core::error_code_t::unimplemented_yet, std::move(msg)};
        }
        return core::error_t::no_error();
    }

    core::error_t refuse_misqualified_columns(std::pmr::memory_resource* resource, const catalog_resolves_t& resolves) {
        OTB_ZONE_N("catalog_resolve::refuse_misqualified_columns");
        for (const auto& [reference, element] : resolves.qualified_references) {
            const auto* table = resolves.table_md(element);
            if (table == nullptr) {
                continue;
            }
            // Three parts start with the table's connection, or with its database when that is local.
            const bool same_database =
                reference.database.t.empty() ||
                (reference.connection.t.empty()
                     ? reference.database.t == (table->connection.t.empty() ? table->database.t : table->connection.t)
                     : reference.connection == table->connection && reference.database == table->database);
            if (same_database && reference.schema == table->schema) {
                continue;
            }
            std::pmr::string msg{"invalid reference to FROM-clause entry for \"", resource};
            msg += reference.to_string();
            msg += "\": \"";
            msg += element.to_string();
            msg += "\" of FROM is \"";
            msg += qualified_name_t{table->connection, table->database, table->schema, table->name}.to_string();
            msg += '"';
            return core::error_t{core::error_code_t::table_not_exists, std::move(msg)};
        }
        return core::error_t::no_error();
    }

    core::error_t refuse_stale_pins(std::pmr::memory_resource* resource, const catalog_resolves_t& resolves) {
        OTB_ZONE_N("catalog_resolve::refuse_stale_pins");
        if (!resolves.tables) {
            return core::error_t::no_error();
        }
        for (const auto& entry : resolves.tables->entries()) {
            if (entry.pin.kind == components::logical_plan::view_pin_t::kind_t::relation &&
                !entry.table_md.has_value()) {
                return components::planner::view_stale_error(
                    resource,
                    entry.pin.view.t,
                    "the relation its body was bound to (\"" + entry.written.collection.t + "\", oid " +
                        std::to_string(static_cast<unsigned>(entry.pin.oid)) + ") no longer exists");
            }
        }
        return core::error_t::no_error();
    }

} // namespace services::catalog_resolve

namespace services::dispatcher { namespace {

    // PostgreSQL's identifier limit (NAMEDATALEN - 1).
    constexpr std::size_t max_identifier_bytes = 63;

    // `text` cut to at most `bytes` bytes without splitting a UTF-8 character (PostgreSQL's pg_mbcliplen).
    std::string_view clip_utf8(std::string_view text, std::size_t bytes) {
        if (text.size() <= bytes) {
            return text;
        }
        while (bytes > 0 && (static_cast<unsigned char>(text[bytes]) & 0xC0U) == 0x80U) {
            --bytes;
        }
        return text.substr(0, bytes);
    }

    // PostgreSQL's makeObjectName: name1[_name2]_label within the identifier limit, the longer of name1 and
    // name2 shortened first. An empty name2 is left out.
    std::string object_name(std::string_view name1, std::string_view name2, std::string_view label) {
        const std::size_t overhead = label.size() + 1 + (name2.empty() ? 0 : 1);
        const std::size_t available = max_identifier_bytes > overhead ? max_identifier_bytes - overhead : 0;
        std::size_t name1_bytes = name1.size();
        std::size_t name2_bytes = name2.size();
        while (name1_bytes + name2_bytes > available) {
            if (name1_bytes > name2_bytes) {
                --name1_bytes;
            } else {
                --name2_bytes;
            }
        }
        std::string name{clip_utf8(name1, name1_bytes)};
        if (!name2.empty()) {
            name += '_';
            name += clip_utf8(name2, name2_bytes);
        }
        name += '_';
        name += label;
        return name;
    }

    // PostgreSQL's ChooseIndexNameAddition: the column names joined by '_', within the identifier limit.
    std::string column_addition(const std::vector<std::string>& columns) {
        std::string addition;
        for (const auto& column : columns) {
            if (!addition.empty()) {
                addition += '_';
            }
            addition += column;
            if (addition.size() >= max_identifier_bytes) {
                return std::string{clip_utf8(addition, max_identifier_bytes)};
            }
        }
        return addition;
    }

    // PostgreSQL's ChooseConstraintName: the label, then label1, label2, ... until the name is not taken.
    std::string choose_constraint_name(std::string_view table,
                                       std::string_view columns,
                                       std::string_view label,
                                       const std::vector<std::string>& taken) {
        std::string suffixed{label};
        for (uint64_t pass = 1;; ++pass) {
            auto name = object_name(table, columns, suffixed);
            if (std::find(taken.begin(), taken.end(), name) == taken.end()) {
                return name;
            }
            suffixed = std::string{label} + std::to_string(pass);
        }
    }

    // The name PostgreSQL gives a constraint declared without one, none of `taken`. A CHECK carries its column
    // when it reads exactly one.
    std::string default_constraint_name(const components::logical_plan::node_create_constraint_t& node,
                                        const std::vector<std::string>& taken) {
        using components::logical_plan::constraint_kind;
        std::string columns;
        std::string_view label;
        switch (node.kind()) {
            case constraint_kind::primary_key:
                label = "pkey";
                break;
            case constraint_kind::unique:
                columns = column_addition(node.local_col_names());
                label = "key";
                break;
            case constraint_kind::foreign_key:
                columns = column_addition(node.local_col_names());
                label = "fkey";
                break;
            case constraint_kind::not_null:
                columns = column_addition(node.local_col_names());
                label = "not_null";
                break;
            case constraint_kind::check: {
                bool single = true;
                components::expressions::for_each_referenced_key(node.check_expression(),
                                                                 [&](const components::expressions::key_t& key) {
                                                                     const auto name = key.as_string();
                                                                     if (columns.empty()) {
                                                                         columns = name;
                                                                     } else if (name != columns) {
                                                                         single = false;
                                                                     }
                                                                 });
                if (!single) {
                    columns.clear();
                }
                label = "check";
                break;
            }
        }
        return choose_constraint_name(node.target().collection.t, columns, label, taken);
    }

    // Names every constraint child of a CREATE TABLE declared without a name, apart from the named ones and from
    // each other, in declaration order.
    void name_inline_constraints(const components::logical_plan::node_t& table) {
        using components::logical_plan::node_create_constraint_t;
        using components::logical_plan::node_type;
        std::vector<std::string> taken;
        for (const auto& child : table.children()) {
            if (child && child->type() == node_type::create_constraint_t) {
                const auto& name = static_cast<const node_create_constraint_t*>(child.get())->name().t;
                if (!name.empty()) {
                    taken.push_back(name);
                }
            }
        }
        for (const auto& child : table.children()) {
            if (!child || child->type() != node_type::create_constraint_t) {
                continue;
            }
            auto* constraint = static_cast<node_create_constraint_t*>(child.get());
            if (constraint->name().t.empty()) {
                taken.push_back(default_constraint_name(*constraint, taken));
                constraint->set_name(core::constraint_name_t{taken.back()});
            }
        }
    }

    struct constraint_column_view_t {
        std::string_view name;
        components::catalog::oid_t attoid{components::catalog::INVALID_OID};
    };

    struct constraint_table_view_t {
        std::string_view name;
        std::vector<constraint_column_view_t> columns;
        std::vector<std::string> pk_columns;
        bool attoids_minted{true};
    };

    constraint_table_view_t table_view_of(const components::logical_plan::resolved_table_metadata_t& md) {
        constraint_table_view_t out;
        out.name = md.name.t;
        out.columns.reserve(md.columns.size());
        for (const auto& ci : md.columns) {
            out.columns.push_back(constraint_column_view_t{ci.attname, ci.attoid});
        }
        return out;
    }

    [[nodiscard]] core::error_t resolve_constraint_columns(std::pmr::memory_resource* resource,
                                                           components::logical_plan::node_create_constraint_t* node,
                                                           const constraint_table_view_t* local,
                                                           const constraint_table_view_t* referenced) {
        OTB_ZONE_N("enrich::resolve_constraint_columns");
        using components::logical_plan::constraint_kind;
        auto describe_constraint = [&]() {
            std::string out;
            if (!node->name().t.empty()) {
                out = "constraint \"";
                out += node->name().t;
                out += "\"";
                return out;
            }
            switch (node->kind()) {
                case constraint_kind::primary_key:
                    return std::string{"PRIMARY KEY constraint"};
                case constraint_kind::unique:
                    return std::string{"UNIQUE constraint"};
                case constraint_kind::foreign_key:
                    return std::string{"FOREIGN KEY constraint"};
                case constraint_kind::check:
                    return std::string{"CHECK constraint"};
                default:
                    return std::string{"constraint"};
            }
        };
        if (local == nullptr) {
            std::string msg = describe_constraint();
            msg += ": table \"";
            msg += node->target().collection.t;
            msg += "\" carries no resolved metadata";
            return core::error_t(core::error_code_t::internal_error, std::pmr::string{std::move(msg), resource});
        }

        // Every declared column name must resolve — a miss refuses, since conkey is read positionally from here on.
        std::vector<components::catalog::oid_t> fk_attoids;
        fk_attoids.reserve(node->local_col_names().size());
        for (const auto& col_name : node->local_col_names()) {
            bool found = false;
            for (const auto& ci : local->columns) {
                if (ci.name == col_name) {
                    fk_attoids.push_back(ci.attoid);
                    found = true;
                    break;
                }
            }
            if (!found) {
                std::string msg = describe_constraint();
                msg += ": column \"";
                msg += col_name;
                msg += "\" does not exist in table \"";
                msg.append(local->name);
                msg += "\"";
                return core::error_t(core::error_code_t::undefined_column, std::pmr::string{std::move(msg), resource});
            }
        }
        if (local->attoids_minted) {
            node->set_fk_col_attoids(std::move(fk_attoids));
        }

        if (node->kind() != constraint_kind::foreign_key) {
            return core::error_t::no_error();
        }

        if (referenced == nullptr) {
            std::string msg = describe_constraint();
            msg += ": referenced relation \"";
            msg += node->ref().to_string();
            msg += "\" does not exist";
            return core::error_t(core::error_code_t::table_not_exists, std::pmr::string{std::move(msg), resource});
        }
        if (node->ref_col_names().empty()) {
            if (referenced->pk_columns.empty()) {
                return core::error_t(core::error_code_t::undefined_object,
                                     std::pmr::string{describe_constraint() +
                                                          ": there is no primary key for referenced table \"" +
                                                          std::string(referenced->name) + "\"",
                                                      resource});
            }
            if (node->local_col_names().size() != referenced->pk_columns.size()) {
                return core::error_t(core::error_code_t::invalid_foreign_key,
                                     std::pmr::string{describe_constraint() + ": foreign key column count mismatch — " +
                                                          std::to_string(node->local_col_names().size()) +
                                                          " referencing column(s) vs " +
                                                          std::to_string(referenced->pk_columns.size()) +
                                                          " column(s) in the primary key of referenced table \"" +
                                                          std::string(referenced->name) + "\"",
                                                      resource});
            }
            node->set_ref_col_names(referenced->pk_columns);
        }
        // Both lists written and disagreeing: without this, every INSERT/DELETE on the pair is refused at DML time.
        if (node->local_col_names().size() != node->ref_col_names().size()) {
            return core::error_t(
                core::error_code_t::invalid_foreign_key,
                std::pmr::string{describe_constraint() + ": foreign key column count mismatch — " +
                                     std::to_string(node->local_col_names().size()) + " referencing column(s) vs " +
                                     std::to_string(node->ref_col_names().size()) +
                                     " referenced column(s) in table \"" + std::string(referenced->name) + "\"",
                                 resource});
        }
        std::vector<components::catalog::oid_t> ref_attoids;
        ref_attoids.reserve(node->ref_col_names().size());
        for (const auto& col_name : node->ref_col_names()) {
            bool found = false;
            for (const auto& ci : referenced->columns) {
                if (ci.name == col_name) {
                    ref_attoids.push_back(ci.attoid);
                    found = true;
                    break;
                }
            }
            if (!found) {
                std::string msg = describe_constraint();
                msg += ": column \"";
                msg += col_name;
                msg += "\" does not exist in referenced table \"";
                msg.append(referenced->name);
                msg += "\"";
                return core::error_t(core::error_code_t::undefined_column, std::pmr::string{std::move(msg), resource});
            }
        }
        if (referenced->attoids_minted) {
            node->set_ref_col_attoids(std::move(ref_attoids));
        }
        return core::error_t::no_error();
    }

    [[nodiscard]] actor_zeta::unique_future<core::error_t> enrich_node(std::pmr::memory_resource* resource,
                                                                       components::logical_plan::node_ptr root,
                                                                       components::execution_context_t ctx,
                                                                       const catalog_resolves_t* resolves) {
        using namespace components::logical_plan;
        if (!root)
            co_return core::error_t::no_error();
        switch (root->type()) {
            case node_type::insert_t: {
                auto* node = static_cast<node_insert_t*>(root.get());
                enrich_insert_sync(node);
                if (auto ec = spend_literal_digits(node); ec.contains_error()) {
                    co_return ec;
                }
                if (auto ec = spend_deferred_cells(node, components::graph_execution_context{ctx.session_tz});
                    ec.contains_error()) {
                    co_return ec;
                }
                const auto* md = node->table_metadata();
                if (md != nullptr) {
                    if (auto ec = build_insert_fill_list(node, *md); ec.contains_error()) {
                        co_return ec;
                    }
                }
                const auto* constraints =
                    resolves ? resolves->constraints_for(node->table_oid(), resolve_direction::outgoing) : nullptr;
                if (constraints) {
                    node->set_outgoing_fks(constraints->fks);
                    node->set_check_exprs(constraints->check_exprs);
                    {
                        std::vector<std::pair<std::string, components::expressions::expression_ptr>> predicates;
                        components::logical_plan::parameter_node_ptr check_params;
                        if (auto error =
                                parse_check_predicates(resource, constraints->check_exprs, &predicates, &check_params);
                            error.contains_error()) {
                            co_return error;
                        }
                        node->set_check_predicates(std::move(predicates));
                        node->set_check_params(std::move(check_params));
                    }
                    node->set_unique_keys(constraints->unique_constraints);
                }
                break;
            }
            case node_type::update_t: {
                auto* node = static_cast<node_update_t*>(root.get());
                enrich_update_sync(node);
                const auto* constraints =
                    resolves ? resolves->constraints_for(node->table_oid(), resolve_direction::outgoing) : nullptr;
                if (constraints) {
                    node->set_outgoing_fks(constraints->fks);
                    node->set_check_exprs(constraints->check_exprs);
                    {
                        std::vector<std::pair<std::string, components::expressions::expression_ptr>> predicates;
                        components::logical_plan::parameter_node_ptr check_params;
                        if (auto error =
                                parse_check_predicates(resource, constraints->check_exprs, &predicates, &check_params);
                            error.contains_error()) {
                            co_return error;
                        }
                        node->set_check_predicates(std::move(predicates));
                        node->set_check_params(std::move(check_params));
                    }
                    node->set_unique_groups(components::catalog::unique_key_columns(constraints->unique_constraints));
                }
                break;
            }
            case node_type::delete_t: {
                auto* node = static_cast<node_delete_t*>(root.get());
                const auto* tbl = node->table_metadata();
                if (tbl) {
                    const auto* constraints =
                        resolves ? resolves->constraints_for(tbl->table_oid, resolve_direction::referencing) : nullptr;
                    if (constraints) {
                        node->set_referencing_fks(constraints->fks);
                    }
                }
                break;
            }
            case node_type::create_collection_t: {
                auto* node = static_cast<node_create_collection_t*>(root.get());
                resolve_column_definitions(node->column_definitions(), resolves);

                bool has_inline_constraints = false;
                for (const auto& child : root->children()) {
                    if (child && child->type() == node_type::create_constraint_t) {
                        has_inline_constraints = true;
                        break;
                    }
                }
                if (!has_inline_constraints) {
                    break;
                }
                if (node->column_definitions().empty()) {
                    co_return core::error_t(
                        core::error_code_t::unimplemented_yet,
                        std::pmr::string{"constraints are not supported on dynamic-schema (relkind='g') tables: "
                                         "CREATE TABLE declared a constraint but no columns. Constraint "
                                         "enforcement requires stable column attoids.",
                                         resource});
                }
                name_inline_constraints(*root);
                constraint_table_view_t local;
                local.name = node->target().collection.t;
                local.attoids_minted = false;
                local.columns.reserve(node->column_definitions().size());
                for (const auto& col : node->column_definitions()) {
                    local.columns.push_back(constraint_column_view_t{col.name(), components::catalog::INVALID_OID});
                }
                for (const auto& child : root->children()) {
                    if (!child || child->type() != node_type::create_constraint_t) {
                        continue;
                    }
                    const auto* cstr = static_cast<const node_create_constraint_t*>(child.get());
                    if (cstr->kind() == constraint_kind::primary_key) {
                        local.pk_columns = cstr->local_col_names();
                        break;
                    }
                }
                for (const auto& child : root->children()) {
                    if (!child || child->type() != node_type::create_constraint_t) {
                        continue;
                    }
                    auto* cstr = static_cast<node_create_constraint_t*>(child.get());
                    constraint_table_view_t referenced;
                    const constraint_table_view_t* referenced_ptr = nullptr;
                    if (cstr->kind() == constraint_kind::foreign_key) {
                        if (cstr->self_reference()) {
                            referenced_ptr = &local;
                        } else {
                            const auto* rrt = (cstr->ref_table_oid() != components::catalog::INVALID_OID && resolves)
                                                  ? resolves->table_md(cstr->ref_table_oid())
                                                  : nullptr;
                            if (rrt) {
                                if (rrt->relkind == 'g') {
                                    co_return core::error_t(
                                        core::error_code_t::unimplemented_yet,
                                        std::pmr::string{
                                            "Foreign key constraints are not supported when the referencing or "
                                            "referenced table is dynamic-schema (relkind='g'). FK enforcement "
                                            "requires stable column attoids; dynamic-schema columns may evolve. "
                                            "Convert involved tables to static schema first.",
                                            resource});
                                }
                                referenced = table_view_of(*rrt);
                                const auto* parent_constraints =
                                    resolves->constraints_for(cstr->ref_table_oid(), resolve_direction::outgoing);
                                if (parent_constraints) {
                                    referenced.pk_columns = parent_constraints->pk_columns;
                                }
                                referenced_ptr = &referenced;
                            }
                        }
                    }
                    if (auto ec = resolve_constraint_columns(resource, cstr, &local, referenced_ptr);
                        ec.contains_error()) {
                        co_return ec;
                    }
                }
                break;
            }
            case node_type::create_sequence_t:
            case node_type::create_view_t:
            case node_type::create_macro_t: {
                break;
            }
            case node_type::create_index_t: {
                auto* node = static_cast<node_create_index_t*>(root.get());
                const auto* tbl = node->table_metadata();
                if (!tbl)
                    break;

                std::vector<components::catalog::oid_t> col_attoids;
                std::string indkey;
                col_attoids.reserve(node->keys().size());
                for (std::size_t i = 0; i < node->keys().size(); ++i) {
                    const std::string cn = node->keys()[i].as_string();
                    components::catalog::oid_t attoid = components::catalog::INVALID_OID;
                    for (const auto& ci : tbl->columns) {
                        if (ci.attname == cn) {
                            attoid = ci.attoid;
                            break;
                        }
                    }
                    col_attoids.push_back(attoid);
                    if (i)
                        indkey += ",";
                    indkey += std::to_string(static_cast<unsigned>(attoid));
                }
                node->set_column_attoids(std::move(col_attoids));
                node->set_indkey(std::move(indkey));
                break;
            }
            case node_type::create_constraint_t: {
                auto* node = static_cast<node_create_constraint_t*>(root.get());
                if (node->inline_with_table()) {
                    break;
                }
                const auto* tbl = node->table_metadata();
                constraint_table_view_t local;
                if (tbl) {
                    local = table_view_of(*tbl);
                }
                if (node->name().t.empty() && tbl && resolves) {
                    // The transformer asked for the table's constraint names when it saw no name.
                    std::vector<std::string> taken;
                    if (const auto* held = resolves->constraint_names_for(tbl->table_oid); held != nullptr) {
                        taken.reserve(held->constraint_oids.size());
                        for (const auto& constraint : held->constraint_oids) {
                            taken.push_back(constraint.first);
                        }
                    }
                    node->set_name(core::constraint_name_t{default_constraint_name(*node, taken)});
                }
                constraint_table_view_t referenced;
                const constraint_table_view_t* referenced_ptr = nullptr;
                if (node->kind() == constraint_kind::foreign_key) {
                    const auto* rrt = (node->ref_table_oid() != components::catalog::INVALID_OID && resolves)
                                          ? resolves->table_md(node->ref_table_oid())
                                          : nullptr;
                    if (rrt) {
                        referenced = table_view_of(*rrt);
                        const auto* parent_constraints =
                            resolves->constraints_for(node->ref_table_oid(), resolve_direction::outgoing);
                        if (parent_constraints) {
                            referenced.pk_columns = parent_constraints->pk_columns;
                        }
                        referenced_ptr = &referenced;
                    }
                }
                if (auto ec = resolve_constraint_columns(resource, node, tbl ? &local : nullptr, referenced_ptr);
                    ec.contains_error()) {
                    co_return ec;
                }
                break;
            }
            case node_type::alter_table_t: {
                auto* node = static_cast<node_alter_table_t*>(root.get());
                if (const auto* tbl = node->table_metadata()) {
                    node->set_relkind(tbl->relkind);
                }
                break;
            }
            case node_type::drop_t: {
                break;
            }
            default:
                break;
        }
        // Recurses regardless of case: skipped, a DML child's table_oid stays unstamped and DELETE WHERE is a no-op.
        for (auto& child : root->children()) {
            if (!child)
                continue;
            auto child_err = co_await enrich_node(resource, child, ctx, resolves);
            if (child_err.contains_error()) {
                co_return child_err;
            }
        }
        co_return core::error_t::no_error();
    }
}} // namespace services::dispatcher::

namespace services::dispatcher {
    actor_zeta::unique_future<core::error_t> enrich_plan(std::pmr::memory_resource* resource,
                                                         components::logical_plan::node_ptr root,
                                                         components::execution_context_t ctx,
                                                         const components::logical_plan::catalog_resolves_t* resolves,
                                                         actor_zeta::address_t index_address,
                                                         services::context_storage_t* collections_ctx) {
        if (!root)
            co_return core::error_t::no_error();
        if (resolves) {
            bind_catalog_data(root.get(), *resolves);
        }
        auto err = co_await enrich_node(resource, root, ctx, resolves);
        if (err.contains_error()) {
            co_return err;
        }

        if (collections_ctx && index_address != actor_zeta::address_t::empty_address()) {
            // Two-phase: both queries sent for every table first, then awaited; future i belongs to queried_oids[i].
            std::pmr::vector<actor_zeta::unique_future<std::pmr::vector<components::index::keys_base_storage_t>>>
                keys_futures(resource);
            std::pmr::vector<actor_zeta::unique_future<std::pmr::vector<components::index::index_description_t>>>
                desc_futures(resource);
            std::pmr::vector<components::catalog::oid_t> queried_oids(resource);
            {
                OTB_ZONE_N("enrich_plan::send_index_queries");
                for (auto tbl_oid : root->table_oid_dependencies()) {
                    if (tbl_oid == components::catalog::INVALID_OID) {
                        continue;
                    }
                    queried_oids.push_back(tbl_oid);
                    auto [_ik, ikf] = actor_zeta::otterbrix::send(index_address,
                                                                  &index::manager_index_t::get_indexed_keys,
                                                                  ctx.session,
                                                                  tbl_oid);
                    keys_futures.push_back(std::move(ikf));
                    auto [_id, idf] = actor_zeta::otterbrix::send(index_address,
                                                                  &index::manager_index_t::get_indexed_descriptions,
                                                                  ctx.session,
                                                                  tbl_oid);
                    desc_futures.push_back(std::move(idf));
                }
            }
            for (std::size_t i = 0; i < keys_futures.size(); ++i) {
                auto keys = co_await std::move(keys_futures[i]);
                {
                    OTB_ZONE_N("enrich_plan::stamp_index_keys");
                    catalog_resolve::stamp_table_has_indexes(root.get(), queried_oids[i], !keys.empty());
                    catalog_resolve::stamp_index_key_columns(root.get(), queried_oids[i], keys);
                    collections_ctx->indexes.index_info_slot(queried_oids[i]).keys = std::move(keys);
                }
            }
            for (std::size_t i = 0; i < desc_futures.size(); ++i) {
                auto descriptions = co_await std::move(desc_futures[i]);
                collections_ctx->indexes.index_info_slot(queried_oids[i]).descriptions = std::move(descriptions);
            }
        }
        co_return core::error_t::no_error();
    }
} // namespace services::dispatcher
