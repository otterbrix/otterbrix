#include "operator_resolve_type_names.hpp"

#include "catalog_name_lookup.hpp"

#include <components/catalog/catalog_codes.hpp>
#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/helpers.hpp>
#include <components/catalog/information_schema.hpp>
#include <components/catalog/place.hpp>
#include <components/compute/kernel_utils.hpp>
#include <components/context/context.hpp>
#include <components/logical_plan/node_catalog_resolve.hpp>
#include <components/physical_plan/operators/operator_data.hpp>
#include <components/vector/data_chunk.hpp>
#include <services/disk/manager_disk.hpp>

#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace components::operators {

    namespace catalog = components::catalog;
    namespace types = components::types;

    operator_resolve_type_names_t::operator_resolve_type_names_t(std::pmr::memory_resource* resource,
                                                                 log_t log,
                                                                 components::logical_plan::node_catalog_resolve_t* node)
        : read_write_operator_t(resource, std::move(log), operator_type::resolve_type_names)
        , node_(node)
        , output_schema_(resource) {
        output_schema_.emplace_back(types::logical_type::UINTEGER);
        output_schema_.back().set_alias("type_oid");
    }

    namespace {

        // PostgreSQL 18 quote_identifier, for the names the catalog keeps (lower case unless written quoted): one
        // that is not lower-case letters, digits and underscores after a letter or underscore is double-quoted.
        std::string quoted_identifier(std::string_view name) {
            bool safe = !name.empty() && ((name.front() >= 'a' && name.front() <= 'z') || name.front() == '_');
            for (const char symbol : name) {
                safe = safe && ((symbol >= 'a' && symbol <= 'z') || (symbol >= '0' && symbol <= '9') || symbol == '_');
            }
            if (safe) {
                return std::string{name};
            }
            std::string out{"\""};
            for (const char symbol : name) {
                out.push_back(symbol);
                if (symbol == '"') {
                    out.push_back('"');
                }
            }
            out.push_back('"');
            return out;
        }

        using relation_names_t =
            std::unordered_map<catalog::oid_t, const components::logical_plan::resolved_object_name_t*>;
        using column_names_t = std::unordered_map<catalog::oid_t, std::string>;

        // A pg_constraint_store row; an unset code is '\0'.
        struct constraint_row_t {
            catalog::oid_t oid{catalog::INVALID_OID};
            char contype{'\0'};
            catalog::oid_t relation{catalog::INVALID_OID};
            catalog::oid_t referenced{catalog::INVALID_OID};
            std::string keys;
            std::string referenced_keys;
            char match{'\0'};
            char on_delete{'\0'};
            char on_update{'\0'};
            std::string expression;
        };

        // A pg_index_store row.
        struct index_row_t {
            catalog::oid_t oid{catalog::INVALID_OID};
            catalog::oid_t relation{catalog::INVALID_OID};
            std::string keys;
            char indtype{'\0'};
        };

        char code_of(const vector::data_chunk_t& chunk, uint64_t column, uint64_t row) {
            if (chunk.data[column].is_null(row)) {
                return '\0';
            }
            const auto text = chunk.get_value<std::string_view>(column, row);
            return text.empty() ? '\0' : text.front();
        }

        std::string text_of(const vector::data_chunk_t& chunk, uint64_t column, uint64_t row) {
            if (chunk.data[column].is_null(row)) {
                return {};
            }
            return std::string{chunk.get_value<std::string_view>(column, row)};
        }

        // The names of an attoid list, quoted, joined by ", " into `text`; each into `names` too when given.
        bool append_columns(const std::string& keys,
                            const column_names_t& columns,
                            std::pmr::string* text,
                            std::vector<std::string>* names) {
            bool ok = false;
            const auto attoids = catalog::parse_oid_csv(keys, ok);
            if (!ok) {
                return false;
            }
            for (std::size_t at = 0; at < attoids.size(); ++at) {
                const auto found = columns.find(attoids[at]);
                if (found == columns.end()) {
                    return false;
                }
                if (at > 0) {
                    text->append(", ");
                }
                compute::append_identifier(found->second, text);
                if (names != nullptr) {
                    names->push_back(found->second);
                }
            }
            return true;
        }

        // A relation's name, schema-qualified when `qualified` or when its schema is not on the search path
        // (PostgreSQL 18 generate_relation_name).
        void append_relation(const components::logical_plan::resolved_object_name_t& relation,
                             bool qualified,
                             catalog::oid_t place_schema,
                             const std::unordered_map<catalog::oid_t, std::string>& schemas,
                             std::pmr::string* text) {
            const bool visible = relation.namespace_oid == catalog::well_known_oid::pg_catalog_namespace ||
                                 relation.namespace_oid == place_schema;
            if (qualified || !visible) {
                compute::append_identifier(schemas.at(relation.namespace_oid), text);
                text->push_back('.');
            }
            compute::append_identifier(relation.name, text);
        }

        // ON UPDATE / ON DELETE as PostgreSQL prints it; NO ACTION, set or not, prints nothing.
        const char* action_of(char code) {
            switch (code) {
                case 'r':
                    return "RESTRICT";
                case 'c':
                    return "CASCADE";
                case 'n':
                    return "SET NULL";
                case 'd':
                    return "SET DEFAULT";
                default:
                    return nullptr;
            }
        }

        // PostgreSQL 18 pg_get_constraintdef; a CHECK prints its expression as written. False when the row names a
        // column or relation the catalog lacks, or is of an unknown kind.
        bool constraint_definition(const constraint_row_t& row,
                                   const relation_names_t& relations,
                                   const column_names_t& columns,
                                   catalog::oid_t place_schema,
                                   const std::unordered_map<catalog::oid_t, std::string>& schemas,
                                   std::pmr::string* text) {
            switch (row.contype) {
                case 'p':
                    text->append("PRIMARY KEY (");
                    break;
                case 'u':
                    text->append("UNIQUE (");
                    break;
                case 'f':
                    text->append("FOREIGN KEY (");
                    break;
                case 'c':
                    text->append("CHECK (");
                    text->append(row.expression);
                    text->push_back(')');
                    return true;
                case 'n':
                    text->append("NOT NULL ");
                    return append_columns(row.keys, columns, text, nullptr);
                default:
                    return false;
            }
            if (!append_columns(row.keys, columns, text, nullptr)) {
                return false;
            }
            text->push_back(')');
            if (row.contype != 'f') {
                return true;
            }
            const auto referenced = relations.find(row.referenced);
            if (referenced == relations.end()) {
                return false;
            }
            text->append(" REFERENCES ");
            append_relation(*referenced->second, false, place_schema, schemas, text);
            text->push_back('(');
            if (!append_columns(row.referenced_keys, columns, text, nullptr)) {
                return false;
            }
            text->push_back(')');
            if (row.match == 'f') {
                text->append(" MATCH FULL");
            } else if (row.match == 'p') {
                text->append(" MATCH PARTIAL");
            }
            if (const char* action = action_of(row.on_update)) {
                text->append(" ON UPDATE ");
                text->append(action);
            }
            if (const char* action = action_of(row.on_delete)) {
                text->append(" ON DELETE ");
                text->append(action);
            }
            return true;
        }

        // PostgreSQL 18 pg_get_indexdef: the table always schema-qualified.
        bool index_definition(const index_row_t& row,
                              const relation_names_t& relations,
                              const column_names_t& columns,
                              const std::unordered_map<catalog::oid_t, std::string>& schemas,
                              std::pmr::string* text,
                              std::vector<std::string>* names) {
            const auto index = relations.find(row.oid);
            const auto table = relations.find(row.relation);
            if (index == relations.end() || table == relations.end()) {
                return false;
            }
            text->append("CREATE INDEX ");
            compute::append_identifier(index->second->name, text);
            text->append(" ON ");
            append_relation(*table->second, true, catalog::INVALID_OID, schemas, text);
            text->append(row.indtype == catalog::indtype::hashed ? " USING hash (" : " USING btree (");
            if (!append_columns(row.keys, columns, text, names)) {
                return false;
            }
            text->push_back(')');
            return true;
        }

    } // namespace

    actor_zeta::unique_future<void> operator_resolve_type_names_t::await_async_and_resume(pipeline::context_t* ctx) {
        if (ctx->disk_address != actor_zeta::address_t::empty_address()) {
            const components::execution_context_t exec_ctx{ctx->session, ctx->txn, {}};
            for (auto& entry : node_->entries()) {
                // An earlier pass read what is wanted; one that read less reads it all again.
                if (entry.names_read && entry.object_names_read == entry.object_names &&
                    entry.role_names_read == entry.role_names_wanted &&
                    entry.definitions_read == entry.definitions_wanted) {
                    continue;
                }
                entry.type_names.clear();
                entry.class_names.clear();
                entry.namespace_names.clear();
                entry.role_names.clear();
                entry.proc_names.clear();
                entry.constraint_definitions.clear();
                entry.index_definitions.clear();
                entry.view_definitions.clear();
                entry.names_read = true;
                entry.object_names_read = entry.object_names;
                entry.role_names_read = entry.role_names_wanted;
                entry.definitions_read = entry.definitions_wanted;
                // The place: the database whose schemas are seen, and the one schema seen without a qualifier.
                auto place = co_await lookup_schema(resource_, ctx, catalog::complete_name(ctx->place, {}, {}, {}));
                if (place.has_error()) {
                    set_error(place.error());
                    co_return;
                }
                std::unordered_map<catalog::oid_t, std::string> schemas;
                std::pmr::vector<catalog::oid_t> namespace_oids(resource_);
                schemas.emplace(catalog::well_known_oid::pg_catalog_namespace, "pg_catalog");
                namespace_oids.push_back(catalog::well_known_oid::pg_catalog_namespace);
                if (place.value().database_oid != catalog::INVALID_OID) {
                    std::pmr::vector<std::uint64_t> keys(resource_);
                    keys.emplace_back(catalog::pg_namespace_col::nspdatabase);
                    auto [_n, nf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                                &services::disk::manager_disk_t::read_chunks_by_key,
                                                                exec_ctx,
                                                                catalog::well_known_oid::pg_namespace_table,
                                                                std::move(keys),
                                                                make_key_chunk(resource_, place.value().database_oid),
                                                                std::pmr::vector<std::uint64_t>{resource_});
                    auto namespaces = co_await std::move(nf);
                    if (namespaces.has_error()) {
                        set_error(namespaces.error());
                        co_return;
                    }
                    for (const auto& chunk : namespaces.value()) {
                        for (uint64_t row = 0; row < chunk.size(); ++row) {
                            const auto oid = chunk.get_value<catalog::oid_t>(catalog::pg_namespace_col::oid, row);
                            if (schemas
                                    .emplace(
                                        oid,
                                        std::string{
                                            chunk.get_value<std::string_view>(catalog::pg_namespace_col::nspname, row)})
                                    .second) {
                                namespace_oids.push_back(oid);
                            }
                        }
                    }
                }

                std::pmr::vector<std::uint64_t> keys(resource_);
                keys.emplace_back(catalog::pg_type_col::typnamespace);
                auto [_t, tf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                            &services::disk::manager_disk_t::read_chunks_by_keys,
                                                            exec_ctx,
                                                            catalog::well_known_oid::pg_type_table,
                                                            std::move(keys),
                                                            make_keys_batch(resource_, namespace_oids),
                                                            std::pmr::vector<std::uint64_t>{resource_});
                auto found = co_await std::move(tf);
                if (found.has_error()) {
                    set_error(found.error());
                    co_return;
                }
                const auto place_schema = place.value().namespace_oid;
                // A store's row type is known by its stand-in's name; the stand-in's own row type names nothing
                // (catalog_stand_ins). An array type follows its element.
                std::unordered_map<catalog::oid_t, std::string> stand_in_row_types;
                std::unordered_set<catalog::oid_t> unnamed_row_types;
                for (const auto& batches : found.value()) {
                    for (const auto& chunk : batches) {
                        for (uint64_t row = 0; row < chunk.size(); ++row) {
                            const auto relation = chunk.get_value<catalog::oid_t>(catalog::pg_type_col::typrelid, row);
                            const auto type = chunk.get_value<catalog::oid_t>(catalog::pg_type_col::oid, row);
                            for (const auto& stand_in : catalog::catalog_stand_ins()) {
                                if (relation == stand_in.view_oid) {
                                    unnamed_row_types.insert(type);
                                } else if (relation == stand_in.store_oid) {
                                    stand_in_row_types.emplace(type, stand_in.name);
                                }
                            }
                        }
                    }
                }
                for (const auto& batches : found.value()) {
                    for (const auto& chunk : batches) {
                        for (uint64_t row = 0; row < chunk.size(); ++row) {
                            namespace col = catalog::pg_type_col;
                            const auto type_oid = chunk.get_value<catalog::oid_t>(col::oid, row);
                            const auto type_element = chunk.get_value<catalog::oid_t>(col::typelem, row);
                            if (unnamed_row_types.contains(type_oid) || unnamed_row_types.contains(type_element)) {
                                continue;
                            }
                            std::string stored_name{chunk.get_value<std::string_view>(col::typname, row)};
                            if (const auto row_type = stand_in_row_types.find(type_oid);
                                row_type != stand_in_row_types.end()) {
                                stored_name = row_type->second;
                            } else if (const auto element = stand_in_row_types.find(type_element);
                                       element != stand_in_row_types.end()) {
                                stored_name = "_" + element->second;
                            }
                            const auto type_namespace = chunk.get_value<catalog::oid_t>(col::typnamespace, row);
                            const std::string type_name = quoted_identifier(stored_name);
                            const bool visible = type_namespace == catalog::well_known_oid::pg_catalog_namespace ||
                                                 type_namespace == place_schema;
                            components::logical_plan::resolved_type_name_t named;
                            named.oid = type_oid;
                            named.name =
                                visible ? type_name : quoted_identifier(schemas[type_namespace]) + "." + type_name;
                            if (type_element != catalog::INVALID_OID &&
                                chunk.get_value<std::string_view>(col::typcategory, row) == "A") {
                                named.element = type_element;
                            }
                            named.typname = std::move(stored_name);
                            named.namespace_oid = type_namespace;
                            entry.type_names.push_back(std::move(named));
                        }
                    }
                }
                entry.namespace_oid = place_schema;
                if (entry.role_names_wanted || entry.object_names) {
                    auto [_a, af] = actor_zeta::otterbrix::send(
                        ctx->disk_address,
                        &services::disk::manager_disk_t::read_catalog_table,
                        exec_ctx,
                        catalog::well_known_oid::pg_authid_table,
                        std::vector<std::size_t>{catalog::pg_authid_col::oid, catalog::pg_authid_col::rolname});
                    auto roles = co_await std::move(af);
                    if (roles.has_error()) {
                        set_error(roles.error());
                        co_return;
                    }
                    for (const auto& chunk : roles.value()) {
                        for (uint64_t row = 0; row < chunk.size(); ++row) {
                            entry.role_names.push_back(components::logical_plan::resolved_object_name_t{
                                chunk.get_value<catalog::oid_t>(0, row),
                                catalog::INVALID_OID,
                                std::string{chunk.get_value<std::string_view>(1, row)}});
                        }
                    }
                }
                if (!entry.object_names) {
                    continue;
                }
                for (const auto oid : namespace_oids) {
                    entry.namespace_names.push_back(
                        components::logical_plan::resolved_object_name_t{oid, catalog::INVALID_OID, schemas[oid]});
                }
                std::pmr::vector<std::uint64_t> class_keys(resource_);
                class_keys.emplace_back(catalog::pg_class_col::relnamespace);
                auto [_c, cf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                            &services::disk::manager_disk_t::read_chunks_by_keys,
                                                            exec_ctx,
                                                            catalog::well_known_oid::pg_class_table,
                                                            std::move(class_keys),
                                                            make_keys_batch(resource_, namespace_oids),
                                                            std::pmr::vector<std::uint64_t>{resource_});
                auto classes = co_await std::move(cf);
                if (classes.has_error()) {
                    set_error(classes.error());
                    co_return;
                }
                // A store is known by its stand-in's name; the stand-in itself names nothing (catalog_stand_ins).
                const auto& stand_ins = catalog::catalog_stand_ins();
                for (const auto& batches : classes.value()) {
                    for (const auto& chunk : batches) {
                        for (uint64_t row = 0; row < chunk.size(); ++row) {
                            namespace col = catalog::pg_class_col;
                            const auto oid = chunk.get_value<catalog::oid_t>(col::oid, row);
                            std::string name{chunk.get_value<std::string_view>(col::relname, row)};
                            bool stand_in_view = false;
                            for (const auto& stand_in : stand_ins) {
                                if (stand_in.view_oid == oid) {
                                    stand_in_view = true;
                                } else if (stand_in.store_oid == oid) {
                                    name = stand_in.name;
                                }
                            }
                            if (!stand_in_view) {
                                entry.class_names.push_back(components::logical_plan::resolved_object_name_t{
                                    oid,
                                    chunk.get_value<catalog::oid_t>(col::relnamespace, row),
                                    std::move(name)});
                            }
                        }
                    }
                }
                std::pmr::vector<std::uint64_t> proc_keys(resource_);
                proc_keys.emplace_back(catalog::pg_proc_col::pronamespace);
                auto [_p, pf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                            &services::disk::manager_disk_t::read_chunks_by_keys,
                                                            exec_ctx,
                                                            catalog::well_known_oid::pg_proc_table,
                                                            std::move(proc_keys),
                                                            make_keys_batch(resource_, namespace_oids),
                                                            std::pmr::vector<std::uint64_t>{resource_});
                auto procs = co_await std::move(pf);
                if (procs.has_error()) {
                    set_error(procs.error());
                    co_return;
                }
                for (const auto& batches : procs.value()) {
                    for (const auto& chunk : batches) {
                        for (uint64_t row = 0; row < chunk.size(); ++row) {
                            namespace col = catalog::pg_proc_col;
                            const auto& argument_lists = chunk.data[col::proargtypes];
                            const auto arguments = argument_lists.data<components::types::list_entry_t>()[row];
                            const auto* argument_types =
                                argument_lists.entry().data<catalog::oid_t>() + arguments.offset;
                            entry.proc_names.push_back(components::logical_plan::resolved_proc_name_t{
                                chunk.get_value<catalog::oid_t>(col::oid, row),
                                chunk.get_value<catalog::oid_t>(col::pronamespace, row),
                                std::string{chunk.get_value<std::string_view>(col::proname, row)},
                                std::vector<catalog::oid_t>(argument_types, argument_types + arguments.length)});
                        }
                    }
                }
                if (!entry.definitions_wanted) {
                    continue;
                }
                // pg_get_constraintdef, pg_get_indexdef and pg_get_viewdef: the constraints, indexes and views of the
                // relations the place sees, their columns named.
                relation_names_t relations;
                for (const auto& relation : entry.class_names) {
                    relations.emplace(relation.oid, &relation);
                }
                auto [_k, kf] =
                    actor_zeta::otterbrix::send(ctx->disk_address,
                                                &services::disk::manager_disk_t::read_catalog_table,
                                                exec_ctx,
                                                catalog::well_known_oid::pg_constraint_table,
                                                std::vector<std::size_t>{catalog::pg_constraint_col::oid,
                                                                         catalog::pg_constraint_col::conname,
                                                                         catalog::pg_constraint_col::conrelid,
                                                                         catalog::pg_constraint_col::contype,
                                                                         catalog::pg_constraint_col::confrelid,
                                                                         catalog::pg_constraint_col::conkey,
                                                                         catalog::pg_constraint_col::confkey,
                                                                         catalog::pg_constraint_col::confmatchtype,
                                                                         catalog::pg_constraint_col::confdeltype,
                                                                         catalog::pg_constraint_col::confupdtype,
                                                                         catalog::pg_constraint_col::conexpr});
                auto constraint_chunks = co_await std::move(kf);
                if (constraint_chunks.has_error()) {
                    set_error(constraint_chunks.error());
                    co_return;
                }
                auto [_x, xf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                            &services::disk::manager_disk_t::read_catalog_table,
                                                            exec_ctx,
                                                            catalog::well_known_oid::pg_index_table,
                                                            std::vector<std::size_t>{catalog::pg_index_col::indexrelid,
                                                                                     catalog::pg_index_col::indrelid,
                                                                                     catalog::pg_index_col::indkey,
                                                                                     catalog::pg_index_col::indisvalid,
                                                                                     catalog::pg_index_col::indtype});
                auto index_chunks = co_await std::move(xf);
                if (index_chunks.has_error()) {
                    set_error(index_chunks.error());
                    co_return;
                }
                auto [_r, rf] =
                    actor_zeta::otterbrix::send(ctx->disk_address,
                                                &services::disk::manager_disk_t::read_catalog_table,
                                                exec_ctx,
                                                catalog::well_known_oid::pg_rewrite_table,
                                                std::vector<std::size_t>{catalog::pg_rewrite_col::ev_class,
                                                                         catalog::pg_rewrite_col::ev_type,
                                                                         catalog::pg_rewrite_col::ev_action});
                auto rules = co_await std::move(rf);
                if (rules.has_error()) {
                    set_error(rules.error());
                    co_return;
                }
                // A view's body is kept as written; a macro's rule is no view.
                for (const auto& chunk : rules.value()) {
                    for (uint64_t row = 0; row < chunk.size(); ++row) {
                        const auto view = chunk.get_value<catalog::oid_t>(0, row);
                        const char kind = code_of(chunk, 1, row);
                        if (!relations.contains(view) ||
                            (kind != catalog::relkind::view && kind != catalog::relkind::materialized_view)) {
                            continue;
                        }
                        entry.view_definitions.push_back(
                            components::logical_plan::resolved_definition_t{view, text_of(chunk, 2, row), {}});
                    }
                }
                std::vector<constraint_row_t> constraint_rows;
                std::vector<index_row_t> index_rows;
                std::pmr::vector<catalog::oid_t> keyed_relations(resource_);
                std::unordered_set<catalog::oid_t> keyed;
                const auto key_relation = [&](catalog::oid_t relation) {
                    if (relation != catalog::INVALID_OID && keyed.insert(relation).second) {
                        keyed_relations.push_back(relation);
                    }
                };
                for (const auto& chunk : constraint_chunks.value()) {
                    for (uint64_t row = 0; row < chunk.size(); ++row) {
                        namespace col = catalog::pg_constraint_col;
                        constraint_row_t found;
                        found.relation = chunk.get_value<catalog::oid_t>(col::conrelid, row);
                        if (!relations.contains(found.relation)) {
                            continue;
                        }
                        found.oid = chunk.get_value<catalog::oid_t>(col::oid, row);
                        found.contype = code_of(chunk, col::contype, row);
                        found.referenced = chunk.data[col::confrelid].is_null(row)
                                               ? catalog::INVALID_OID
                                               : chunk.get_value<catalog::oid_t>(col::confrelid, row);
                        found.keys = text_of(chunk, col::conkey, row);
                        found.referenced_keys = text_of(chunk, col::confkey, row);
                        found.match = code_of(chunk, col::confmatchtype, row);
                        found.on_delete = code_of(chunk, col::confdeltype, row);
                        found.on_update = code_of(chunk, col::confupdtype, row);
                        found.expression = text_of(chunk, col::conexpr, row);
                        key_relation(found.relation);
                        key_relation(found.referenced);
                        constraint_rows.push_back(std::move(found));
                    }
                }
                for (const auto& chunk : index_chunks.value()) {
                    for (uint64_t row = 0; row < chunk.size(); ++row) {
                        namespace col = catalog::pg_index_col;
                        index_row_t found;
                        found.relation = chunk.get_value<catalog::oid_t>(col::indrelid, row);
                        if (!relations.contains(found.relation)) {
                            continue;
                        }
                        found.oid = chunk.get_value<catalog::oid_t>(col::indexrelid, row);
                        found.keys = text_of(chunk, col::indkey, row);
                        found.indtype = code_of(chunk, col::indtype, row);
                        key_relation(found.relation);
                        index_rows.push_back(std::move(found));
                    }
                }
                column_names_t columns;
                if (!keyed_relations.empty()) {
                    std::pmr::vector<std::uint64_t> attribute_keys(resource_);
                    attribute_keys.emplace_back(catalog::pg_attribute_col::attrelid);
                    auto [_a2, a2f] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                                  &services::disk::manager_disk_t::read_chunks_by_keys,
                                                                  exec_ctx,
                                                                  catalog::well_known_oid::pg_attribute_table,
                                                                  std::move(attribute_keys),
                                                                  make_keys_batch(resource_, keyed_relations),
                                                                  std::pmr::vector<std::uint64_t>{resource_});
                    auto attributes = co_await std::move(a2f);
                    if (attributes.has_error()) {
                        set_error(attributes.error());
                        co_return;
                    }
                    for (const auto& batches : attributes.value()) {
                        for (const auto& chunk : batches) {
                            for (uint64_t row = 0; row < chunk.size(); ++row) {
                                namespace col = catalog::pg_attribute_col;
                                columns.emplace(chunk.get_value<catalog::oid_t>(col::attoid, row),
                                                std::string{chunk.get_value<std::string_view>(col::attname, row)});
                            }
                        }
                    }
                }
                for (const auto& row : constraint_rows) {
                    std::pmr::string text(resource_);
                    if (!constraint_definition(row, relations, columns, place_schema, schemas, &text)) {
                        set_error(core::error_t{core::error_code_t::internal_error,
                                                std::pmr::string{"pg_get_constraintdef: constraint " +
                                                                     std::to_string(static_cast<unsigned>(row.oid)) +
                                                                     " names a column or relation the catalog lacks",
                                                                 resource_}});
                        co_return;
                    }
                    entry.constraint_definitions.push_back(
                        components::logical_plan::resolved_definition_t{row.oid, std::string{text}, {}});
                }
                for (const auto& row : index_rows) {
                    std::pmr::string text(resource_);
                    std::vector<std::string> names;
                    if (!index_definition(row, relations, columns, schemas, &text, &names)) {
                        set_error(core::error_t{core::error_code_t::internal_error,
                                                std::pmr::string{"pg_get_indexdef: index " +
                                                                     std::to_string(static_cast<unsigned>(row.oid)) +
                                                                     " names a column or relation the catalog lacks",
                                                                 resource_}});
                        co_return;
                    }
                    entry.index_definitions.push_back(
                        components::logical_plan::resolved_definition_t{row.oid, std::string{text}, std::move(names)});
                }
            }
        }

        output_ = make_operator_data(resource_, output_schema_, 0);
        mark_executed();
    }

} // namespace components::operators
