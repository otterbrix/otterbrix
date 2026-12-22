#include "planner.hpp"

#include <catalog/catalog_codes.hpp>
#include <catalog/catalog_oids.hpp>
#include <catalog/ddl_metadata_builder.hpp>
#include <catalog/information_schema.hpp>
#include <catalog/oid_batch.hpp>
#include <catalog/system_table_schemas.hpp>
#include <logical_plan/node_alter_column.hpp>
#include <logical_plan/node_alter_table.hpp>
#include <logical_plan/node_check_constraint.hpp>
#include <logical_plan/node_create_collection.hpp>
#include <logical_plan/node_create_constraint.hpp>
#include <logical_plan/node_create_database.hpp>
#include <logical_plan/node_create_index.hpp>
#include <logical_plan/node_create_macro.hpp>
#include <logical_plan/node_create_matview.hpp>
#include <logical_plan/node_create_schema.hpp>
#include <logical_plan/node_create_sequence.hpp>
#include <logical_plan/node_create_type.hpp>
#include <logical_plan/node_create_view.hpp>
#include <logical_plan/node_data.hpp>
#include <logical_plan/node_delete.hpp>
#include <logical_plan/node_drop.hpp>
#include <logical_plan/node_dynamic_cascade_delete.hpp>
#include <logical_plan/node_fk_cascade.hpp>
#include <logical_plan/node_fk_check.hpp>
#include <logical_plan/node_insert.hpp>
#include <logical_plan/node_insert_on_conflict.hpp>
#include <logical_plan/node_refresh_matview.hpp>
#include <logical_plan/node_sequence.hpp>
#include <logical_plan/node_update.hpp>

#include <algorithm>
#include <boost/smart_ptr/intrusive_ptr.hpp>
#include <core/tracy/tracy.hpp>
#include <iterator>
#include <string_view>

namespace components::planner {

    namespace {
        using node_ptr = logical_plan::node_ptr;

        node_ptr
        make_catalog_write(std::pmr::memory_resource* r, catalog::oid_t catalog_table_oid, vector::data_chunk_t&& row) {
            auto ins = logical_plan::make_node_insert(r, std::move(row));
            ins->set_table_oid(catalog_table_oid);
            return ins;
        }

        // The VALUES rows of a catalog write; nullptr when its source is anything else.
        const logical_plan::node_data_t* catalog_write_rows(const logical_plan::node_insert_t& insert) {
            if (insert.children().size() != 1 || insert.children().front()->type() != logical_plan::node_type::data_t) {
                return nullptr;
            }
            return static_cast<const logical_plan::node_data_t*>(insert.children().front().get());
        }

        // A catalog row's identity comes from the oid generator alone: each row's NULL "oid" cell takes the next oid
        // of the statement's round (compute_oid_demand counted one per row); an oid written by the caller could be
        // one the generator hands out later.
        core::result_wrapper_t<node_ptr>
        rewrite_catalog_insert(std::pmr::memory_resource* r, node_ptr node, catalog::oid_batch_t& oid_batch) {
            auto* insert = static_cast<logical_plan::node_insert_t*>(node.get());
            const auto oid_column = catalog::oid_column_of(insert->table_oid());
            if (oid_column < 0) {
                return node;
            }
            if (catalog_write_rows(*insert) == nullptr) {
                return core::error_t{core::error_code_t::unimplemented_yet,
                                     std::pmr::string{"a catalog write takes its rows as values", r}};
            }
            auto& rows = static_cast<logical_plan::node_data_t*>(insert->children().front().get())->data_chunk();
            auto& oids = rows.data[static_cast<uint64_t>(oid_column)];
            for (uint64_t row = 0; row < rows.size(); ++row) {
                if (!oids.is_null(row)) {
                    return core::error_t{core::error_code_t::invalid_parameter,
                                         std::pmr::string{"a catalog row's oid is assigned, never written", r}};
                }
                oids.data<catalog::oid_t>()[row] = oid_batch.allocate();
                oids.validity().set(row, true);
            }
            return node;
        }

        node_ptr rewrite_insert(std::pmr::memory_resource* r,
                                node_ptr node,
                                std::vector<std::vector<std::string>> conflict_groups = {}) {
            auto* ins = static_cast<logical_plan::node_insert_t*>(node.get());
            node_ptr cur = node;

            for (const auto& fk : ins->outgoing_fks()) {
                auto fk_node =
                    boost::intrusive_ptr(new logical_plan::node_fk_check_t(r, core::schema_t{}, core::relname_t{}, fk));
                fk_node->append_child(cur);
                cur = fk_node;
            }

            if (!ins->check_predicates().empty() || !ins->array_size_reqs().empty() || !ins->unique_groups().empty()) {
                auto cc = boost::intrusive_ptr(new logical_plan::node_check_constraint_t(
                    r,
                    core::schema_t{},
                    core::relname_t{},
                    std::vector<std::pair<std::string, uint64_t>>(ins->array_size_reqs())));
                cc->set_unique_groups(ins->unique_groups());
                cc->set_conflict_groups(std::move(conflict_groups));
                cc->set_table_oid(ins->table_oid());
                cc->set_check_predicates(ins->check_predicates());
                cc->set_check_params(ins->check_params());
                cc->append_child(cur);
                cur = cc;
            }

            return cur;
        }

        node_ptr rewrite_update(std::pmr::memory_resource* r, node_ptr node) {
            auto* upd = static_cast<logical_plan::node_update_t*>(node.get());
            node_ptr cur = node;

            for (const auto& fk : upd->outgoing_fks()) {
                auto fk_node =
                    boost::intrusive_ptr(new logical_plan::node_fk_check_t(r, core::schema_t{}, core::relname_t{}, fk));
                fk_node->append_child(cur);
                cur = fk_node;
            }

            // An untouched UNIQUE/PK group is dropped: its scan costs one full table pass per 1024 rows.
            std::vector<std::vector<std::string>> live_unique_groups;
            for (const auto& group : upd->unique_groups()) {
                const bool touched = std::any_of(group.begin(), group.end(), [&](const std::string& col) {
                    return std::any_of(upd->updates().begin(), upd->updates().end(), [&](const auto& update) {
                        const auto& target = update->key().storage();
                        return !target.empty() &&
                               std::string_view{target.front().data(), target.front().size()} == std::string_view{col};
                    });
                });
                if (touched) {
                    live_unique_groups.push_back(group);
                }
            }

            if (!live_unique_groups.empty() || !upd->check_predicates().empty() || !upd->array_size_reqs().empty()) {
                auto cc = boost::intrusive_ptr(new logical_plan::node_check_constraint_t(
                    r,
                    core::schema_t{},
                    core::relname_t{},
                    std::vector<std::pair<std::string, uint64_t>>(upd->array_size_reqs())));
                cc->set_unique_groups(std::move(live_unique_groups));
                cc->set_table_oid(upd->table_oid());
                cc->set_check_predicates(upd->check_predicates());
                cc->set_check_params(upd->check_params());
                cc->append_child(cur);
                cur = cc;
            }

            return cur;
        }

        node_ptr rewrite_insert_on_conflict(std::pmr::memory_resource* r, node_ptr node) {
            auto* statement = static_cast<logical_plan::node_insert_on_conflict_t*>(node.get());
            auto& insert = statement->children().front();
            insert = rewrite_insert(r, insert, statement->on_conflict().arbiter_groups);
            if (statement->children().size() > 1) {
                auto& update = statement->children()[1];
                update = rewrite_update(r, update);
            }
            return node;
        }

        node_ptr rewrite_delete(std::pmr::memory_resource* r, node_ptr node) {
            auto* del = static_cast<logical_plan::node_delete_t*>(node.get());
            if (del->referencing_fks().empty())
                return node;

            node_ptr cur = node;
            for (const auto& fk : del->referencing_fks()) {
                auto cascade = boost::intrusive_ptr(
                    new logical_plan::node_fk_cascade_t(r, core::schema_t{}, core::relname_t{}, fk));
                cascade->append_child(cur);
                cur = cascade;
            }
            return cur;
        }

        node_ptr walk(std::pmr::memory_resource* r, node_ptr node) {
            using namespace logical_plan;
            switch (node->type()) {
                case node_type::insert_t:
                    return rewrite_insert(r, node);
                case node_type::insert_on_conflict_t:
                    return rewrite_insert_on_conflict(r, node);
                case node_type::update_t:
                    return rewrite_update(r, node);
                case node_type::delete_t:
                    return rewrite_delete(r, node);
                // A catalog_resolve_t only ever arrives as a leaf of the executor's resolve sub-plan.
                case node_type::catalog_resolve_t:
                case node_type::allocate_oids_t:
                    return node;
                default:
                    for (auto& child : node->children()) {
                        child = walk(r, child);
                    }
                    return node;
            }
        }

        node_ptr rewrite_create_database(std::pmr::memory_resource* r, node_ptr node, catalog::oid_batch_t& oid_batch) {
            auto* cd = static_cast<logical_plan::node_create_database_t*>(node.get());
            const catalog::oid_t database_oid = oid_batch.allocate();
            auto writes = catalog::build_create_database_writes(r,
                                                                cd->target().database.t,
                                                                cd->target().connection.t,
                                                                database_oid);
            // A connection's database is created empty: its host registers the schemas its backend has.
            if (cd->target().connection.t.empty()) {
                for (auto& w : catalog::build_create_namespace_writes(r,
                                                                      std::string{"public"},
                                                                      oid_batch.allocate(),
                                                                      database_oid)) {
                    writes.push_back(std::move(w));
                }
                const catalog::oid_t information_schema_oid = oid_batch.allocate();
                for (auto& w : catalog::build_create_namespace_writes(r,
                                                                      std::string{"information_schema"},
                                                                      information_schema_oid,
                                                                      database_oid)) {
                    writes.push_back(std::move(w));
                }
                for (auto& w : catalog::build_information_schema_writes(r,
                                                                        cd->target().database.t,
                                                                        database_oid,
                                                                        information_schema_oid,
                                                                        oid_batch)) {
                    writes.push_back(std::move(w));
                }
            }

            auto seq = boost::intrusive_ptr(new logical_plan::node_sequence_t(r));
            for (auto& w : writes) {
                seq->append_child(make_catalog_write(r, w.table_oid, std::move(w.row)));
            }
            return seq;
        }

        node_ptr rewrite_create_schema(std::pmr::memory_resource* r, node_ptr node, catalog::oid_batch_t& oid_batch) {
            auto* cs = static_cast<logical_plan::node_create_schema_t*>(node.get());
            const catalog::oid_t ns_oid = oid_batch.allocate();

            auto writes = catalog::build_create_namespace_writes(r, cs->target().schema.t, ns_oid, cs->database_oid());

            auto seq = boost::intrusive_ptr(new logical_plan::node_sequence_t(r));
            for (auto& w : writes) {
                seq->append_child(make_catalog_write(r, w.table_oid, std::move(w.row)));
            }
            return seq;
        }

        // The original node is kept as first child so execute_ddl can create physical storage.
        core::result_wrapper_t<node_ptr>
        rewrite_create_table(std::pmr::memory_resource* r, node_ptr node, catalog::oid_batch_t& oid_batch) {
            auto* cc = static_cast<logical_plan::node_create_collection_t*>(node.get());
            const catalog::oid_t ns_oid = cc->namespace_oid();

            // A table without columns is a computed one (its columns come with its rows), but a connection's table
            // is the backend's as declared.
            const char rk = cc->column_definitions().empty() && cc->target().connection.t.empty()
                                ? catalog::relkind::computed
                                : catalog::relkind::regular;
            // A PRIMARY KEY column is NOT NULL, as in PostgreSQL 18: the storage refuses a NULL in it.
            auto mark_not_null = [cc](const std::string& name) {
                for (auto& column : cc->column_definitions()) {
                    if (column.name() == name) {
                        column.set_not_null(true);
                    }
                }
            };
            for (const auto& child : cc->children()) {
                if (child && child->type() == logical_plan::node_type::create_constraint_t) {
                    const auto* constraint = static_cast<const logical_plan::node_create_constraint_t*>(child.get());
                    if (constraint->kind() == logical_plan::constraint_kind::primary_key) {
                        for (const auto& name : constraint->local_col_names()) {
                            mark_not_null(std::string{name});
                        }
                    }
                }
            }
            for (const auto& constraint : cc->constraints()) {
                if (constraint.type == table::table_constraint_type::PRIMARY_KEY) {
                    for (const auto& name : constraint.columns) {
                        mark_not_null(name);
                    }
                }
            }
            const catalog::oid_t table_oid = oid_batch.peek();
            auto writes = catalog::build_create_table_writes(r,
                                                             std::string{},
                                                             cc->target().collection.t,
                                                             cc->column_definitions(),
                                                             ns_oid,
                                                             oid_batch,
                                                             rk);
            cc->set_table_oid(table_oid);

            auto attoid_of = [cc](const std::string& name) {
                for (const auto& col : cc->column_definitions()) {
                    if (col.name() == name) {
                        return static_cast<catalog::oid_t>(col.attoid());
                    }
                }
                return catalog::INVALID_OID;
            };
            std::vector<catalog::catalog_write_t> constraint_writes;
            for (const auto& child : cc->children()) {
                if (!child || child->type() != logical_plan::node_type::create_constraint_t) {
                    continue;
                }
                auto* cstr = static_cast<logical_plan::node_create_constraint_t*>(child.get());
                std::vector<catalog::oid_t> fk_attoids;
                fk_attoids.reserve(cstr->local_col_names().size());
                for (const auto& col_name : cstr->local_col_names()) {
                    fk_attoids.push_back(attoid_of(col_name));
                }
                catalog::oid_t ref_table_oid = cstr->ref_table_oid();
                std::vector<catalog::oid_t> ref_attoids = cstr->ref_col_attoids();
                if (cstr->kind() == logical_plan::constraint_kind::foreign_key && cstr->self_reference()) {
                    ref_table_oid = table_oid;
                    ref_attoids.clear();
                    ref_attoids.reserve(cstr->ref_col_names().size());
                    for (const auto& col_name : cstr->ref_col_names()) {
                        ref_attoids.push_back(attoid_of(col_name));
                    }
                }
                const catalog::oid_t constraint_oid = oid_batch.allocate();
                auto cwrites = catalog::build_create_constraint_writes(r,
                                                                       std::string(cstr->name()),
                                                                       table_oid,
                                                                       constraint_oid,
                                                                       static_cast<char>(cstr->kind()),
                                                                       ref_table_oid,
                                                                       fk_attoids,
                                                                       ref_attoids,
                                                                       cstr->match_type(),
                                                                       cstr->del_action(),
                                                                       cstr->upd_action(),
                                                                       std::string(cstr->check_expression_sql()));
                if (cwrites.has_error()) {
                    // Refuse rather than write a conkey with no dependency edge.
                    return cwrites.error();
                }
                for (auto& w : cwrites.value()) {
                    constraint_writes.push_back(std::move(w));
                }
            }
            cc->children().clear();

            auto seq = boost::intrusive_ptr(new logical_plan::node_sequence_t(r));
            seq->append_child(node);
            for (auto& w : writes) {
                seq->append_child(make_catalog_write(r, w.table_oid, std::move(w.row)));
            }
            for (auto& w : constraint_writes) {
                seq->append_child(make_catalog_write(r, w.table_oid, std::move(w.row)));
            }
            return seq;
        }

        core::result_wrapper_t<node_ptr>
        rewrite_create_constraint(std::pmr::memory_resource* r, node_ptr node, catalog::oid_batch_t& oid_batch) {
            auto* cstr = static_cast<logical_plan::node_create_constraint_t*>(node.get());
            const catalog::oid_t constraint_oid = oid_batch.allocate();

            auto writes = catalog::build_create_constraint_writes(r,
                                                                  std::string(cstr->name()),
                                                                  cstr->table_oid(),
                                                                  constraint_oid,
                                                                  static_cast<char>(cstr->kind()),
                                                                  cstr->ref_table_oid(),
                                                                  cstr->fk_col_attoids(),
                                                                  cstr->ref_col_attoids(),
                                                                  cstr->match_type(),
                                                                  cstr->del_action(),
                                                                  cstr->upd_action(),
                                                                  std::string(cstr->check_expression_sql()));
            if (writes.has_error()) {
                return writes.error();
            }

            auto seq = boost::intrusive_ptr(new logical_plan::node_sequence_t(r));
            for (auto& w : writes.value()) {
                seq->append_child(make_catalog_write(r, w.table_oid, std::move(w.row)));
            }
            // A PRIMARY KEY column is NOT NULL, as in PostgreSQL 18.
            if (cstr->kind() == logical_plan::constraint_kind::primary_key) {
                for (const auto attoid : cstr->fk_col_attoids()) {
                    auto not_null =
                        logical_plan::make_node_alter_column(r, logical_plan::alter_column_op::set_not_null);
                    not_null->set_table_oid(cstr->table_oid());
                    not_null->set_attoid(attoid);
                    seq->append_child(not_null);
                }
            }
            return node_ptr{std::move(seq)};
        }

        node_ptr rewrite_create_sequence(std::pmr::memory_resource* r, node_ptr node, catalog::oid_batch_t& oid_batch) {
            auto* cs = static_cast<logical_plan::node_create_sequence_t*>(node.get());
            const catalog::oid_t ns_oid = cs->namespace_oid();
            const catalog::oid_t seq_oid = oid_batch.allocate();

            auto writes = catalog::build_create_sequence_writes(r,
                                                                std::string(cs->seqname()),
                                                                ns_oid,
                                                                seq_oid,
                                                                cs->start(),
                                                                cs->increment(),
                                                                cs->min_value(),
                                                                cs->max_value(),
                                                                /*cycle=*/false);

            auto seq = boost::intrusive_ptr(new logical_plan::node_sequence_t(r));
            for (auto& w : writes) {
                seq->append_child(make_catalog_write(r, w.table_oid, std::move(w.row)));
            }
            return seq;
        }

        node_ptr rewrite_create_view(std::pmr::memory_resource* r, node_ptr node, catalog::oid_batch_t& oid_batch) {
            auto* cv = static_cast<logical_plan::node_create_view_t*>(node.get());
            const catalog::oid_t ns_oid = cv->namespace_oid();
            // OR REPLACE keeps the view's pg_class row and oid, so what depends on the view stays.
            const bool replacing = cv->replaced_oid() != catalog::INVALID_OID;
            const catalog::oid_t view_oid = replacing ? cv->replaced_oid() : oid_batch.allocate();
            const catalog::oid_t rule_oid = oid_batch.allocate();
            const char relkind = cv->materialized() ? catalog::relkind::materialized_view : catalog::relkind::view;
            std::vector<catalog::catalog_write_t> writes;
            if (!replacing) {
                const catalog::oid_t row_type_oid = oid_batch.allocate();
                const catalog::oid_t row_array_oid = oid_batch.allocate();
                writes.push_back(
                    catalog::build_view_class_row(r, view_oid, cv->viewname().t, ns_oid, relkind, row_type_oid));
                auto row_type_writes = catalog::build_row_type_writes(r,
                                                                      std::string{cv->viewname().t},
                                                                      ns_oid,
                                                                      view_oid,
                                                                      row_type_oid,
                                                                      row_array_oid);
                writes.insert(writes.end(),
                              std::make_move_iterator(row_type_writes.begin()),
                              std::make_move_iterator(row_type_writes.end()));
            }
            auto body_writes = catalog::build_view_body_writes(r,
                                                               view_oid,
                                                               cv->columns(),
                                                               cv->bindings(),
                                                               cv->dependencies(),
                                                               ns_oid,
                                                               rule_oid,
                                                               cv->viewname().t,
                                                               cv->query_sql(),
                                                               relkind,
                                                               oid_batch);
            writes.insert(writes.end(),
                          std::make_move_iterator(body_writes.begin()),
                          std::make_move_iterator(body_writes.end()));
            if (cv->materialized()) {
                // The heap and the catalog rows go in one operator, which undoes the heap if a row is refused.
                return logical_plan::make_node_create_matview(r,
                                                              core::matviewname_t{cv->viewname().t},
                                                              ns_oid,
                                                              view_oid,
                                                              std::move(cv->columns()),
                                                              std::move(writes));
            }
            auto seq = boost::intrusive_ptr(new logical_plan::node_sequence_t(r));
            if (replacing) {
                using namespace catalog::well_known_oid;
                seq->append_child(
                    logical_plan::make_node_catalog_delete(r, pg_attribute_table, std::int64_t{1}, view_oid));
                seq->append_child(
                    logical_plan::make_node_catalog_delete(r, pg_depend_table, std::int64_t{1}, view_oid));
                seq->append_child(
                    logical_plan::make_node_catalog_delete(r, pg_rewrite_table, std::int64_t{2}, view_oid));
                seq->append_child(
                    logical_plan::make_node_catalog_delete(r, pg_rewrite_ref_table, std::int64_t{0}, view_oid));
            }
            for (auto& w : writes) {
                seq->append_child(make_catalog_write(r, w.table_oid, std::move(w.row)));
            }
            return seq;
        }

        node_ptr rewrite_create_macro(std::pmr::memory_resource* r, node_ptr node, catalog::oid_batch_t& oid_batch) {
            auto* cm = static_cast<logical_plan::node_create_macro_t*>(node.get());
            const catalog::oid_t ns_oid = cm->namespace_oid();
            const catalog::oid_t macro_oid = oid_batch.allocate();
            const catalog::oid_t rule_oid = oid_batch.allocate();

            auto writes = catalog::build_create_macro_writes(r,
                                                             std::string(cm->macroname()),
                                                             ns_oid,
                                                             macro_oid,
                                                             rule_oid,
                                                             cm->body_sql());

            auto seq = boost::intrusive_ptr(new logical_plan::node_sequence_t(r));
            for (auto& w : writes) {
                seq->append_child(make_catalog_write(r, w.table_oid, std::move(w.row)));
            }
            return seq;
        }

        // STRUCT reuses build_create_table_writes to sidestep the flat-text type_spec roundtrip bug.
        node_ptr rewrite_create_type(std::pmr::memory_resource* r, node_ptr node, catalog::oid_batch_t& oid_batch) {
            using LT = components::types::logical_type;
            auto* ct = static_cast<logical_plan::node_create_type_t*>(node.get());
            const catalog::oid_t target_ns = ct->namespace_oid() != catalog::INVALID_OID
                                                 ? ct->namespace_oid()
                                                 : catalog::well_known_oid::public_namespace;

            std::vector<catalog::catalog_write_t> writes;
            if (ct->type().type() == LT::STRUCT) {
                std::vector<components::table::column_definition_t> field_cols;
                field_cols.reserve(ct->type().child_types().size());
                for (const auto& field : ct->type().child_types()) {
                    std::string fname = field.has_alias() ? field.alias() : field.type_name();
                    if (field.type() == LT::STRUCT) {
                        auto unk = components::types::complex_logical_type::create_unknown(field.type_name(), fname);
                        field_cols.emplace_back(fname, std::move(unk));
                    } else {
                        field_cols.emplace_back(fname, field);
                    }
                }
                const std::string db_name = std::string("public");
                const catalog::oid_t composite_oid = oid_batch.peek();
                writes = catalog::build_create_table_writes(r,
                                                            db_name,
                                                            std::string(ct->type().type_name()),
                                                            field_cols,
                                                            target_ns,
                                                            oid_batch,
                                                            catalog::relkind::composite_type);
                const catalog::oid_t array_oid = oid_batch.allocate();
                auto type_writes = catalog::build_create_type_writes(r,
                                                                     std::string(ct->type().type_name()),
                                                                     target_ns,
                                                                     composite_oid,
                                                                     ct->type(),
                                                                     composite_oid,
                                                                     array_oid,
                                                                     {});
                for (auto& w : type_writes) writes.push_back(std::move(w));
            } else {
                const catalog::oid_t type_oid = oid_batch.allocate();
                const catalog::oid_t array_oid = oid_batch.allocate();
                std::pmr::vector<catalog::oid_t> label_oids(r);
                if (const auto* enumeration =
                        ct->type().extension_as<components::types::enum_logical_type_extension>()) {
                    label_oids.reserve(enumeration->entries().size());
                    for (std::size_t i = 0; i < enumeration->entries().size(); ++i) {
                        label_oids.push_back(oid_batch.allocate());
                    }
                }
                writes = catalog::build_create_type_writes(r,
                                                           std::string(ct->type().type_name()),
                                                           target_ns,
                                                           type_oid,
                                                           ct->type(),
                                                           catalog::INVALID_OID,
                                                           array_oid,
                                                           label_oids);
            }

            auto seq = boost::intrusive_ptr(new logical_plan::node_sequence_t(r));
            for (auto& w : writes) {
                seq->append_child(make_catalog_write(r, w.table_oid, std::move(w.row)));
            }
            return seq;
        }

        core::result_wrapper_t<node_ptr>
        rewrite_create_index(std::pmr::memory_resource* r, node_ptr node, catalog::oid_batch_t& oid_batch) {
            auto* ci = static_cast<logical_plan::node_create_index_t*>(node.get());
            const catalog::oid_t ns_oid = ci->namespace_oid();
            const catalog::oid_t table_oid = ci->table_oid();

            // enrich never refuses by itself, so this rewrite is the first reader that must answer the miss.
            if (ns_oid == catalog::INVALID_OID || table_oid == catalog::INVALID_OID) {
                std::pmr::string msg{r};
                msg.append("CREATE INDEX ");
                msg.append(ci->indexname().t);
                msg.append(": table ");
                msg.append(ci->target().to_string());
                msg.append(" does not exist");
                return core::error_t{core::error_code_t::table_not_exists, std::move(msg)};
            }

            // (keys, type) alone isn't enough: a taken name would mint a second pg_class row with the same relname.
            if (ci->name_conflict_oid() != catalog::INVALID_OID) {
                std::pmr::string msg{r};
                msg.append("CREATE INDEX: relation ");
                msg.append(
                    qualified_name_t{ci->target().database, ci->target().schema, core::relname_t{ci->indexname().t}}
                        .to_string());
                msg.append(" already exists (oid ");
                msg.append(std::to_string(static_cast<unsigned>(ci->name_conflict_oid())));
                msg.append("); no index was created");
                return core::error_t{core::error_code_t::table_already_exists, std::move(msg)};
            }

            const catalog::oid_t index_oid = oid_batch.allocate();
            ci->set_index_oid(index_oid);

            auto writes = catalog::build_create_index_writes(r,
                                                             ci->indexname().t,
                                                             ns_oid,
                                                             table_oid,
                                                             index_oid,
                                                             ci->column_attoids(),
                                                             logical_plan::index_type_to_indtype_code(ci->type()));
            if (writes.has_error()) {
                return writes.error();
            }

            auto seq = boost::intrusive_ptr(new logical_plan::node_sequence_t(r));
            for (auto& w : writes.value()) {
                seq->append_child(make_catalog_write(r, w.table_oid, std::move(w.row)));
            }
            // Kept as the last child so the generator can recognize the sequence shape.
            seq->append_child(node);
            return seq;
        }

        // A missing index is refused: IF EXISTS is decided by the executor before planning, so only a plan that
        // skipped it reaches here without an index oid.
        core::result_wrapper_t<node_ptr> rewrite_drop_index(std::pmr::memory_resource* r, node_ptr node) {
            auto* di = static_cast<logical_plan::node_drop_t*>(node.get());
            const catalog::oid_t index_oid = di->index_oid();

            if (index_oid == catalog::INVALID_OID) {
                std::pmr::string msg{r};
                msg.append("DROP INDEX: index ");
                msg.append(di->target().to_string());
                msg.append(".");
                msg.append(di->index_name().t);
                msg.append(" does not exist");
                return core::error_t{core::error_code_t::undefined_object, std::move(msg)};
            }

            constexpr catalog::oid_t pg_idx_coll = catalog::well_known_oid::pg_index_table;
            constexpr catalog::oid_t pg_dep_coll = catalog::well_known_oid::pg_depend_table;
            constexpr catalog::oid_t pg_class_coll = catalog::well_known_oid::pg_class_table;

            auto seq = boost::intrusive_ptr(new logical_plan::node_sequence_t(r));
            seq->append_child(logical_plan::make_node_catalog_delete(r, pg_idx_coll, std::int64_t{0}, index_oid));
            seq->append_child(logical_plan::make_node_catalog_delete(r, pg_dep_coll, std::int64_t{1}, index_oid));
            seq->append_child(logical_plan::make_node_catalog_delete(r, pg_dep_coll, std::int64_t{3}, index_oid));
            seq->append_child(logical_plan::make_node_catalog_delete(r, pg_class_coll, std::int64_t{0}, index_oid));
            seq->append_child(node);
            return node_ptr{seq};
        }

        // DROP INDEX is not routed here (see rewrite_drop_index): this never tears down the index actor.
        node_ptr rewrite_drop(std::pmr::memory_resource* r, node_ptr node) {
            auto* d = static_cast<logical_plan::node_drop_t*>(node.get());
            catalog::oid_t classid = catalog::well_known_oid::pg_class_table;
            catalog::oid_t seed_objid = d->table_oid();
            qualified_name_t target = d->target();
            char relkind = catalog::relkind::regular;
            auto behavior = d->behavior();
            switch (d->kind()) {
                case logical_plan::drop_target_kind::database:
                    // DROP DATABASE takes everything in it, whatever plan names it (transform_database: SQL has no
                    // RESTRICT for it).
                    classid = catalog::well_known_oid::pg_database_table;
                    seed_objid = d->database_oid();
                    behavior = catalog::drop_behavior_t::cascade_;
                    break;
                case logical_plan::drop_target_kind::schema:
                    classid = catalog::well_known_oid::pg_namespace_table;
                    seed_objid = d->namespace_oid();
                    break;
                case logical_plan::drop_target_kind::type:
                    classid = catalog::well_known_oid::pg_type_table;
                    seed_objid = d->type_oid();
                    target = qualified_name_t{d->target().collection};
                    break;
                case logical_plan::drop_target_kind::role:
                    classid = catalog::well_known_oid::pg_authid_table;
                    seed_objid = d->role_oid();
                    target = qualified_name_t{d->target().collection};
                    break;
                case logical_plan::drop_target_kind::collection:
                    break;
                case logical_plan::drop_target_kind::index:
                    classid = catalog::INVALID_OID;
                    seed_objid = catalog::INVALID_OID;
                    break;
                case logical_plan::drop_target_kind::sequence:
                    relkind = catalog::relkind::sequence;
                    break;
                case logical_plan::drop_target_kind::view:
                    relkind = catalog::relkind::view;
                    break;
                case logical_plan::drop_target_kind::materialized_view:
                    relkind = catalog::relkind::materialized_view;
                    break;
                case logical_plan::drop_target_kind::macro:
                    relkind = catalog::relkind::macro;
                    break;
            }
            return boost::intrusive_ptr(new logical_plan::node_dynamic_cascade_delete_t(r,
                                                                                        classid,
                                                                                        seed_objid,
                                                                                        behavior,
                                                                                        std::move(target),
                                                                                        relkind));
        }

        // An added column gets its attoid here, as a created table's columns do; a dropped one is found by name.
        core::result_wrapper_t<node_ptr>
        rewrite_alter_table(std::pmr::memory_resource* r, node_ptr node, catalog::oid_batch_t& oid_batch) {
            auto* alter = static_cast<logical_plan::node_alter_table_t*>(node.get());
            const auto table_oid = alter->table_oid();
            if (table_oid == catalog::INVALID_OID) {
                return node;
            }

            auto seq = boost::intrusive_ptr(new logical_plan::node_sequence_t(r));
            for (const auto& sub : alter->subcommands()) {
                if (sub.kind == logical_plan::alter_table_kind::add_column) {
                    // The executor already typed the column and cast its DEFAULT, as for CREATE TABLE.
                    auto add = logical_plan::make_node_alter_column(r, logical_plan::alter_column_op::add);
                    add->set_table_oid(table_oid);
                    auto column = sub.column;
                    column.set_attoid(oid_batch.allocate());
                    if (catalog::stores_attrdef(column)) {
                        add->set_attrdef_oid(oid_batch.allocate());
                    }
                    add->set_column(std::move(column));
                    seq->append_child(add);
                } else if (sub.kind == logical_plan::alter_table_kind::rename_column) {
                    auto rename = logical_plan::make_node_alter_column(r, logical_plan::alter_column_op::rename);
                    rename->set_table_oid(table_oid);
                    rename->set_old_name(core::columnname_t{sub.column_name});
                    rename->set_new_name(core::columnname_t{sub.new_column_name});
                    seq->append_child(rename);
                } else if (sub.kind == logical_plan::alter_table_kind::drop_column) {
                    auto drop = logical_plan::make_node_alter_column(r, logical_plan::alter_column_op::drop);
                    drop->set_table_oid(table_oid);
                    drop->set_column_name(core::columnname_t{sub.column_name});
                    if (alter->relkind() == catalog::relkind::computed) {
                        drop->set_computed(true);
                    } else {
                        drop->set_behavior(sub.behavior);
                        drop->set_target(alter->target());
                        drop->set_relkind(alter->relkind());
                    }
                    seq->append_child(drop);
                } else if (sub.kind == logical_plan::alter_table_kind::drop_constraint) {
                    if (sub.constraint_oid == catalog::INVALID_OID) {
                        // A host-built plan that skipped enrich must not silently claim success here.
                        std::pmr::string msg{"ALTER TABLE ... DROP CONSTRAINT ", r};
                        msg.append(sub.constraint_name.data(), sub.constraint_name.size());
                        msg.append(": constraint oid unresolved — nothing was dropped");
                        return core::error_t(core::error_code_t::internal_error, std::move(msg));
                    }
                    seq->append_child(boost::intrusive_ptr(new logical_plan::node_dynamic_cascade_delete_t(
                        r,
                        catalog::well_known_oid::pg_constraint_table,
                        sub.constraint_oid,
                        sub.behavior,
                        qualified_name_t{core::relname_t{sub.constraint_name}},
                        catalog::relkind::regular)));
                }
            }
            return node_ptr{seq};
        }

        // The caller drops the half-walked tree and surfaces the error when a rewrite refuses.
        core::result_wrapper_t<node_ptr>
        walk_ddl(std::pmr::memory_resource* r, node_ptr node, catalog::oid_batch_t& oid_batch) {
            using namespace logical_plan;
            switch (node->type()) {
                case node_type::insert_t:
                    if (static_cast<const node_insert_t*>(node.get())->is_catalog_write()) {
                        return rewrite_catalog_insert(r, node, oid_batch);
                    }
                    return rewrite_insert(r, node);
                case node_type::insert_on_conflict_t:
                    return rewrite_insert_on_conflict(r, node);
                case node_type::update_t:
                    return rewrite_update(r, node);
                case node_type::delete_t:
                    return rewrite_delete(r, node);
                case node_type::create_collection_t:
                    return rewrite_create_table(r, node, oid_batch);
                case node_type::create_database_t:
                    return rewrite_create_database(r, node, oid_batch);
                case node_type::create_schema_t:
                    return rewrite_create_schema(r, node, oid_batch);
                case node_type::create_sequence_t:
                    return rewrite_create_sequence(r, node, oid_batch);
                case node_type::create_view_t:
                    return rewrite_create_view(r, node, oid_batch);
                case node_type::create_macro_t:
                    return rewrite_create_macro(r, node, oid_batch);
                case node_type::create_constraint_t:
                    return rewrite_create_constraint(r, node, oid_batch);
                case node_type::create_type_t:
                    return rewrite_create_type(r, node, oid_batch);
                case node_type::create_index_t:
                    return rewrite_create_index(r, node, oid_batch);
                case node_type::drop_t:
                    if (static_cast<logical_plan::node_drop_t*>(node.get())->kind() ==
                        logical_plan::drop_target_kind::index) {
                        return rewrite_drop_index(r, node);
                    }
                    return rewrite_drop(r, node);
                case node_type::alter_table_t:
                    return rewrite_alter_table(r, node, oid_batch);
                // See walk().
                case node_type::catalog_resolve_t:
                case node_type::allocate_oids_t:
                    return node;
                default:
                    for (auto& child : node->children()) {
                        auto rewritten_child = walk_ddl(r, child, oid_batch);
                        if (rewritten_child.has_error()) {
                            return rewritten_child.error();
                        }
                        child = std::move(rewritten_child.value());
                    }
                    return node;
            }
        }

    } // anonymous namespace

    auto planner_t::create_plan(std::pmr::memory_resource* resource, logical_plan::node_ptr node)
        -> logical_plan::node_ptr {
        OTB_ZONE_N("planner::create_plan");
        return walk(resource, std::move(node));
    }

    auto planner_t::create_plan(std::pmr::memory_resource* resource,
                                logical_plan::node_ptr node,
                                std::vector<catalog::oid_t> oids,
                                std::size_t need) -> core::result_wrapper_t<logical_plan::node_ptr> {
        OTB_ZONE_N("planner::create_plan_ddl");
        auto batch = catalog::oid_batch_t::make(resource, std::move(oids), need);
        if (batch.has_error()) {
            return batch.error();
        }
        auto& oid_batch = batch.value();
        auto walked = walk_ddl(resource, std::move(node), oid_batch);
        // A rewrite refusal — nothing built so far survives.
        if (walked.has_error()) {
            return walked.error();
        }
        auto rewritten = std::move(walked.value());
        // compute_oid_demand and rewrite_* have drifted apart: parts of `rewritten` carry INVALID_OID.
        if (oid_batch.overrun()) {
            return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"DDL rewrite consumed more OIDs than the statement asked for "
                                 "(compute_oid_demand and the rewrite disagree); the statement is refused "
                                 "rather than written with an invalid catalog identity",
                                 resource}};
        }
        return rewritten;
    }

    std::size_t compute_oid_demand(const logical_plan::node_t* node) {
        using LT = components::types::logical_type;
        using nt = logical_plan::node_type;
        if (!node) {
            return 0;
        }
        switch (node->type()) {
            case nt::create_collection_t: {
                // pg_class + one per column + one per pg_attrdef row + one per child constraint (rewrite_create_table
                // allocates one each), and a table's row type and its array type (a computed table, without columns,
                // has none).
                const auto* cc = static_cast<const logical_plan::node_create_collection_t*>(node);
                std::size_t need = std::size_t{1} + cc->column_definitions().size() +
                                   static_cast<std::size_t>(std::count_if(cc->column_definitions().begin(),
                                                                          cc->column_definitions().end(),
                                                                          catalog::stores_attrdef));
                if (!cc->column_definitions().empty() || !cc->target().connection.t.empty()) {
                    need += 2;
                }
                for (const auto& child : cc->children()) {
                    if (child && child->type() == nt::create_constraint_t) {
                        ++need;
                    }
                }
                return need;
            }
            case nt::create_database_t:
                // The database; a local one also its schema public and its information_schema with its views.
                return static_cast<const logical_plan::node_create_database_t*>(node)->target().connection.t.empty()
                           ? 3 + catalog::information_schema_oid_demand()
                           : 1;
            case nt::create_schema_t:
                return 1;
            case nt::create_type_t: {
                // The type and its array type, plus a composite's attoid per field or an enum's pg_enum oid per label.
                const auto* ct = static_cast<const logical_plan::node_create_type_t*>(node);
                if (ct->type().type() == LT::STRUCT) {
                    return std::size_t{2} + ct->type().child_types().size();
                }
                const auto* enumeration = ct->type().extension_as<components::types::enum_logical_type_extension>();
                return std::size_t{2} + (enumeration != nullptr ? enumeration->entries().size() : 0);
            }
            case nt::create_sequence_t:
                return 1;
            case nt::create_view_t: {
                // view, its row type and array type (unless OR REPLACE keeps them) + rule + one attoid per output column.
                const auto* cv = static_cast<const logical_plan::node_create_view_t*>(node);
                const std::size_t view = cv->replaced_oid() == catalog::INVALID_OID ? 3 : 0;
                return view + std::size_t{1} + cv->columns().size();
            }
            case nt::create_macro_t:
                return 2;
            case nt::create_index_t:
                return 1;
            case nt::create_constraint_t:
                return 1;
            case nt::alter_table_t: {
                // ADD COLUMN: the new column's attoid, and its pg_attrdef row's oid when it has a DEFAULT.
                const auto& subcommands = static_cast<const logical_plan::node_alter_table_t*>(node)->subcommands();
                std::size_t need = 0;
                for (const auto& sub : subcommands) {
                    if (sub.kind == logical_plan::alter_table_kind::add_column) {
                        need += catalog::stores_attrdef(sub.column) ? std::size_t{2} : std::size_t{1};
                    }
                }
                return need;
            }
            case nt::insert_t: {
                // A catalog write: one oid per row of a table whose rows have one (rewrite_catalog_insert).
                const auto* insert = static_cast<const logical_plan::node_insert_t*>(node);
                if (!insert->is_catalog_write() || catalog::oid_column_of(insert->table_oid()) < 0) {
                    return 0;
                }
                const auto* rows = catalog_write_rows(*insert);
                return rows == nullptr ? 0 : static_cast<std::size_t>(rows->data_chunk().size());
            }
            default:
                // DROP * / DML / non-DDL — no pre-allocated OIDs.
                return 0;
        }
    }

} // namespace components::planner