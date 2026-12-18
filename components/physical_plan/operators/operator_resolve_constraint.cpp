#include "operator_resolve_constraint.hpp"

#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/fk_info.hpp>
#include <components/catalog/helpers.hpp>
#include <components/catalog/system_table_schemas.hpp>
#include <components/context/context.hpp>
#include <components/logical_plan/forward.hpp>
#include <components/logical_plan/node_catalog_resolve.hpp>
#include <components/types/types.hpp>
#include <components/vector/data_chunk.hpp>
#include <services/disk/manager_disk.hpp>

#include <algorithm>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

namespace components::operators {

    namespace catalog = components::catalog;

    namespace {
        // Where the pg_attribute reads below answer each column.
        namespace attr_at {
            constexpr std::uint64_t attoid = 0;
            constexpr std::uint64_t attname = 1;
            constexpr std::uint64_t attnum = 2;
            constexpr std::uint64_t attisdropped = 3;
            constexpr std::uint64_t atttypid = 4;
            constexpr std::uint64_t atttypspec = 5;
        } // namespace attr_at

        // Where the pg_attrdef read of an FK's child tables answers each column.
        namespace attrdef_at {
            constexpr std::uint64_t adnum = 0;
            constexpr std::uint64_t adbin = 1;
        } // namespace attrdef_at

        std::pmr::vector<std::uint64_t> pg_attribute_key_cols(std::pmr::memory_resource* resource) {
            std::pmr::vector<std::uint64_t> cols(resource);
            cols.emplace_back(catalog::pg_attribute_col::attoid);  // matched against the key attoid list
            cols.emplace_back(catalog::pg_attribute_col::attname); // the name carried into the constraint
            cols.emplace_back(catalog::pg_attribute_col::attnum);  // orders the schema positions
            // Without attisdropped, the tombstone filter below can't see dropped columns and binds to them.
            cols.emplace_back(catalog::pg_attribute_col::attisdropped);
            // The stored type of a key column: an FK's two sides are compared in the referenced one.
            cols.emplace_back(catalog::pg_attribute_col::atttypid);
            cols.emplace_back(catalog::pg_attribute_col::atttypspec);
            return cols;
        }

        std::pmr::vector<std::uint64_t> pg_attrdef_fk_child_cols(std::pmr::memory_resource* resource) {
            std::pmr::vector<std::uint64_t> cols(resource);
            cols.emplace_back(catalog::pg_attrdef_col::adnum);
            cols.emplace_back(catalog::pg_attrdef_col::adbin);
            return cols;
        }

        // The adbin of the child column at `attnum`; empty when it has no default.
        std::string_view attrdef_of(const std::pmr::vector<components::vector::data_chunk_t>& attrdefs,
                                    std::int32_t attnum) {
            for (const auto& chunk : attrdefs) {
                for (uint64_t row = 0; row < chunk.size(); ++row) {
                    if (!chunk.is_null(attrdef_at::adnum, row) && !chunk.is_null(attrdef_at::adbin, row) &&
                        chunk.get_value<std::int32_t>(attrdef_at::adnum, row) == attnum) {
                        return chunk.get_value<std::string_view>(attrdef_at::adbin, row);
                    }
                }
            }
            return {};
        }

        bool attribute_row_is_dropped(const components::vector::data_chunk_t& chunk, uint64_t row) {
            return !chunk.is_null(attr_at::attisdropped, row) && chunk.get_value<bool>(attr_at::attisdropped, row);
        }

        struct live_column_t {
            catalog::oid_t attoid{catalog::INVALID_OID};
            std::int32_t attnum{0};
            const components::vector::data_chunk_t* chunk{nullptr};
            uint64_t row{0};
        };

        // A table's live columns in attnum order
        std::pmr::vector<live_column_t>
        live_columns(std::pmr::memory_resource* resource,
                     const std::pmr::vector<components::vector::data_chunk_t>& attributes) {
            std::pmr::vector<live_column_t> columns(resource);
            for (const auto& attr_chunk : attributes) {
                for (uint64_t row = 0; row < attr_chunk.size(); ++row) {
                    if (attribute_row_is_dropped(attr_chunk, row)) {
                        continue;
                    }
                    live_column_t column;
                    column.attoid = attr_chunk.get_value<catalog::oid_t>(attr_at::attoid, row);
                    column.attnum = attr_chunk.is_null(attr_at::attnum, row)
                                        ? 0
                                        : attr_chunk.get_value<std::int32_t>(attr_at::attnum, row);
                    column.chunk = &attr_chunk;
                    column.row = row;
                    columns.push_back(column);
                }
            }
            std::sort(columns.begin(), columns.end(), [](const live_column_t& lhs, const live_column_t& rhs) {
                return lhs.attnum < rhs.attnum;
            });
            return columns;
        }

        // False when a key column is not among the live ones
        bool key_positions(const std::pmr::vector<live_column_t>& columns,
                           const std::vector<catalog::oid_t>& attoids,
                           std::vector<std::size_t>* positions) {
            positions->clear();
            positions->reserve(attoids.size());
            for (const auto wanted : attoids) {
                const auto found = std::find_if(columns.begin(), columns.end(), [wanted](const live_column_t& column) {
                    return column.attoid == wanted;
                });
                if (found == columns.end()) {
                    return false;
                }
                positions->push_back(static_cast<std::size_t>(found - columns.begin()));
            }
            return true;
        }

        std::vector<std::string> key_names(const std::pmr::vector<live_column_t>& columns,
                                           const std::vector<std::size_t>& positions) {
            std::vector<std::string> names;
            names.reserve(positions.size());
            for (const auto position : positions) {
                const auto& column = columns[position];
                names.emplace_back(column.chunk->get_value<std::string_view>(attr_at::attname, column.row));
            }
            return names;
        }

        // A column's stored type: what its atttypspec spells, or the built-in type its atttypid names.
        core::error_t column_type(std::pmr::memory_resource* resource,
                                  const live_column_t& column,
                                  types::complex_logical_type* type) {
            const auto& chunk = *column.chunk;
            if (!chunk.is_null(attr_at::atttypspec, column.row)) {
                const auto spec = chunk.get_value<std::string_view>(attr_at::atttypspec, column.row);
                if (!spec.empty()) {
                    auto decoded = catalog::decode_type_spec(resource, spec);
                    if (decoded.has_error()) {
                        return decoded.error();
                    }
                    *type = std::move(decoded.value());
                    return core::error_t::no_error();
                }
            }
            if (chunk.is_null(attr_at::atttypid, column.row)) {
                std::pmr::string what{"pg_attribute row of column \"", resource};
                what.append(chunk.get_value<std::string_view>(attr_at::attname, column.row));
                what.append("\" has no readable atttypid");
                return core::error_t{core::error_code_t::internal_error, std::move(what)};
            }
            *type = types::complex_logical_type(
                catalog::oid_to_builtin_type(chunk.get_value<catalog::oid_t>(attr_at::atttypid, column.row)));
            return core::error_t::no_error();
        }

        // The key columns' types, pair by pair; the two lists are the same length.
        core::error_t key_column_types(std::pmr::memory_resource* resource,
                                       const std::pmr::vector<live_column_t>& child_columns,
                                       const std::pmr::vector<live_column_t>& parent_columns,
                                       catalog::fk_info_t* fk) {
            fk->key_columns.clear();
            fk->key_columns.reserve(fk->child_col_indices.size());
            for (std::size_t key = 0; key < fk->child_col_indices.size(); ++key) {
                catalog::fk_key_column_t column;
                if (auto error = column_type(resource, child_columns[fk->child_col_indices[key]], &column.child_type);
                    error.contains_error()) {
                    return error;
                }
                if (auto error =
                        column_type(resource, parent_columns[fk->parent_col_indices[key]], &column.parent_type);
                    error.contains_error()) {
                    return error;
                }
                fk->key_columns.push_back(std::move(column));
            }
            return core::error_t::no_error();
        }
    } // namespace

    operator_resolve_constraint_t::operator_resolve_constraint_t(
        std::pmr::memory_resource* resource,
        log_t log,
        components::logical_plan::node_catalog_resolve_t* node,
        const components::logical_plan::node_catalog_resolve_t* tables_node)
        : read_write_operator_t(resource, std::move(log), operator_type::resolve_constraint)
        , node_(node)
        , tables_node_(tables_node)
        , output_schema_(resource) {
        output_schema_.emplace_back(types::logical_type::UINTEGER);
        output_schema_.back().set_alias("constraint_count");
    }

    actor_zeta::unique_future<void> operator_resolve_constraint_t::await_async_and_resume(pipeline::context_t* ctx) {
        constexpr catalog::oid_t kPgConstraint = catalog::well_known_oid::pg_constraint_table;
        constexpr catalog::oid_t kPgAttribute = catalog::well_known_oid::pg_attribute_table;
        constexpr catalog::oid_t kPgClass = catalog::well_known_oid::pg_class_table;
        constexpr catalog::oid_t kPgNamespace = catalog::well_known_oid::pg_namespace_table;

        using direction_t = components::logical_plan::resolve_direction;

        components::execution_context_t exec_ctx{ctx->session, ctx->txn, {}};

        for (auto& entry : node_->entries()) {
            // Refuse rather than silently drop constraints: every entry is minted with a valid target.
            if (entry.target >= tables_node_->entries().size()) {
                std::string msg = "constraint resolution: entry names table #";
                msg += entry.target == components::logical_plan::resolve_entry_t::no_target
                           ? std::string{"(none)"}
                           : std::to_string(entry.target);
                msg += " of ";
                msg += std::to_string(tables_node_->entries().size());
                msg += " resolved — the constraints it was to gather cannot be read";
                set_error(
                    core::error_t{core::error_code_t::internal_error, std::pmr::string{std::move(msg), resource_}});
                co_return;
            }
            const auto& target_md = tables_node_->entries()[entry.target].table_md;
            if (!target_md.has_value()) {
                continue;
            }
            if (target_md->table_oid == catalog::INVALID_OID) {
                std::string msg = "constraint resolution: table \"";
                msg += target_md->name.t;
                msg += "\" resolved to no oid — its constraints cannot be read";
                set_error(
                    core::error_t{core::error_code_t::internal_error, std::pmr::string{std::move(msg), resource_}});
                co_return;
            }
            const catalog::oid_t table_oid = target_md->table_oid;
            const auto direction = entry.direction;

            const std::uint64_t key_col = (direction == direction_t::outgoing) ? catalog::pg_constraint_col::conrelid
                                                                               : catalog::pg_constraint_col::confrelid;

            std::vector<catalog::fk_info_t> fks;
            std::vector<std::pair<std::string, std::string>> check_exprs;
            std::vector<std::pair<std::string, catalog::oid_t>> constraint_oids;

            std::pmr::vector<std::uint64_t> con_keys(resource_);
            con_keys.emplace_back(key_col);
            auto [_c, fut_con] =
                actor_zeta::otterbrix::send(ctx->disk_address,
                                            &services::disk::manager_disk_t::read_chunks_by_key,
                                            exec_ctx,
                                            kPgConstraint,
                                            std::move(con_keys),
                                            components::operators::make_key_chunk(resource_, table_oid),
                                            std::pmr::vector<std::uint64_t>{resource_});
            auto con_batches_r = co_await std::move(fut_con);
            if (con_batches_r.has_error()) {
                set_error(con_batches_r.error());
                co_return;
            }
            auto& con_batches = con_batches_r.value();

            // PASS 1: decode every row; per-FK pg_attribute name resolution is deferred to PASS 2's batched reads.
            struct pending_fk_t {
                catalog::fk_info_t fk;
                std::vector<catalog::oid_t> child_attoids;
                std::vector<catalog::oid_t> parent_attoids;
                // A dropped CSV token silently shortens the list; keys_readable is the only record that it happened.
                bool keys_readable{true};
                std::string constraint_name;
            };
            std::pmr::vector<pending_fk_t> pending_fks(resource_);
            std::pmr::vector<catalog::oid_t> child_oids(resource_);
            std::pmr::vector<catalog::oid_t> parent_oids(resource_);

            struct pending_unique_t {
                std::vector<catalog::oid_t> attoids;
                bool conkey_readable{true};
                bool is_pk{false};
                std::string constraint_name;
                catalog::oid_t constraint_oid{catalog::INVALID_OID};
            };
            std::pmr::vector<pending_unique_t> pending_uniques(resource_);

            // pg_constraint can hold two 'p' rows (declaration paths here don't block it) — refuse rather than
            // silently flatten both into one key. Gate: integration/cpp/test/test_multiple_primary_keys.cpp.
            bool pk_seen = false;
            std::string first_pk_label;

            for (auto& con_chunk : con_batches) {
                // A chunk narrower than pg_constraint's schema means a stale/misrouted catalog — refuse rather than
                // read it as empty; is_null/get_value don't bounds-check, so a narrower chunk reads past the end.
                if (con_chunk.column_count() <= catalog::pg_constraint_col::conexpr) {
                    std::string msg = "constraint resolution: pg_constraint answered with ";
                    msg += std::to_string(con_chunk.column_count());
                    msg += " column(s), fewer than the ";
                    msg += std::to_string(static_cast<std::size_t>(catalog::pg_constraint_col::conexpr) + 1);
                    msg += " this build reads — the constraints of table \"";
                    msg += target_md->name.t;
                    msg += "\" cannot be decoded";
                    set_error(
                        core::error_t{core::error_code_t::internal_error, std::pmr::string{std::move(msg), resource_}});
                    co_return;
                }
                for (uint64_t ci = 0; ci < con_chunk.size(); ++ci) {
                    const std::string_view contype_cell =
                        con_chunk.is_null(catalog::pg_constraint_col::contype, ci)
                            ? std::string_view{}
                            : con_chunk.get_value<std::string_view>(catalog::pg_constraint_col::contype, ci);
                    if (contype_cell.empty()) {
                        std::string msg = "constraint row in pg_constraint (oid ";
                        msg += con_chunk.is_null(catalog::pg_constraint_col::oid, ci)
                                   ? std::string{"unreadable"}
                                   : std::to_string(static_cast<unsigned>(
                                         con_chunk.get_value<catalog::oid_t>(catalog::pg_constraint_col::oid, ci)));
                        msg += ") has no readable contype — what it declares cannot be determined, so it cannot "
                               "be enforced or dismissed";
                        set_error(core::error_t{core::error_code_t::internal_error,
                                                std::pmr::string{std::move(msg), resource_}});
                        co_return;
                    }
                    const char contype = contype_cell[0];

                    if (direction == direction_t::outgoing && !con_chunk.is_null(catalog::pg_constraint_col::oid, ci) &&
                        !con_chunk.is_null(catalog::pg_constraint_col::conname, ci)) {
                        const auto cname =
                            con_chunk.get_value<std::string_view>(catalog::pg_constraint_col::conname, ci);
                        if (!cname.empty()) {
                            constraint_oids.emplace_back(
                                std::string{cname},
                                con_chunk.get_value<catalog::oid_t>(catalog::pg_constraint_col::oid, ci));
                        }
                    }
                    if (entry.names_only) {
                        continue;
                    }

                    if (contype == 'f') {
                        pending_fk_t pending;
                        catalog::fk_info_t& fk = pending.fk;
                        if (con_chunk.is_null(catalog::pg_constraint_col::oid, ci)) {
                            std::string msg = "foreign key constraint row in pg_constraint on table \"";
                            msg += target_md->name.t;
                            msg += "\" has no readable oid — it cannot be identified, enforced or dropped";
                            set_error(core::error_t{core::error_code_t::internal_error,
                                                    std::pmr::string{std::move(msg), resource_}});
                            co_return;
                        }
                        fk.constraint_oid = con_chunk.get_value<catalog::oid_t>(catalog::pg_constraint_col::oid, ci);
                        if (!con_chunk.is_null(catalog::pg_constraint_col::conname, ci)) {
                            pending.constraint_name.assign(
                                con_chunk.get_value<std::string_view>(catalog::pg_constraint_col::conname, ci));
                        }
                        const std::uint64_t far_col = (direction == direction_t::outgoing)
                                                          ? catalog::pg_constraint_col::confrelid
                                                          : catalog::pg_constraint_col::conrelid;
                        if (con_chunk.is_null(far_col, ci)) {
                            std::string msg = "foreign key constraint \"";
                            msg += pending.constraint_name.empty()
                                       ? "oid " + std::to_string(static_cast<unsigned>(fk.constraint_oid))
                                       : pending.constraint_name;
                            msg += (direction == direction_t::outgoing)
                                       ? "\": pg_constraint.confrelid is unreadable — the referenced table "
                                         "cannot be identified"
                                       : "\": pg_constraint.conrelid is unreadable — the referencing table "
                                         "cannot be identified";
                            set_error(core::error_t{core::error_code_t::internal_error,
                                                    std::pmr::string{std::move(msg), resource_}});
                            co_return;
                        }
                        if (direction == direction_t::outgoing) {
                            fk.child_table_oid = table_oid;
                            fk.parent_table_oid = con_chunk.get_value<catalog::oid_t>(far_col, ci);
                        } else {
                            fk.child_table_oid = con_chunk.get_value<catalog::oid_t>(far_col, ci);
                            fk.parent_table_oid = table_oid;
                        }
                        auto code_or = [&](std::uint64_t col, char fallback) {
                            if (con_chunk.is_null(col, ci)) {
                                return fallback;
                            }
                            const std::string_view cell = con_chunk.get_value<std::string_view>(col, ci);
                            return cell.empty() ? fallback : cell[0];
                        };
                        fk.matchtype = code_or(catalog::pg_constraint_col::confmatchtype, 's');
                        fk.del_action = code_or(catalog::pg_constraint_col::confdeltype, 'a');
                        fk.upd_action = code_or(catalog::pg_constraint_col::confupdtype, 'a');

                        bool conkey_ok = true;
                        bool confkey_ok = true;
                        pending.child_attoids = catalog::parse_oid_csv(
                            std::string(
                                con_chunk.is_null(catalog::pg_constraint_col::conkey, ci)
                                    ? std::string_view{}
                                    : con_chunk.get_value<std::string_view>(catalog::pg_constraint_col::conkey, ci)),
                            conkey_ok);
                        pending.parent_attoids = catalog::parse_oid_csv(
                            std::string(
                                con_chunk.is_null(catalog::pg_constraint_col::confkey, ci)
                                    ? std::string_view{}
                                    : con_chunk.get_value<std::string_view>(catalog::pg_constraint_col::confkey, ci)),
                            confkey_ok);
                        pending.keys_readable = conkey_ok && confkey_ok;

                        // One key row per FK, positionally aligned to pending_fks by slot index.
                        child_oids.push_back(fk.child_table_oid);
                        parent_oids.push_back(fk.parent_table_oid);

                        pending_fks.push_back(std::move(pending));
                    } else if (contype == 'c' && direction == direction_t::outgoing) {
                        const std::string_view conexpr_sv =
                            con_chunk.is_null(catalog::pg_constraint_col::conexpr, ci)
                                ? std::string_view{}
                                : con_chunk.get_value<std::string_view>(catalog::pg_constraint_col::conexpr, ci);
                        std::string name;
                        if (!con_chunk.is_null(catalog::pg_constraint_col::conname, ci)) {
                            name = std::string(
                                con_chunk.get_value<std::string_view>(catalog::pg_constraint_col::conname, ci));
                        }
                        if (conexpr_sv.empty()) {
                            std::string msg = "CHECK constraint \"";
                            if (!name.empty()) {
                                msg += name;
                            } else if (con_chunk.is_null(catalog::pg_constraint_col::oid, ci)) {
                                msg += "oid unreadable";
                            } else {
                                msg += "oid ";
                                msg += std::to_string(static_cast<unsigned>(
                                    con_chunk.get_value<catalog::oid_t>(catalog::pg_constraint_col::oid, ci)));
                            }
                            msg += "\" on table \"";
                            msg += target_md->name.t;
                            msg += "\" has no expression in pg_constraint.conexpr — it cannot be enforced or "
                                   "dismissed";
                            set_error(core::error_t{core::error_code_t::internal_error,
                                                    std::pmr::string{std::move(msg), resource_}});
                            co_return;
                        }
                        check_exprs.emplace_back(std::move(name), std::string(conexpr_sv));
                    } else if ((contype == 'u' || contype == 'p') && direction == direction_t::outgoing) {
                        bool conkey_ok = true;
                        auto attoids = catalog::parse_oid_csv(
                            std::string(
                                con_chunk.is_null(catalog::pg_constraint_col::conkey, ci)
                                    ? std::string_view{}
                                    : con_chunk.get_value<std::string_view>(catalog::pg_constraint_col::conkey, ci)),
                            conkey_ok);
                        pending_unique_t pending;
                        pending.attoids = std::move(attoids);
                        pending.conkey_readable = conkey_ok;
                        pending.is_pk = (contype == 'p');
                        pending.constraint_oid =
                            con_chunk.is_null(catalog::pg_constraint_col::oid, ci)
                                ? catalog::INVALID_OID
                                : con_chunk.get_value<catalog::oid_t>(catalog::pg_constraint_col::oid, ci);
                        if (!con_chunk.is_null(catalog::pg_constraint_col::conname, ci)) {
                            pending.constraint_name.assign(
                                con_chunk.get_value<std::string_view>(catalog::pg_constraint_col::conname, ci));
                        }
                        if (pending.is_pk) {
                            std::string label =
                                pending.constraint_name.empty()
                                    ? "oid " + std::to_string(static_cast<unsigned>(pending.constraint_oid))
                                    : pending.constraint_name;
                            if (pk_seen) {
                                std::string msg = "multiple primary keys for table \"";
                                msg += target_md->name.t;
                                msg += "\" are not allowed — pg_constraint holds \"";
                                msg += first_pk_label;
                                msg += "\" and \"";
                                msg += label;
                                msg += "\"; drop one of them first";
                                set_error(core::error_t{core::error_code_t::invalid_table_definition,
                                                        std::pmr::string{std::move(msg), resource_}});
                                co_return;
                            }
                            pk_seen = true;
                            first_pk_label = std::move(label);
                        }
                        pending_uniques.push_back(std::move(pending));
                    }
                }
            }

            if (!pending_fks.empty()) {
                // Independent batches, issued before either is awaited; results index-pair with pending_fks.
                std::pmr::vector<std::uint64_t> attr_c_keys(resource_);
                attr_c_keys.emplace_back(catalog::pg_attribute_col::attrelid);
                auto [_a, fut_attr_c] =
                    actor_zeta::otterbrix::send(ctx->disk_address,
                                                &services::disk::manager_disk_t::read_chunks_by_keys,
                                                exec_ctx,
                                                kPgAttribute,
                                                std::move(attr_c_keys),
                                                components::operators::make_keys_batch(resource_, child_oids),
                                                pg_attribute_key_cols(resource_));

                std::pmr::vector<std::uint64_t> attr_p_keys(resource_);
                attr_p_keys.emplace_back(catalog::pg_attribute_col::attrelid);
                auto [_b, fut_attr_p] =
                    actor_zeta::otterbrix::send(ctx->disk_address,
                                                &services::disk::manager_disk_t::read_chunks_by_keys,
                                                exec_ctx,
                                                kPgAttribute,
                                                std::move(attr_p_keys),
                                                components::operators::make_keys_batch(resource_, parent_oids),
                                                pg_attribute_key_cols(resource_));

                auto child_results_r = co_await std::move(fut_attr_c);
                if (child_results_r.has_error()) {
                    set_error(child_results_r.error());
                    co_return;
                }
                auto& child_results = child_results_r.value();
                auto parent_results_r = co_await std::move(fut_attr_p);
                if (parent_results_r.has_error()) {
                    set_error(parent_results_r.error());
                    co_return;
                }
                auto& parent_results = parent_results_r.value();

                // SET DEFAULT takes the child columns' defaults, read in the same transaction as their columns; only
                // a plan that reaches the children reads them.
                std::pmr::vector<std::pmr::vector<components::vector::data_chunk_t>> child_attrdefs(resource_);
                if (direction == direction_t::referencing) {
                    std::pmr::vector<std::uint64_t> attrdef_keys(resource_);
                    attrdef_keys.emplace_back(catalog::pg_attrdef_col::adrelid);
                    auto [_d, fut_attrdef] =
                        actor_zeta::otterbrix::send(ctx->disk_address,
                                                    &services::disk::manager_disk_t::read_chunks_by_keys,
                                                    exec_ctx,
                                                    catalog::well_known_oid::pg_attrdef_table,
                                                    std::move(attrdef_keys),
                                                    components::operators::make_keys_batch(resource_, child_oids),
                                                    pg_attrdef_fk_child_cols(resource_));
                    auto attrdef_results_r = co_await std::move(fut_attrdef);
                    if (attrdef_results_r.has_error()) {
                        set_error(attrdef_results_r.error());
                        co_return;
                    }
                    child_attrdefs = std::move(attrdef_results_r.value());
                }

                // PASS 2: per-FK name resolution + chained pg_class/pg_namespace reads, indexed by FK slot k.
                for (std::size_t k = 0; k < pending_fks.size(); ++k) {
                    catalog::fk_info_t fk = std::move(pending_fks[k].fk);
                    const auto& child_attoids = pending_fks[k].child_attoids;
                    const auto& parent_attoids = pending_fks[k].parent_attoids;
                    const auto& con_name = pending_fks[k].constraint_name;
                    auto describe_constraint = [&]() {
                        std::string out;
                        if (con_name.empty()) {
                            out = "oid ";
                            out += std::to_string(static_cast<unsigned>(fk.constraint_oid));
                        } else {
                            out = con_name;
                        }
                        return out;
                    };
                    if (!pending_fks[k].keys_readable) {
                        std::string msg = "foreign key constraint \"";
                        msg += describe_constraint();
                        msg += "\": column list in pg_constraint cannot be read";
                        set_error(core::error_t{core::error_code_t::internal_error,
                                                std::pmr::string{std::move(msg), resource_}});
                        co_return;
                    }
                    if (child_attoids.empty() || parent_attoids.empty()) {
                        std::string msg = "foreign key constraint \"";
                        msg += describe_constraint();
                        msg += child_attoids.empty() ? "\": referencing column list is empty in "
                                                       "pg_constraint.conkey — nothing to enforce"
                                                     : "\": referenced column list is empty in "
                                                       "pg_constraint.confkey — nothing to point at";
                        set_error(core::error_t{core::error_code_t::internal_error,
                                                std::pmr::string{std::move(msg), resource_}});
                        co_return;
                    }
                    std::pmr::vector<components::vector::data_chunk_t> empty_child(resource_);
                    std::pmr::vector<components::vector::data_chunk_t> empty_parent(resource_);
                    auto& child_attr = k < child_results.size() ? child_results[k] : empty_child;
                    auto& parent_attr = k < parent_results.size() ? parent_results[k] : empty_parent;

                    auto child_columns = live_columns(resource_, child_attr);
                    if (!key_positions(child_columns, child_attoids, &fk.child_col_indices)) {
                        std::string msg = "foreign key constraint \"";
                        msg += describe_constraint();
                        msg += "\": referencing column list cannot be resolved — a column it is "
                               "declared on no longer exists";
                        set_error(core::error_t{core::error_code_t::internal_error,
                                                std::pmr::string{std::move(msg), resource_}});
                        co_return;
                    }
                    fk.child_col_names = key_names(child_columns, fk.child_col_indices);

                    if (direction == direction_t::referencing) {
                        std::pmr::vector<components::vector::data_chunk_t> no_attrdefs(resource_);
                        const auto& attrdefs = k < child_attrdefs.size() ? child_attrdefs[k] : no_attrdefs;
                        for (auto position : fk.child_col_indices) {
                            fk.child_col_default_specs.emplace_back(
                                attrdef_of(attrdefs, child_columns[position].attnum));
                        }
                    }

                    auto parent_columns = live_columns(resource_, parent_attr);
                    if (!key_positions(parent_columns, parent_attoids, &fk.parent_col_indices)) {
                        std::string msg = "foreign key constraint \"";
                        msg += describe_constraint();
                        msg += "\": referenced column list cannot be resolved — a parent column it "
                               "points at no longer exists";
                        set_error(core::error_t{core::error_code_t::internal_error,
                                                std::pmr::string{std::move(msg), resource_}});
                        co_return;
                    }
                    fk.parent_col_names = key_names(parent_columns, fk.parent_col_indices);
                    if (fk.child_col_indices.size() != fk.parent_col_indices.size()) {
                        std::string msg = "foreign key constraint \"";
                        msg += describe_constraint();
                        msg += "\": pg_constraint.conkey and confkey name different numbers of columns";
                        set_error(core::error_t{core::error_code_t::internal_error,
                                                std::pmr::string{std::move(msg), resource_}});
                        co_return;
                    }
                    if (auto error = key_column_types(resource_, child_columns, parent_columns, &fk);
                        error.contains_error()) {
                        set_error(std::move(error));
                        co_return;
                    }

                    if (direction == direction_t::referencing) {
                        // pg_namespace keys off an oid from the pg_class read — a 2-hop chained read, not batchable.
                        std::pmr::vector<std::uint64_t> cls_keys(resource_);
                        cls_keys.emplace_back(catalog::pg_class_col::oid);
                        auto [_cls, fut_cls] = actor_zeta::otterbrix::send(
                            ctx->disk_address,
                            &services::disk::manager_disk_t::read_chunks_by_key,
                            exec_ctx,
                            kPgClass,
                            std::move(cls_keys),
                            components::operators::make_key_chunk(resource_, fk.child_table_oid),
                            std::pmr::vector<std::uint64_t>{resource_});
                        auto cls_batches_r = co_await std::move(fut_cls);
                        if (cls_batches_r.has_error()) {
                            set_error(cls_batches_r.error());
                            co_return;
                        }
                        auto& cls_batches = cls_batches_r.value();
                        if (cls_batches.empty() || cls_batches[0].size() == 0 ||
                            cls_batches[0].column_count() <= catalog::pg_class_col::relnamespace) {
                            std::string msg = "foreign key constraint \"";
                            msg += describe_constraint();
                            msg += "\": the referencing table (oid ";
                            msg += std::to_string(static_cast<unsigned>(fk.child_table_oid));
                            msg += ") has no readable pg_class row — the cascade it governs cannot be evaluated";
                            set_error(core::error_t{core::error_code_t::internal_error,
                                                    std::pmr::string{std::move(msg), resource_}});
                            co_return;
                        }
                        fk.child_collection_name =
                            std::string(cls_batches[0].get_value<std::string_view>(catalog::pg_class_col::relname, 0));
                        fk.child_database = "";
                        const auto ns_oid =
                            cls_batches[0].get_value<catalog::oid_t>(catalog::pg_class_col::relnamespace, 0);
                        std::pmr::vector<std::uint64_t> ns_keys(resource_);
                        ns_keys.emplace_back(catalog::pg_namespace_col::oid);
                        auto [_ns, fut_ns] =
                            actor_zeta::otterbrix::send(ctx->disk_address,
                                                        &services::disk::manager_disk_t::read_chunks_by_key,
                                                        exec_ctx,
                                                        kPgNamespace,
                                                        std::move(ns_keys),
                                                        components::operators::make_key_chunk(resource_, ns_oid),
                                                        std::pmr::vector<std::uint64_t>{resource_});
                        auto ns_batches_r = co_await std::move(fut_ns);
                        if (ns_batches_r.has_error()) {
                            set_error(ns_batches_r.error());
                            co_return;
                        }
                        auto& ns_batches = ns_batches_r.value();
                        if (ns_batches.empty() || ns_batches[0].size() == 0 ||
                            ns_batches[0].column_count() <= catalog::pg_namespace_col::nspname) {
                            std::string msg = "foreign key constraint \"";
                            msg += describe_constraint();
                            msg += "\": the referencing table \"";
                            msg += fk.child_collection_name;
                            msg += "\" names namespace oid ";
                            msg += std::to_string(static_cast<unsigned>(ns_oid));
                            msg += ", which has no readable pg_namespace row";
                            set_error(core::error_t{core::error_code_t::internal_error,
                                                    std::pmr::string{std::move(msg), resource_}});
                            co_return;
                        }
                        fk.child_schema = std::string(
                            ns_batches[0].get_value<std::string_view>(catalog::pg_namespace_col::nspname, 0));
                    }

                    // Unconditional push: the guards above already prove both name lists are non-empty here.
                    fks.push_back(std::move(fk));
                }
            }

            std::vector<catalog::unique_key_t> unique_groups;
            std::vector<std::string> pk_columns;
            if (!pending_uniques.empty()) {
                std::pmr::vector<std::uint64_t> attr_keys(resource_);
                attr_keys.emplace_back(catalog::pg_attribute_col::attrelid);
                auto [_u, fut_attr_u] =
                    actor_zeta::otterbrix::send(ctx->disk_address,
                                                &services::disk::manager_disk_t::read_chunks_by_key,
                                                exec_ctx,
                                                kPgAttribute,
                                                std::move(attr_keys),
                                                components::operators::make_key_chunk(resource_, table_oid),
                                                pg_attribute_key_cols(resource_));
                auto attr_batches_r = co_await std::move(fut_attr_u);
                if (attr_batches_r.has_error()) {
                    set_error(attr_batches_r.error());
                    co_return;
                }
                auto& attr_batches = attr_batches_r.value();

                for (auto& pending : pending_uniques) {
                    const auto& attoids = pending.attoids;
                    auto describe_key = [&]() {
                        std::string out = pending.is_pk ? "primary key constraint \"" : "unique constraint \"";
                        if (pending.constraint_name.empty()) {
                            out += "oid ";
                            out += std::to_string(static_cast<unsigned>(pending.constraint_oid));
                        } else {
                            out += pending.constraint_name;
                        }
                        out += '"';
                        return out;
                    };
                    if (!pending.conkey_readable || attoids.empty()) {
                        std::string msg = describe_key();
                        msg += pending.conkey_readable
                                   ? ": key column list is empty in pg_constraint.conkey — nothing to enforce"
                                   : ": key column list in pg_constraint.conkey cannot be read";
                        set_error(core::error_t{core::error_code_t::internal_error,
                                                std::pmr::string{std::move(msg), resource_}});
                        co_return;
                    }
                    std::vector<std::string> names;
                    names.reserve(attoids.size());
                    for (const auto& wanted_oid : attoids) {
                        for (auto& attr_chunk : attr_batches) {
                            bool found = false;
                            for (uint64_t ai = 0; ai < attr_chunk.size(); ++ai) {
                                if (attribute_row_is_dropped(attr_chunk, ai)) {
                                    continue;
                                }
                                auto row_attoid = attr_chunk.get_value<catalog::oid_t>(attr_at::attoid, ai);
                                if (row_attoid == wanted_oid) {
                                    names.emplace_back(
                                        std::string(attr_chunk.get_value<std::string_view>(attr_at::attname, ai)));
                                    found = true;
                                    break;
                                }
                            }
                            if (found) {
                                break;
                            }
                        }
                    }
                    // Dropping an unresolvable group would let the key stop existing while duplicates go in under it.
                    if (names.size() != attoids.size()) {
                        std::string msg = describe_key();
                        msg += ": key column list cannot be resolved — a column it is declared on has no "
                               "live pg_attribute row";
                        set_error(core::error_t{core::error_code_t::internal_error,
                                                std::pmr::string{std::move(msg), resource_}});
                        co_return;
                    }
                    if (pending.is_pk) {
                        pk_columns.insert(pk_columns.end(), names.begin(), names.end());
                    }
                    unique_groups.push_back(catalog::unique_key_t{pending.constraint_name, std::move(names)});
                }
            }

            entry.fks = std::move(fks);
            entry.check_exprs = std::move(check_exprs);
            entry.unique_constraints = std::move(unique_groups);
            entry.pk_columns = std::move(pk_columns);
            entry.constraint_oids = std::move(constraint_oids);
        }

        // 0-row sink output: the resolved data lives in the node's entries.
        output_ = make_operator_data(resource_, output_schema_, 0);
        mark_executed();
    }

} // namespace components::operators
