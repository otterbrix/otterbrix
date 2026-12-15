#include "operator_alter_column_add.hpp"

#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <vector>

#include "alter_validators.hpp"

#include <components/catalog/alter_column_validators.hpp>
#include <components/catalog/ddl_metadata_builder.hpp>
#include <components/catalog/dependency_walker.hpp>
#include <components/catalog/helpers.hpp>
#include <components/catalog/system_table_schemas.hpp>
#include <components/context/context.hpp>
#include <components/vector/data_chunk.hpp>
#include <components/vector/vector_builders.hpp>
#include <services/disk/manager_disk.hpp>

namespace components::operators {

    namespace catalog = components::catalog;

    operator_alter_column_add_t::operator_alter_column_add_t(std::pmr::memory_resource* resource,
                                                             log_t log,
                                                             catalog::oid_t table_oid,
                                                             components::table::column_definition_t column,
                                                             catalog::oid_t attrdef_oid,
                                                             components::table::storage_address_t address)
        : read_write_operator_t(resource, std::move(log), operator_type::alter_column_add)
        , table_oid_(table_oid)
        , column_(std::move(column))
        , attrdef_oid_(attrdef_oid)
        , address_(std::move(address)) {}

    actor_zeta::unique_future<void> operator_alter_column_add_t::await_async_and_resume(pipeline::context_t* ctx) {
        components::execution_context_t exec_ctx{ctx->session, ctx->txn, {}};

        // Pre-execute validation: any failure co_returns an error cursor BEFORE
        // the first catalog mutation below, so a rejected ALTER leaves no trace.
        auto vc_fut = alter_validators::visible_column_names(resource_, ctx->disk_address, exec_ctx, table_oid_);
        auto visible_column_names_r = co_await std::move(vc_fut);
        if (visible_column_names_r.has_error()) {
            // The duplicate-column check below cannot run on a read that failed;
            // passing an empty list would silently approve the ALTER.
            set_error(visible_column_names_r.error());
            co_return;
        }
        auto& visible_column_names = visible_column_names_r.value();
        auto ec_dup =
            components::catalog::alter_column_validators::validate_column_not_duplicate(resource_,
                                                                                        visible_column_names,
                                                                                        std::string(column_.name()));
        if (ec_dup.contains_error()) {
            set_error(std::move(ec_dup));
            co_return;
        }

        auto ec_type =
            components::catalog::alter_column_validators::validate_default_value_type(resource_,
                                                                                      column_.type(),
                                                                                      column_.default_value_opt());
        if (ec_type.contains_error()) {
            set_error(std::move(ec_type));
            co_return;
        }

        // scan pg_attribute for max(attnum) for this table.
        constexpr catalog::oid_t pg_attr_oid = catalog::well_known_oid::pg_attribute_table;
        std::pmr::vector<std::uint64_t> pa_keys(resource_);
        pa_keys.emplace_back(catalog::pg_attribute_col::attrelid);
        auto [_pa, paf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                      &services::disk::manager_disk_t::read_chunks_by_key,
                                                      exec_ctx,
                                                      pg_attr_oid,
                                                      std::move(pa_keys),
                                                      components::operators::make_key_chunk(resource_, table_oid_),
                                                      std::pmr::vector<std::uint64_t>{resource_});
        auto attr_batches_r = co_await std::move(paf);
        if (attr_batches_r.has_error()) {
            // A failed pg_attribute read is not a miss; treating it as one lets the
            // operation proceed on data that was never read.
            set_error(attr_batches_r.error());
            co_return;
        }
        auto& attr_batches = attr_batches_r.value();
        std::int32_t next_attnum = 1;
        for (auto& chunk : attr_batches) {
            if (chunk.column_count() < 5)
                continue;
            for (uint64_t i = 0; i < chunk.size(); ++i) {
                if (chunk.is_null(4, i))
                    continue;
                auto n = chunk.get_value<std::int32_t>(4, i);
                if (n >= next_attnum)
                    next_attnum = n + 1;
            }
        }

        // The planner gave the column its attoid with the statement's oid batch (a backend's add_storage_column
        // gets it before the row is written).
        const auto attoid = column_.attoid();
        if (attoid == catalog::INVALID_OID) [[unlikely]] {
            std::fprintf(stderr, "operator_alter_column_add: column %s has no attoid\n", column_.name().c_str());
            assert(false && "operator_alter_column_add: the planner's oid allocation was skipped");
            std::abort();
        }

        const std::string typspec = catalog::encode_type_spec(column_.type());
        const bool has_default = catalog::stores_attrdef(column_);
        std::string adbin;
        if (has_default) {
            if (attrdef_oid_ == catalog::INVALID_OID) [[unlikely]] {
                std::fprintf(stderr,
                             "operator_alter_column_add: column %s has no pg_attrdef oid\n",
                             column_.name().c_str());
                assert(false && "operator_alter_column_add: the planner's oid allocation was skipped");
                std::abort();
            }
            // A DEFAULT that cannot be persisted fails the ALTER here, before any
            // catalog row is written — never a column that claims a default it has lost.
            auto encoded = catalog::encode_adbin(resource_, column_.default_value());
            if (encoded.has_error()) {
                set_error(encoded.error());
                co_return;
            }
            adbin = std::move(encoded.value());
        }
        const auto att_type = catalog::pg_attribute_type_of(column_.type(), column_.atttypid());
        const catalog::oid_t atttypid = att_type.atttypid;
        // commit_id columns are placeholder-0; a backfill marker (below) patches
        // them post-commit, since the commit_id isn't allocated until COMMIT
        // (see pg_catalog_swap.hpp). The row's own MVCC insert_id is still the
        // executing txn_id, so even pre-backfill it filters correctly.
        auto att_row = catalog::build_pg_attribute_row(resource_,
                                                       attoid,
                                                       table_oid_,
                                                       std::string(column_.name()),
                                                       att_type,
                                                       next_attnum,
                                                       column_.is_not_null(),
                                                       has_default,
                                                       /*is_dropped=*/false,
                                                       typspec,
                                                       /*added_at_commit_id=*/0,
                                                       /*dropped_at_commit_id=*/0);
        auto [_w, wf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                    &services::disk::manager_disk_t::append_pg_catalog_row,
                                                    exec_ctx,
                                                    pg_attr_oid,
                                                    std::move(att_row));
        auto rng_r = co_await std::move(wf);
        if (rng_r.has_error()) {
            // The pg_attribute row IS the added column. Refused, ALTER TABLE ADD COLUMN added
            // nothing and must say so.
            set_error(rng_r.error());
            mark_failed();
            co_return;
        }
        auto rng = std::move(rng_r.value());
        // The column depends on its type, as CREATE TABLE writes it: DROP TYPE refuses or cascades to it.
        if (atttypid != catalog::INVALID_OID) {
            auto dep_row = catalog::build_pg_depend_row(resource_,
                                                        catalog::well_known_oid::pg_attribute_table,
                                                        attoid,
                                                        catalog::well_known_oid::pg_type_table,
                                                        atttypid,
                                                        catalog::deptype::normal);
            auto [_dw, dwf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                          &services::disk::manager_disk_t::append_pg_catalog_row,
                                                          exec_ctx,
                                                          catalog::well_known_oid::pg_depend_table,
                                                          std::move(dep_row));
            auto dep_r = co_await std::move(dwf);
            if (dep_r.has_error()) {
                if (rng.count > 0) {
                    ctx->pg_catalog_appends.push_back(std::move(rng));
                }
                set_error(dep_r.error());
                mark_failed();
                co_return;
            }
            if (dep_r.value().count > 0) {
                ctx->pg_catalog_appends.push_back(std::move(dep_r.value()));
            }
        }
        if (rng.count > 0) {
            ctx->pg_catalog_appends.push_back(std::move(rng));
        }
        if (has_default) {
            for (auto& write :
                 catalog::build_attrdef_writes(resource_, attrdef_oid_, table_oid_, attoid, next_attnum, adbin)) {
                auto [_aw, awf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                              &services::disk::manager_disk_t::append_pg_catalog_row,
                                                              exec_ctx,
                                                              write.table_oid,
                                                              std::move(write.row));
                auto appended = co_await std::move(awf);
                if (appended.has_error()) {
                    set_error(appended.error());
                    mark_failed();
                    co_return;
                }
                if (appended.value().count > 0) {
                    ctx->pg_catalog_appends.push_back(std::move(appended.value()));
                }
            }
        }
        std::optional<components::vector::vector_t> stored_default;
        if (column_.has_default_value()) {
            stored_default = components::vector::make_constant_copy(resource_, column_.default_value());
        }
        components::table::column_definition_t stored{std::string(column_.name()),
                                                      column_.type(),
                                                      column_.is_not_null(),
                                                      std::move(stored_default)};
        stored.set_attoid(attoid);
        stored.set_atttypid(atttypid);
        components::execution_context_t add_ctx{ctx->session,
                                                ctx->txn,
                                                ctx->execution_context.timezone_offset,
                                                table_oid_};
        ctx->join_transaction(address_, table_oid_, true);
        auto [_a, af] =
            actor_zeta::otterbrix::send<&services::disk::storage_contract::add_storage_column>(address_,
                                                                                               add_ctx,
                                                                                               table_oid_,
                                                                                               std::move(stored));
        auto added = co_await std::move(af);
        if (added.has_error()) {
            set_error(added.error());
            mark_failed();
            co_return;
        }
        if (!added.value().awaits_publish) {
            if (!added.value().rows.empty()) {
                ctx->host_rows.push_back(std::move(added.value().rows));
            }
            mark_executed();
            co_return;
        }
        {
            // Backfill added_at_commit_id on this row, keyed by attoid.
            ctx->pg_attribute_commit_id_backfills.push_back(components::pg_attribute_commit_id_backfill_t{
                attoid,
                components::pg_attribute_commit_id_backfill_t::kind_t::added_at,
                // Delivers this column's identity to the storage agent, which can't read pg_attribute itself:
                // manager_disk_t::update_pg_attribute_commit_id_fields uses table/attname to park the attoid
                // on the owning agent before the first INSERT materialises the column.
                table_oid_,
                std::string(column_.name()),
                std::string{}});
        }

        mark_executed();
    }

} // namespace components::operators
