#include "operator_create_collection.hpp"

#include "scan/guard_chunk.hpp"

#include <components/context/context.hpp>
#include <services/disk/manager_disk.hpp>
#include <services/index/manager_index.hpp>

#include <vector>

namespace components::operators {

    operator_create_collection_t::operator_create_collection_t(std::pmr::memory_resource* resource,
                                                               log_t log,
                                                               components::catalog::oid_t table_oid,
                                                               components::catalog::oid_t namespace_oid,
                                                               qualified_name_t name,
                                                               table::storage_address_t address,
                                                               std::vector<table::column_definition_t> columns,
                                                               std::vector<catalog_write_t> catalog_writes)
        : read_write_operator_t(resource, std::move(log), operator_type::create_collection)
        , table_oid_(table_oid)
        , namespace_oid_(namespace_oid)
        , name_(std::move(name))
        , address_(std::move(address))
        , columns_(std::move(columns))
        , catalog_writes_(std::move(catalog_writes)) {}

    actor_zeta::unique_future<void> operator_create_collection_t::await_async_and_resume(pipeline::context_t* ctx) {
        // `columns_.empty()` (computed, relkind='g') mirrors the planner's own relkind definition
        // (planner.cpp rewrite_create_table) on the same list plan-gen copied here, so this flag and the
        // pg_class row written below cannot disagree. relkind cannot be scanned instead: the pg_class row
        // does not exist yet at this point.
        const auto exec_ctx = make_execution_context(ctx->session, ctx->txn, ctx->execution_context);
        const bool is_computed = columns_.empty();
        ctx->join_transaction(address_, table_oid_, true);
        auto [_c, cf] =
            actor_zeta::otterbrix::send<&services::disk::storage_contract::create_storage_disk>(address_,
                                                                                                exec_ctx,
                                                                                                table_oid_,
                                                                                                namespace_oid_,
                                                                                                name_,
                                                                                                std::move(columns_),
                                                                                                is_computed);
        auto created = co_await std::move(cf);
        if (created.has_error()) {
            set_error(created.error());
            mark_failed();
            co_return;
        }
        const bool awaits_publish = created.value().awaits_publish;
        if (auto foreign = check_awaits_publish(resource_, *ctx, address_, awaits_publish); foreign.contains_error()) {
            set_error(std::move(foreign));
            mark_failed();
            co_return;
        }
        if (awaits_publish) {
            // CREATE back-channel: record the storage oid this statement brought into
            // being so the COMMIT can publish it and a same-txn ABORT can drop it (a
            // CREATE inside a txn must be revertible until COMMIT). Mirror of the
            // operator_dynamic_cascade_delete drop back-channel; gated on a non-zero
            // txn id (autocommit/bootstrap txn 0 publishes inline, never accumulates).
            if (ctx->txn.transaction_id != 0) {
                ctx->created_storage_oids.push_back(table_oid_);
            }
            if (ctx->index_address != actor_zeta::address_t::empty_address()) {
                auto [_, f] = actor_zeta::otterbrix::send(ctx->index_address,
                                                          &services::index::manager_index_t::register_collection,
                                                          ctx->session,
                                                          table_oid_);
                co_await std::move(f);
            }
        } else {
            if (!created.value().rows.empty()) {
                ctx->host_rows.push_back(std::move(created.value().rows));
            }
        }

        // Write pg_catalog rows (pg_class, pg_attribute, pg_depend).
        // Two-phase: every append is independent (no iteration consumes the
        // previous result), so send all rows first then await in order.
        std::pmr::vector<actor_zeta::unique_future<core::result_wrapper_t<components::pg_catalog_append_range_t>>>
            append_futures(resource_);
        append_futures.reserve(catalog_writes_.size());
        for (auto& [tbl_oid, row] : catalog_writes_) {
            auto [_, f] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                      &services::disk::manager_disk_t::append_pg_catalog_row,
                                                      exec_ctx,
                                                      tbl_oid,
                                                      std::move(row));
            append_futures.push_back(std::move(f));
        }
        // A refused pg_class append leaves nothing the catalog can resolve as this table, so replies must be
        // checked for errors (a zero count alone just means nothing was asked to be written). Every future is
        // drained before acting on the first refusal.
        core::error_t append_error = core::error_t::no_error();
        for (auto& f : append_futures) {
            auto rng_r = co_await std::move(f);
            if (rng_r.has_error()) {
                if (!append_error.contains_error()) {
                    append_error = rng_r.error();
                }
                continue;
            }
            if (rng_r.value().count > 0)
                ctx->pg_catalog_appends.push_back(std::move(rng_r.value()));
        }
        if (append_error.contains_error() && !awaits_publish) {
            // The backend's CREATE is undone with the statement's transaction.
            set_error(std::move(append_error));
            mark_failed();
            co_return;
        }
        if (append_error.contains_error()) {
            // A refused catalog append (the name-uniqueness gate, a WAL refusal, ...) leaves the
            // storage created above ORPHANED: the failing fragment's back-channel is never lifted
            // into the abort tail, so nothing else tears it down. Undo this operator's own side
            // effects here, index-before-disk like the abort path; drop_storage tolerates an
            // unknown target, so a partially materialized CREATE is safe to remove.
            if (ctx->txn.transaction_id != 0 && !ctx->created_storage_oids.empty() &&
                ctx->created_storage_oids.back() == table_oid_) {
                ctx->created_storage_oids.pop_back();
            }
            if (ctx->index_address != actor_zeta::address_t::empty_address()) {
                auto [_u, uf] = actor_zeta::otterbrix::send(ctx->index_address,
                                                            &services::index::manager_index_t::unregister_collection,
                                                            ctx->session,
                                                            table_oid_);
                co_await std::move(uf);
            }
            {
                std::pmr::vector<components::catalog::oid_t> drop_oids{resource_};
                drop_oids.push_back(table_oid_);
                auto [_d, df] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                            &services::disk::manager_disk_t::drop_storage_many,
                                                            ctx->session,
                                                            std::move(drop_oids));
                co_await std::move(df);
            }
            set_error(std::move(append_error));
            mark_failed();
            co_return;
        }

        mark_executed();
    }

} // namespace components::operators
