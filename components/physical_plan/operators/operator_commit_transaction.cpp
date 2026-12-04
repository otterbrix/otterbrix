#include "operator_commit_transaction.hpp"

#include <components/catalog/helpers.hpp>
#include <components/catalog/unique_key.hpp>
#include <components/context/context.hpp>
#include <components/context/execution_context.hpp>
#include <components/physical_plan/operators/operator_dynamic_cascade_delete.hpp>
#include <components/physical_plan/operators/operator_fk_cascade.hpp>
#include <components/physical_plan/operators/operator_fk_check.hpp>
#include <components/physical_plan/operators/operator_unique_constraint.hpp>
#include <components/physical_plan/operators/transaction_teardown.hpp>
#include <services/disk/manager_disk.hpp>
#include <services/dispatcher/dispatcher.hpp>
#include <services/dispatcher/txn_messages.hpp>
#include <services/index/manager_index.hpp>
#include <services/wal/manager_wal_replicate.hpp>

#include <algorithm>
#include <atomic>
#include <iterator>
#include <map>
#include <set>
#include <vector>

namespace components::operators {

#ifdef DEV_MODE
    namespace {
        std::atomic<void (*)()> g_after_publish_hook{nullptr};
    } // namespace

    void dev_set_after_publish_hook(void (*hook)()) noexcept { g_after_publish_hook.store(hook); }
#endif

    namespace {
        std::pmr::set<components::catalog::oid_t> tables_to_prepare(const components::table::txn_abort_drain_t& undo,
                                                                    std::pmr::memory_resource* resource) {
            std::pmr::set<components::catalog::oid_t> tables{undo.base_append_tables.begin(),
                                                             undo.base_append_tables.end(),
                                                             resource};
            tables.insert(undo.column_stamped_tables.begin(), undo.column_stamped_tables.end());
            return tables;
        }
    } // namespace

    // Handles COMMIT only; ROLLBACK and statement-failure abort go through operator_abort_transaction_t.

    operator_commit_transaction_t::operator_commit_transaction_t(std::pmr::memory_resource* resource, log_t log)
        : read_write_operator_t(resource, std::move(log), operator_type::commit_transaction) {}

    void operator_commit_transaction_t::set_input(services::dispatcher::txn_commit_drain_t drain,
                                                  commit_checks_t checks) {
        drain_ = std::move(drain);
        checks_ = std::move(checks);
    }

    actor_zeta::unique_future<void> operator_commit_transaction_t::await_async_and_resume(pipeline::context_t* ctx) {
        // Must NOT call publish() here — that ProcArray barrier is deferred until after storage_publish_*/WAL.
        components::table::transaction_data txn_data{0, 0};
        std::vector<components::pg_catalog_append_range_t> swap_appends;
        std::set<components::catalog::oid_t> swap_deletes;
        std::vector<components::pg_attribute_commit_id_backfill_t> swap_backfills;
        std::vector<components::pg_catalog_append_range_t> base_appends;
        std::set<components::catalog::oid_t> base_delete_tables;
        std::vector<components::catalog::oid_t> dropped_storage_oids;
        std::vector<components::table::created_index_t> created_indexes;
        components::table::commit_view_t commit_view;
        std::vector<components::table::referenced_delete_t> referenced_deletes;

        core::error_t late_drop = core::error_t::no_error();
        if (drain_.txn.transaction_id != 0 && drain_.commit_id > 0 && !drain_.commit_view.snapshot_is_current &&
            !drain_.dropped_objects.empty() && ctx->disk_address != actor_zeta::address_t::empty_address()) {
            late_drop = co_await drop_late_dependents_(ctx);
        }
        // Until the WAL marker, the only record of this transaction's writes: the drain emptied it.
        components::table::txn_abort_drain_t undo = undo_of_commit(drain_);
        txn_data = drain_.txn;
        swap_appends = std::move(drain_.swap_appends);
        swap_deletes = std::move(drain_.swap_deletes);
        swap_backfills = std::move(drain_.swap_backfills);
        base_appends = std::move(drain_.base_appends);
        base_delete_tables = std::move(drain_.base_delete_tables);
        dropped_storage_oids = std::move(drain_.dropped_storage_oids);
        created_indexes = std::move(drain_.created_indexes);
        commit_view = std::move(drain_.commit_view);
        referenced_deletes = std::move(drain_.referenced_deletes);
        commit_id_ = drain_.commit_id;

        ctx->committed_id = commit_id_;

        bool prepares = txn_data.transaction_id != 0 && commit_id_ > 0 &&
                        ctx->disk_address != actor_zeta::address_t::empty_address();
        if (checks_.refusal.contains_error()) {
            co_await refuse_(ctx, std::move(undo), std::move(checks_.refusal));
            co_return;
        }
        if (late_drop.contains_error()) {
            co_await refuse_(ctx, std::move(undo), std::move(late_drop));
            co_return;
        }
        if (prepares && !commit_view.snapshot_is_current) {
            if (auto refused = co_await check_dependency_targets_(ctx, commit_view.snapshot, undo.swap_appends);
                refused.contains_error()) {
                co_await refuse_(ctx, std::move(undo), std::move(refused));
                co_return;
            }
        }
        if (prepares) {
            if (auto refused =
                    co_await check_constraints_(ctx, commit_view.snapshot, undo.base_appends, referenced_deletes);
                refused.contains_error()) {
                co_await refuse_(ctx, std::move(undo), std::move(refused));
                co_return;
            }
        }
        auto prepared_tables = tables_to_prepare(undo, resource_);
        if (prepares && !prepared_tables.empty()) {
            auto [_pr, prf] = actor_zeta::otterbrix::send<&services::disk::storage_contract::storage_prepare>(
                ctx->disk_storage(),
                components::execution_context_t{ctx->session, txn_data, ctx->execution_context.timezone_offset},
                prepared_tables);
            if (auto refused = co_await std::move(prf); refused.contains_error()) {
                co_await refuse_(ctx, std::move(undo), std::move(refused));
                co_return;
            }
        }

        // ORDERING INVARIANT: only prepare above, and the index insert-commit, the backfill and the WAL marker
        // below, can still discard commit_id (refuse_); every later step only stamps/publishes an already-durable commit,
        // so leaking commit_id_ past the WAL marker floors visible_to_all_locked() and stalls compact()/GC forever.
        std::pmr::set<components::catalog::oid_t> append_oid_set{resource_};
        for (const auto& r : base_appends) {
            append_oid_set.insert(r.table_oid);
        }
        std::pmr::vector<components::catalog::oid_t> base_append_oids{append_oid_set.begin(),
                                                                      append_oid_set.end(),
                                                                      resource_};
        std::pmr::vector<components::catalog::oid_t> base_delete_table_oids{base_delete_tables.begin(),
                                                                            base_delete_tables.end(),
                                                                            resource_};

        std::pmr::set<components::catalog::oid_t> index_commit_oid_set{append_oid_set.begin(),
                                                                       append_oid_set.end(),
                                                                       resource_};
        for (const auto& created : created_indexes) {
            index_commit_oid_set.insert(created.table_oid);
        }
        std::pmr::vector<components::catalog::oid_t> index_publish_oids{resource_};
        {
            std::pmr::set<components::catalog::oid_t> publish_set{index_commit_oid_set, resource_};
            publish_set.insert(base_delete_tables.begin(), base_delete_tables.end());
            index_publish_oids.assign(publish_set.begin(), publish_set.end());
        }
        if (ctx->index_address != actor_zeta::address_t::empty_address() && txn_data.transaction_id != 0 &&
            commit_id_ > 0 && !index_commit_oid_set.empty()) {
            std::pmr::vector<components::catalog::oid_t> index_commit_oids{index_commit_oid_set.begin(),
                                                                           index_commit_oid_set.end(),
                                                                           resource_};
            auto [_ic, icf] = actor_zeta::otterbrix::send(
                ctx->index_address,
                &services::index::manager_index_t::commit_inserts,
                components::execution_context_t{ctx->session, txn_data, ctx->execution_context.timezone_offset},
                std::move(index_commit_oids),
                commit_id_);
            core::error_t result = co_await std::move(icf);
            if (result.contains_error()) {
                co_await refuse_(ctx, std::move(undo), std::move(result));
                co_return;
            }
        }

        // Tables whose COLUMN SET this transaction changed
        std::pmr::set<components::catalog::oid_t> column_stamped_tables{resource_};
        for (const auto& b : swap_backfills) {
            if (auto table_oid = b.column_stamped_table(); table_oid != components::catalog::INVALID_OID) {
                column_stamped_tables.insert(table_oid);
            }
        }
        // RENAME markers are kept OUT of the batch below: renaming preserves added_at_commit_id.
        std::pmr::vector<components::pg_attribute_commit_id_backfill_t> column_renames{resource_};
        for (const auto& b : swap_backfills) {
            if (b.kind == components::pg_attribute_commit_id_backfill_t::kind_t::storage_rename &&
                !b.release_attname.empty() && !b.rename_to_attname.empty() &&
                b.release_table_oid != components::catalog::INVALID_OID) {
                column_renames.push_back(b);
            }
        }
        std::pmr::vector<components::pg_attribute_commit_id_backfill_t> backfill_markers{resource_};
        backfill_markers.reserve(swap_backfills.size());
        for (auto& b : swap_backfills) {
            if (b.kind != components::pg_attribute_commit_id_backfill_t::kind_t::storage_rename &&
                b.kind != components::pg_attribute_commit_id_backfill_t::kind_t::not_null_at) {
                backfill_markers.push_back(std::move(b));
            }
        }
        swap_backfills.clear();

        // Has to be done before writing to WAL
        std::vector<components::pg_catalog_append_range_t> backfill_appends;
        if (!backfill_markers.empty() && commit_id_ > 0 &&
            ctx->disk_address != actor_zeta::address_t::empty_address()) {
            components::execution_context_t backfill_ctx{ctx->session, txn_data, {}};
            const auto backfill_count = backfill_markers.size();
            auto [_b, bf] =
                actor_zeta::otterbrix::send(ctx->disk_address,
                                            &services::disk::manager_disk_t::update_pg_attribute_commit_id_fields,
                                            backfill_ctx,
                                            std::move(backfill_markers),
                                            commit_id_);
            auto backfill_result = co_await std::move(bf);
            backfill_appends = std::move(backfill_result.appended);
            // The backfill is an UPDATE of pg_attribute under this transaction
            undo.swap_appends.insert(undo.swap_appends.end(), backfill_appends.begin(), backfill_appends.end());
            undo.pg_catalog_delete_tables.insert(components::catalog::well_known_oid::pg_attribute_table);
            if (backfill_result.refusal.contains_error()) {
                co_await refuse_(ctx, std::move(undo), std::move(backfill_result.refusal));
                co_return;
            }
            trace(log_,
                  "operator_commit_transaction: stamped {} pg_attribute backfill marker(s) for txn {} "
                  "commit_id {}, appending {} range(s) to the publish set",
                  backfill_count,
                  txn_data.transaction_id,
                  commit_id_,
                  backfill_appends.size());
        }

        // A backend that wrote commits its part now: the last step that may refuse before the WAL marker. Once it
        // has, it gets nothing more but its release (an outcome the marker then loses is in doubt, #663).
        if (commit_id_ > 0) {
            for (auto& participant : undo.participants) {
                if (!participant.wrote || participant.address.empty()) {
                    continue;
                }
                auto [_hp, hpf] = actor_zeta::otterbrix::send<&services::disk::storage_contract::storage_prepare>(
                    participant.address,
                    components::execution_context_t{ctx->session, txn_data, ctx->execution_context.timezone_offset},
                    std::pmr::set<components::catalog::oid_t>{participant.tables.begin(),
                                                              participant.tables.end(),
                                                              resource_});
                if (auto refused = co_await std::move(hpf); refused.contains_error()) {
                    co_await refuse_(ctx, std::move(undo), std::move(refused));
                    co_return;
                }
                prepared_participants_.push_back(participant.address);
            }
        }

        // The single durable commit point and the last step that can still fail.
        if (ctx->wal_address != actor_zeta::address_t::empty_address() && commit_id_ > 0 &&
            (is_ddl_commit_ ? txn_id_ != 0 : txn_data.transaction_id != 0)) {
            const std::uint64_t marker_txn_id = is_ddl_commit_ ? txn_id_ : txn_data.transaction_id;
            const components::catalog::oid_t marker_db_oid =
                is_ddl_commit_ ? database_oid_ : components::catalog::well_known_oid::main_database;
            auto [_w, wf] = actor_zeta::otterbrix::send(ctx->wal_address,
                                                        &services::wal::manager_wal_replicate_t::commit_txn,
                                                        ctx->session,
                                                        marker_txn_id,
                                                        services::wal::wal_sync_mode::FULL,
                                                        marker_db_oid,
                                                        commit_id_);
            // A refused fsync here is still a clean abort — commit_id is stamped nowhere yet, and the WAL takes the
            // marker back out of the journal (or refuses every later write when it cannot).
            if (auto commit_result = co_await std::move(wf); commit_result.has_error()) {
                co_await refuse_(ctx, std::move(undo), commit_result.error());
                co_return;
            }
        }

        // A DROP tombstone is keyed by transaction_id, but GC compares against commit_id, so remap it now.
        if (!dropped_storage_oids.empty() && txn_data.transaction_id != 0 && commit_id_ > 0) {
            if (ctx->disk_address != actor_zeta::address_t::empty_address()) {
                auto [_sd, sdf] =
                    actor_zeta::otterbrix::send(ctx->disk_address,
                                                &services::disk::manager_disk_t::storage_dropped_committed,
                                                ctx->session,
                                                txn_data.transaction_id,
                                                commit_id_);
                co_await std::move(sdf);
            }
            if (ctx->index_address != actor_zeta::address_t::empty_address()) {
                auto [_td, tdf] =
                    actor_zeta::otterbrix::send(ctx->index_address,
                                                &services::index::manager_index_t::table_dropped_committed,
                                                ctx->session,
                                                txn_data.transaction_id,
                                                commit_id_);
                co_await std::move(tdf);
            }
        }

        // Sits below the WAL marker: queues a deferred_delete_t stamped with commit_id, swept later.
        if (ctx->index_address != actor_zeta::address_t::empty_address() && txn_data.transaction_id != 0 &&
            commit_id_ > 0 && !base_delete_table_oids.empty()) {
            std::pmr::vector<components::catalog::oid_t> delete_oids{base_delete_table_oids.begin(),
                                                                     base_delete_table_oids.end(),
                                                                     resource_};
            auto [_dc, dcf] = actor_zeta::otterbrix::send(
                ctx->index_address,
                &services::index::manager_index_t::commit_deletes,
                components::execution_context_t{ctx->session, txn_data, ctx->execution_context.timezone_offset},
                std::move(delete_oids),
                commit_id_);
            if (core::error_t result = co_await std::move(dcf); result.contains_error()) {
                error(log_,
                      "operator_commit_transaction: commit_deletes reported an error for txn {} commit_id {} — "
                      "the contract says it cannot ({}); the commit marker is already durable, so the publish "
                      "below proceeds and the deferred index erase is the thing that was lost",
                      txn_data.transaction_id,
                      commit_id_,
                      result.what);
            }
        }

        // Stamps the ordered indexes' entries in memory; a refused flush leaves the stamps for the next flush.
        if (ctx->index_address != actor_zeta::address_t::empty_address() && txn_data.transaction_id != 0 &&
            commit_id_ > 0 && !index_publish_oids.empty()) {
            auto [_pc, pcf] = actor_zeta::otterbrix::send(
                ctx->index_address,
                &services::index::manager_index_t::publish_commit,
                components::execution_context_t{ctx->session, txn_data, ctx->execution_context.timezone_offset},
                std::move(index_publish_oids),
                commit_id_);
            if (core::error_t result = co_await std::move(pcf); result.contains_error()) {
                error(log_,
                      "operator_commit_transaction: publish_commit reported an error for txn {} commit_id {} ({}); "
                      "the commit marker is already durable, so the publish below proceeds",
                      txn_data.transaction_id,
                      commit_id_,
                      result.what);
            }
        }

        // Flips MVCC state — the only step allowed to stamp commit_id on live rows, since it runs after WAL sync.
        if (txn_data.transaction_id != 0 && commit_id_ > 0 &&
            ctx->disk_address != actor_zeta::address_t::empty_address()) {
            components::execution_context_t swap_ctx{ctx->session, txn_data, {}};
            std::vector<components::pg_catalog_append_range_t> all_appends = std::move(swap_appends);
            all_appends.insert(all_appends.end(),
                               std::make_move_iterator(base_appends.begin()),
                               std::make_move_iterator(base_appends.end()));
            all_appends.insert(all_appends.end(),
                               std::make_move_iterator(backfill_appends.begin()),
                               std::make_move_iterator(backfill_appends.end()));
            if (!all_appends.empty()) {
                auto [_a, af] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                            &services::disk::manager_disk_t::storage_publish_commits,
                                                            swap_ctx,
                                                            commit_id_,
                                                            std::move(all_appends));
                co_await std::move(af);
            }
            std::set<components::catalog::oid_t> all_deletes = std::move(swap_deletes);
            all_deletes.insert(base_delete_tables.begin(), base_delete_tables.end());
            if (!backfill_appends.empty()) {
                all_deletes.insert(components::catalog::well_known_oid::pg_attribute_table);
            }
            if (!all_deletes.empty()) {
                auto [_d, df] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                            &services::disk::manager_disk_t::storage_publish_deletes,
                                                            swap_ctx,
                                                            commit_id_,
                                                            std::move(all_deletes));
                co_await std::move(df);
            }
        }

        // Must be the LAST step: everything above is already durable, so a crash before this can't lose a commit.
        uint64_t compact_watermark = 0;
        if (commit_id_ > 0 && ctx->current_message_sender != actor_zeta::address_t::empty_address()) {
            auto [_p, pf] = actor_zeta::otterbrix::send(ctx->current_message_sender,
                                                        &services::dispatcher::manager_dispatcher_t::txn_publish_msg,
                                                        commit_id_);
            compact_watermark = co_await std::move(pf);
#ifdef DEV_MODE
            if (auto* hook = g_after_publish_hook.exchange(nullptr)) {
                hook();
            }
#endif
        }

        // Physical DROP happens only now, past the publish barrier; indexes are unregistered and awaited before
        // storage drops, since the two managers are separate mailboxes and FIFO alone doesn't order them.
        if (commit_id_ > 0 && !dropped_storage_oids.empty()) {
            if (ctx->index_address != actor_zeta::address_t::empty_address()) {
                std::pmr::vector<actor_zeta::unique_future<void>> unregister_futures{resource_};
                unregister_futures.reserve(dropped_storage_oids.size());
                for (auto oid : dropped_storage_oids) {
                    auto [_u, uf] =
                        actor_zeta::otterbrix::send(ctx->index_address,
                                                    &services::index::manager_index_t::unregister_collection,
                                                    ctx->session,
                                                    oid);
                    unregister_futures.push_back(std::move(uf));
                }
                for (auto& uf : unregister_futures) {
                    co_await std::move(uf);
                }
            }
            if (ctx->disk_address != actor_zeta::address_t::empty_address()) {
                std::pmr::vector<components::catalog::oid_t> drop_oids{dropped_storage_oids.begin(),
                                                                       dropped_storage_oids.end(),
                                                                       resource_};
                auto [_d, df] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                            &services::disk::manager_disk_t::drop_storage_many,
                                                            ctx->session,
                                                            std::move(drop_oids));
                co_await std::move(df);
            }
        }

        if (commit_id_ > 0 && !column_stamped_tables.empty() &&
            ctx->disk_address != actor_zeta::address_t::empty_address()) {
            const auto tables = column_stamped_tables.size();
            components::execution_context_t stamp_ctx{ctx->session, txn_data, {}};
            auto [_cs, csf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                          &services::disk::manager_disk_t::publish_column_stamps,
                                                          stamp_ctx,
                                                          commit_id_,
                                                          std::move(column_stamped_tables));
            co_await std::move(csf);
            trace(log_,
                  "operator_commit_transaction: published the column stamps of {} table(s) at commit_id {}",
                  tables,
                  commit_id_);
        }

        if (prepares && !prepared_tables.empty()) {
            auto [_rl, rlf] = actor_zeta::otterbrix::send<&services::disk::storage_contract::storage_release_prepared>(
                ctx->disk_storage(),
                components::execution_context_t{ctx->session, txn_data, ctx->execution_context.timezone_offset},
                std::move(prepared_tables));
            co_await std::move(rlf);
        }
        co_await release_participants_(ctx, undo.txn, undo.participants);

        // Storage indexes columns BY NAME, so the copy must be renamed too or the next INSERT hits a stale name.
        if (commit_id_ > 0 && !column_renames.empty() && ctx->disk_address != actor_zeta::address_t::empty_address()) {
            for (const auto& rename : column_renames) {
                auto [_rn, rnf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                              &services::disk::manager_disk_t::rename_storage_column,
                                                              ctx->session,
                                                              rename.release_table_oid,
                                                              rename.release_attname,
                                                              rename.rename_to_attname);
                auto renamed = co_await std::move(rnf);
                if (renamed.has_error()) {
                    error(log_,
                          "operator_commit_transaction: renaming column '{}' -> '{}' of oid {} in the storage failed "
                          "for commit_id {} ({}); the commit is already durable and published, so refusing would "
                          "report a committed transaction as failed",
                          rename.release_attname,
                          rename.rename_to_attname,
                          static_cast<unsigned>(rename.release_table_oid),
                          commit_id_,
                          renamed.error().what);
                    continue;
                }
                trace(log_,
                      "operator_commit_transaction: renamed column '{}' -> '{}' of oid {} — {} (commit_id {})",
                      rename.release_attname,
                      rename.rename_to_attname,
                      static_cast<unsigned>(rename.release_table_oid),
                      renamed.value() ? "storage schema updated" : "storage never carried it",
                      commit_id_);
            }
        }

        // Gated on !base_delete_table_oids.empty(): an append-only commit produces zero dead rows to compact.
        if (ctx->disk_address != actor_zeta::address_t::empty_address() && commit_id_ > 0 &&
            !base_delete_table_oids.empty()) {
            std::pmr::vector<components::catalog::oid_t> compact_oids{resource_};
            compact_oids.reserve(base_append_oids.size() + base_delete_table_oids.size());
            std::set_union(base_append_oids.begin(),
                           base_append_oids.end(),
                           base_delete_table_oids.begin(),
                           base_delete_table_oids.end(),
                           std::back_inserter(compact_oids));
            // compact() shifts row positions; index engines hold POSITIONAL refs, so indexed tables are filtered out.
            std::pmr::vector<components::catalog::oid_t> safe_oids{resource_};
            if (ctx->index_address != actor_zeta::address_t::empty_address()) {
                auto [_ti, tif] = actor_zeta::otterbrix::send(ctx->index_address,
                                                              &services::index::manager_index_t::tables_without_indexes,
                                                              ctx->session,
                                                              std::move(compact_oids));
                safe_oids = co_await std::move(tif);
            } else {
                safe_oids = std::move(compact_oids);
            }
            if (!safe_oids.empty()) {
                auto [_mc, mcf] =
                    actor_zeta::otterbrix::send(ctx->disk_address,
                                                &services::disk::manager_disk_t::maybe_cleanup_many,
                                                components::execution_context_t{ctx->session,
                                                                                txn_data,
                                                                                ctx->execution_context.timezone_offset,
                                                                                components::catalog::INVALID_OID},
                                                std::move(safe_oids),
                                                compact_watermark);
                co_await std::move(mcf);
            }
        }

        // No row output: success surfaces via mark_executed(); commit_id already rode via ctx->committed_id.
        output_ = nullptr;
        mark_executed();
        co_return;
    }

    // commit was aborted higher up, but storage still have to know about it
    actor_zeta::unique_future<void> operator_commit_transaction_t::refuse_(pipeline::context_t* ctx,
                                                                           components::table::txn_abort_drain_t undo,
                                                                           core::error_t refusal) {
        if (ctx->current_message_sender != actor_zeta::address_t::empty_address()) {
            auto [_dx, dxf] = actor_zeta::otterbrix::send(ctx->current_message_sender,
                                                          &services::dispatcher::manager_dispatcher_t::txn_discard_msg,
                                                          commit_id_);
            co_await std::move(dxf);
        }
        // Released before the revert: the stamps it undoes must not still count as standing.
        if (undo.txn.transaction_id != 0 && ctx->disk_address != actor_zeta::address_t::empty_address()) {
            auto [_rl, rlf] = actor_zeta::otterbrix::send<&services::disk::storage_contract::storage_release_prepared>(
                ctx->disk_storage(),
                components::execution_context_t{ctx->session, undo.txn, ctx->execution_context.timezone_offset},
                tables_to_prepare(undo, resource_));
            co_await std::move(rlf);
        }
        // A backend that already committed its part gets nothing but its release; every other one rolls back.
        std::vector<components::table::participant_t> committed;
        std::erase_if(undo.participants, [this, &committed](const components::table::participant_t& participant) {
            const auto prepared = std::find_if(prepared_participants_.begin(),
                                               prepared_participants_.end(),
                                               [&participant](const table::storage_address_t& address) {
                                                   return address.same_storage(participant.address);
                                               });
            if (prepared != prepared_participants_.end()) {
                committed.push_back(participant);
                return true;
            }
            return false;
        });
        const auto undo_txn = undo.txn;
        co_await revert_transaction(resource_, ctx, log(), std::move(undo));
        co_await release_participants_(ctx, undo_txn, committed);
        set_error(std::move(refusal));
        co_return;
    }

    actor_zeta::unique_future<void> operator_commit_transaction_t::release_participants_(
        pipeline::context_t* ctx,
        components::table::transaction_data txn,
        const std::vector<components::table::participant_t>& participants) {
        for (const auto& participant : participants) {
            if (participant.address.empty()) {
                continue;
            }
            auto [_rl, rlf] = actor_zeta::otterbrix::send<&services::disk::storage_contract::storage_release_prepared>(
                participant.address,
                components::execution_context_t{ctx->session, txn, ctx->execution_context.timezone_offset},
                std::pmr::set<components::catalog::oid_t>{participant.tables.begin(),
                                                          participant.tables.end(),
                                                          resource_});
            co_await std::move(rlf);
        }
    }

    actor_zeta::unique_future<core::error_t> operator_commit_transaction_t::check_constraints_(
        pipeline::context_t* ctx,
        const components::table::transaction_data& commit_snapshot,
        const std::vector<components::pg_catalog_append_range_t>& appends,
        const std::vector<components::table::referenced_delete_t>& referenced_deletes) {
        pipeline::context_t check_ctx(ctx->parameters, ctx->disk_address, ctx->index_address, ctx->wal_address);
        check_ctx.session = ctx->session;
        check_ctx.txn = commit_snapshot;
        check_ctx.execution_context = ctx->execution_context;
        check_ctx.runner = ctx->runner;

        for (auto& table : checks_.outgoing) {
            if (table.unique_constraints.empty() && table.fks.empty()) {
                continue;
            }
            std::pmr::vector<int64_t> rows(resource_);
            for (const auto& range : appends) {
                if (range.table_oid != table.table_oid) {
                    continue;
                }
                for (uint64_t offset = 0; offset < range.count; ++offset) {
                    rows.push_back(range.start_row + static_cast<int64_t>(offset));
                }
            }
            if (rows.empty()) {
                continue;
            }
            chunks_vector_t fetched(resource_);
            if (auto fetch_error = co_await fetch_rows_(&check_ctx,
                                                        table.table_oid,
                                                        rows,
                                                        components::table::fetch_visibility_t::SNAPSHOT,
                                                        &fetched);
                fetch_error.contains_error()) {
                co_return fetch_error;
            }
            // Every appended row was deleted by this transaction, and can not break constraint
            if (fetched.empty()) {
                continue;
            }
            if (!table.unique_constraints.empty()) {
                boost::intrusive_ptr<operator_unique_constraint_t> check(
                    new operator_unique_constraint_t(resource_,
                                                     log_.clone(),
                                                     table.table_oid,
                                                     catalog::unique_key_columns(table.unique_constraints)));
                if (auto refused = co_await check->check_rows(&check_ctx, fetched); refused.contains_error()) {
                    co_return refused;
                }
            }
            for (auto& fk : table.fks) {
                boost::intrusive_ptr<operator_fk_check_t> check(
                    new operator_fk_check_t(resource_, log_.clone(), std::move(fk)));
                if (auto refused = co_await check->check_rows(&check_ctx, fetched); refused.contains_error()) {
                    co_return refused;
                }
            }
        }

        for (auto& table : checks_.referencing) {
            if (table.fks.empty()) {
                continue;
            }
            std::pmr::vector<int64_t> rows(resource_);
            for (const auto& removed : referenced_deletes) {
                if (removed.table_oid == table.table_oid) {
                    rows.insert(rows.end(), removed.row_ids.begin(), removed.row_ids.end());
                }
            }
            if (rows.empty()) {
                continue;
            }
            std::sort(rows.begin(), rows.end());
            rows.erase(std::unique(rows.begin(), rows.end()), rows.end());
            // Deleted by this transaction, so no snapshot sees them
            chunks_vector_t removed(resource_);
            if (auto fetch_error = co_await fetch_rows_(&check_ctx,
                                                        table.table_oid,
                                                        rows,
                                                        components::table::fetch_visibility_t::RAW,
                                                        &removed);
                fetch_error.contains_error()) {
                co_return fetch_error;
            }
            if (removed.empty()) {
                continue;
            }
            for (auto& fk : table.fks) {
                boost::intrusive_ptr<operator_fk_cascade_t> check(
                    new operator_fk_cascade_t(resource_, log_.clone(), std::move(fk)));
                std::pmr::vector<std::pmr::vector<std::int64_t>> children(resource_);
                if (auto lookup = co_await check->find_children(&check_ctx, removed, &children);
                    lookup.contains_error()) {
                    co_return lookup;
                }
                if (std::any_of(children.begin(), children.end(), [](const auto& ids) { return !ids.empty(); })) {
                    co_return core::error_t{core::error_code_t::foreign_key_violation,
                                            std::pmr::string{"FK constraint violated: a child row committed beside "
                                                             "the delete of its parent",
                                                             resource_}};
                }
            }
        }
        co_return core::error_t::no_error();
    }

    actor_zeta::unique_future<core::error_t>
    operator_commit_transaction_t::drop_late_dependents_(pipeline::context_t* ctx) {
        pipeline::context_t drop_ctx(ctx->parameters, ctx->disk_address, ctx->index_address, ctx->wal_address);
        drop_ctx.session = ctx->session;
        drop_ctx.current_message_sender = ctx->current_message_sender;
        drop_ctx.function_registry = ctx->function_registry;
        drop_ctx.txn = drain_.commit_view.snapshot;
        drop_ctx.execution_context = ctx->execution_context;
        drop_ctx.place = ctx->place;
        drop_ctx.runner = ctx->runner;
        auto dropped = co_await drop_late_dependents(resource_, &drop_ctx, drain_.dropped_objects);

        drain_.swap_appends.insert(drain_.swap_appends.end(),
                                   drop_ctx.pg_catalog_appends.begin(),
                                   drop_ctx.pg_catalog_appends.end());
        drain_.swap_deletes.insert(drop_ctx.pg_catalog_delete_tables.begin(), drop_ctx.pg_catalog_delete_tables.end());
        drain_.swap_backfills.insert(drain_.swap_backfills.end(),
                                     std::make_move_iterator(drop_ctx.pg_attribute_commit_id_backfills.begin()),
                                     std::make_move_iterator(drop_ctx.pg_attribute_commit_id_backfills.end()));
        drain_.dropped_storage_oids.insert(drain_.dropped_storage_oids.end(),
                                           drop_ctx.dropped_storage_oids.begin(),
                                           drop_ctx.dropped_storage_oids.end());
        co_return dropped;
    }

    actor_zeta::unique_future<core::error_t> operator_commit_transaction_t::check_dependency_targets_(
        pipeline::context_t* ctx,
        const components::table::transaction_data& commit_snapshot,
        const std::vector<components::pg_catalog_append_range_t>& catalog_appends) {
        constexpr auto pg_depend_oid = components::catalog::well_known_oid::pg_depend_table;
        constexpr auto pg_attribute_oid = components::catalog::well_known_oid::pg_attribute_table;
        std::pmr::vector<int64_t> rows(resource_);
        for (const auto& range : catalog_appends) {
            if (range.table_oid != pg_depend_oid) {
                continue;
            }
            for (uint64_t offset = 0; offset < range.count; ++offset) {
                rows.push_back(range.start_row + static_cast<int64_t>(offset));
            }
        }
        if (rows.empty()) {
            co_return core::error_t::no_error();
        }
        pipeline::context_t check_ctx(ctx->parameters, ctx->disk_address, ctx->index_address, ctx->wal_address);
        check_ctx.session = ctx->session;
        check_ctx.txn = commit_snapshot;
        check_ctx.execution_context = ctx->execution_context;
        check_ctx.runner = ctx->runner;

        chunks_vector_t edges(resource_);
        if (auto fetch_error = co_await fetch_rows_(&check_ctx,
                                                    pg_depend_oid,
                                                    rows,
                                                    components::table::fetch_visibility_t::SNAPSHOT,
                                                    &edges);
            fetch_error.contains_error()) {
            co_return fetch_error;
        }
        namespace depend = components::catalog::pg_depend_col;
        std::pmr::map<components::catalog::oid_t, std::pmr::vector<components::catalog::oid_t>> targets(resource_);
        for (const auto& chunk : edges) {
            for (uint64_t row = 0; row < chunk.size(); ++row) {
                if (chunk.is_null(depend::refclassid, row) || chunk.is_null(depend::refobjid, row)) {
                    continue;
                }
                const auto classid = chunk.get_value<components::catalog::oid_t>(depend::refclassid, row);
                targets[classid].push_back(chunk.get_value<components::catalog::oid_t>(depend::refobjid, row));
            }
        }

        const components::execution_context_t exec_ctx{ctx->session, commit_snapshot, {}};
        for (auto& [classid, oids] : targets) {
            std::sort(oids.begin(), oids.end());
            oids.erase(std::unique(oids.begin(), oids.end()), oids.end());
            std::pmr::vector<std::uint64_t> keys(resource_);
            keys.emplace_back(0);
            std::pmr::vector<std::uint64_t> projected(resource_);
            projected.emplace_back(0);
            const bool tombstoned = classid == pg_attribute_oid;
            if (tombstoned) {
                projected.emplace_back(components::catalog::pg_attribute_col::attisdropped);
            }
            auto [_r, rf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                        &services::disk::manager_disk_t::read_chunks_by_keys,
                                                        exec_ctx,
                                                        classid,
                                                        std::move(keys),
                                                        make_keys_batch(resource_, oids),
                                                        std::move(projected));
            auto found = co_await std::move(rf);
            if (found.has_error()) {
                co_return found.error();
            }
            if (found.value().size() != oids.size()) {
                co_return core::error_t{core::error_code_t::internal_error,
                                        std::pmr::string{"COMMIT: the catalog read answered a count that does not "
                                                         "match the objects asked for",
                                                         resource_}};
            }
            for (std::size_t index = 0; index < oids.size(); ++index) {
                bool live = false;
                for (const auto& chunk : found.value()[index]) {
                    for (uint64_t row = 0; row < chunk.size() && !live; ++row) {
                        live = !tombstoned || chunk.is_null(1, row) || !chunk.get_value<bool>(1, row);
                    }
                }
                if (!live) {
                    co_return core::error_t{core::error_code_t::undefined_object,
                                            std::pmr::string{"COMMIT: an object this transaction's catalog rows "
                                                             "depend on was dropped by a transaction that "
                                                             "committed first",
                                                             resource_}};
                }
            }
        }
        co_return core::error_t::no_error();
    }

    actor_zeta::unique_future<core::error_t>
    operator_commit_transaction_t::fetch_rows_(pipeline::context_t* check_ctx,
                                               components::catalog::oid_t table_oid,
                                               const std::pmr::vector<int64_t>& row_ids,
                                               components::table::fetch_visibility_t visibility,
                                               chunks_vector_t* rows) {
        auto ids = table::make_row_id_batch(resource_, row_ids);
        auto [_fetch, fetch_future] = actor_zeta::otterbrix::send(check_ctx->disk_address,
                                                                  &services::disk::manager_disk_t::storage_fetch,
                                                                  check_ctx->session,
                                                                  table_oid,
                                                                  std::move(ids),
                                                                  std::vector<size_t>{},
                                                                  check_ctx->txn,
                                                                  visibility,
                                                                  int64_t{-1},
                                                                  services::disk::k_fetch_epoch_unchecked);
        auto fetched = co_await std::move(fetch_future);
        if (fetched.has_error()) {
            co_return fetched.error();
        }
        *rows = std::move(fetched.value());
        co_return core::error_t::no_error();
    }

} // namespace components::operators
