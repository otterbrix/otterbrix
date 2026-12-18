#include "manager_disk_impl.hpp"
#include "oid_reservation.hpp"

#include <components/catalog/helpers.hpp>
#include <core/tracy/tracy.hpp>

namespace services::disk {

    using namespace core::filesystem;
    namespace catalog = components::catalog;
    using namespace detail;

    // Catalog reads route to agent-0 (pool_idx_for_oid); reading via the mailbox instead of an entry
    // borrowed through agent_disk_t::bootstrap_t avoids racing agent-0's compact path (checkpoint/vacuum/
    // maybe_cleanup_inner). committed() is the see-everything-committed snapshot.

    // A read that could not be performed must be an error, never an empty batch: empty is also
    // what "no matching rows" looks like (same rule as read_chunks_by_key below).
    manager_disk_t::unique_future<core::result_wrapper_t<std::pmr::vector<components::vector::data_chunk_t>>>
    manager_disk_t::scan_table(components::catalog::oid_t table_oid,
                               std::vector<std::size_t> projected_cols,
                               components::table::transaction_data txn) {
        if (agents_.empty()) {
            co_return core::error_t{core::error_code_t::io_error,
                                    std::pmr::string{"scan_table: no disk agents", resource()}};
        }
        const std::size_t idx = pool_idx_for_oid(table_oid, agents_.size());
        auto& agent = agents_[idx];
        if (agent == nullptr) {
            co_return core::error_t{core::error_code_t::io_error,
                                    std::pmr::string{"scan_table: owning disk agent is null", resource()}};
        }
        auto [needs_sched, fut] = actor_zeta::otterbrix::send(agent->address(),
                                                              &agent_disk_t::storage_scan_inner,
                                                              table_oid,
                                                              int64_t{-1},
                                                              std::move(projected_cols),
                                                              txn);
        if (needs_sched) {
            scheduler_disk_->enqueue(agent.get());
        }
        // Pass the agent's scan_error through untouched (buffer-pool OOM, data_corruption, ...)
        // so the reader gets the real reason, not a synthesized one.
        co_return co_await std::move(fut);
    }

    // ctx.txn, not the default snapshot: operator_unregister_udf_t treats a delete-spec count
    // of 0 as "function still in catalog", and the delete's own scan
    // (agent_disk_t::delete_pg_catalog_rows_inner) carries the caller's transaction — a read on
    // committed() would disagree by still listing rows this transaction already deleted.
    manager_disk_t::unique_future<core::result_wrapper_t<std::pmr::vector<resolve_function_result_t>>>
    manager_disk_t::resolve_function_by_name(execution_context_t ctx, std::string name) {
        std::pmr::vector<resolve_function_result_t> out(resource());
        auto batches_r = co_await scan_table(pg_proc_oid, std::vector<std::size_t>{0, 1, 2, 3, 4, 5, 6, 7, 8}, ctx.txn);
        if (batches_r.has_error()) {
            co_return batches_r.convert_error<std::pmr::vector<resolve_function_result_t>>();
        }
        {
            OTB_ZONE_N("manager_disk::resolve_function_by_name/filter");
            for (auto& chunk : batches_r.value()) {
                for (uint64_t i = 0; i < chunk.size(); ++i) {
                    if (chunk.is_null(1, i) || chunk.get_value<std::string_view>(1, i) != name)
                        continue;
                    out.push_back(components::catalog::decode_pg_proc_row(chunk, i));
                }
            }
        }
        co_return out;
    }

    // INVALID_OID stays the in-band "there is no such cast" inside the wrapper: DROP CAST must
    // tell "no pg_cast row exists" (undefined_object) from "the read failed", and collapsing the
    // former into an error would destroy that distinction.
    // ctx.txn, for the reason on resolve_function_by_name above: operator_unregister_cast_t turns
    // this oid into a delete spec reading a zero count as "still in the catalog," and the delete
    // itself uses the caller's transaction — so a cast created in this transaction is found, and
    // one dropped in it reads as absent (undefined_object), not as a refused scrub.
    manager_disk_t::unique_future<core::result_wrapper_t<components::catalog::oid_t>>
    manager_disk_t::find_cast_oid(execution_context_t ctx,
                                  components::catalog::oid_t source_oid,
                                  components::catalog::oid_t target_oid) {
        auto batches_r = co_await scan_table(pg_cast_oid, std::vector<std::size_t>{0, 1, 2}, ctx.txn);
        if (batches_r.has_error()) {
            co_return batches_r.convert_error<components::catalog::oid_t>();
        }
        for (auto& chunk : batches_r.value()) {
            for (uint64_t i = 0; i < chunk.size(); ++i) {
                if (chunk.is_null(1, i) || chunk.is_null(2, i)) {
                    continue;
                }
                const auto castsource = chunk.get_value<components::catalog::oid_t>(1, i);
                const auto casttarget = chunk.get_value<components::catalog::oid_t>(2, i);
                if (castsource == source_oid && casttarget == target_oid) {
                    co_return chunk.get_value<components::catalog::oid_t>(0, i);
                }
            }
        }
        co_return components::catalog::INVALID_OID;
    }

    // Direct replay methods: synchronous, no MVCC, for physical WAL replay.

    manager_disk_t::unique_future<core::result_wrapper_t<std::vector<components::catalog::oid_t>>>
    manager_disk_t::allocate_oids_batch(components::table::transaction_data txn, std::size_t count) {
        std::vector<components::catalog::oid_t> batch;
        batch.reserve(count);
        for (std::size_t i = 0; i < count; ++i) {
            if (oid_claimed_.empty() && oid_free_.has_released()) {
                // claimed out of the file first: a restart must not find an oid free that was handed out
                oid_free_set_t next{resource()};
                next.assign(std::pmr::vector<oid_span_t>(oid_free_.spans(), resource()));
                auto taken = next.claim(OID_RESERVATION_BLOCK);
                if (auto persisted = persist_oid_free_set(resource(), config_.path, next.spans());
                    persisted.contains_error()) {
                    error(log_, "manager_disk_t::allocate_oids_batch: no oid is handed out: {}", persisted.what);
                    co_return persisted;
                }
                oid_free_ = std::move(next);
                oid_claimed_.assign(taken.rbegin(), taken.rend());
            }
            components::catalog::oid_t oid;
            if (!oid_claimed_.empty()) {
                oid = oid_claimed_.back();
                oid_claimed_.pop_back();
            } else {
                oid = oid_gen_.allocate();
                if (oid == components::catalog::INVALID_OID) {
                    error(log_, "manager_disk_t::allocate_oids_batch: the oid space is exhausted");
                    co_return core::error_t{
                        core::error_code_t::program_limit_exceeded,
                        std::pmr::string{"the database has run out of object identifiers (OIDs)\n"
                                         "HINT: Drop objects that are no longer needed and run VACUUM; the OIDs it "
                                         "frees become usable after later VACUUM or CHECKPOINT rounds.",
                                         resource()}};
                }
                if (oid >= oid_reserved_until_) {
                    const components::catalog::oid_t bound{static_cast<unsigned>(oid) + OID_RESERVATION_BLOCK};
                    if (auto persisted = persist_oid_reservation(resource(), config_.path, bound);
                        persisted.contains_error()) {
                        error(log_, "manager_disk_t::allocate_oids_batch: no oid is handed out: {}", persisted.what);
                        co_return persisted;
                    }
                    oid_reserved_until_ = bound;
                }
            }
            oid_outstanding_[oid] = txn.start_time;
            batch.push_back(oid);
        }
        co_return batch;
    }

    manager_disk_t::unique_future<core::error_t> manager_disk_t::persist_txn_id_reservation(session_id_t /*session*/,
                                                                                            uint64_t bound) {
        co_return services::disk::persist_txn_id_reservation(resource(), config_.path, bound);
    }

    // Every key for one table_oid routes to the same owning agent, so scan_by_keys_inner carries
    // the whole batch in one message and resolves key-column names to indices once.
    manager_disk_t::unique_future<core::result_wrapper_t<std::pmr::vector<std::pmr::vector<std::int64_t>>>>
    manager_disk_t::scan_by_keys(execution_context_t ctx,
                                 components::catalog::oid_t table_oid,
                                 std::pmr::vector<std::string> key_col_names,
                                 components::vector::data_chunk_t keys) {
        std::pmr::vector<std::pmr::vector<std::int64_t>> out(resource());
        // INVARIANT on success: result.size() == keys.size(), result[i] for keys[i]. FK consumers
        // (operator_fk_check/operator_fk_cascade) index positionally and read an empty row as "no
        // parent match" — a short vector, or a routing failure reported as all-empty, would silently
        // pass a constraint check that never ran. Zero keys is not a failure: an empty request gets
        // an empty answer, still keeping size() == 0 == keys.size().
        if (keys.empty()) {
            co_return out;
        }
        if (key_col_names.empty()) {
            co_return core::error_t{core::error_code_t::internal_error,
                                    std::pmr::string{"scan_by_keys: no key columns given", resource()}};
        }
        if (agents_.empty()) {
            co_return core::error_t{core::error_code_t::io_error,
                                    std::pmr::string{"scan_by_keys: no disk agents", resource()}};
        }
        const std::size_t idx = pool_idx_for_oid(table_oid, agents_.size());
        auto& agent = agents_[idx];
        if (agent == nullptr) {
            co_return core::error_t{core::error_code_t::io_error,
                                    std::pmr::string{"scan_by_keys: owning disk agent is null", resource()}};
        }

        auto [scan_ns, scan_fut] = actor_zeta::otterbrix::send(agent->address(),
                                                               &agent_disk_t::scan_by_keys_inner,
                                                               table_oid,
                                                               std::move(key_col_names),
                                                               std::move(keys),
                                                               ctx.txn);
        if (scan_ns) {
            scheduler_disk_->enqueue(agent.get());
        }
        co_return co_await std::move(scan_fut);
    }

    manager_disk_t::unique_future<core::result_wrapper_t<std::pmr::vector<components::vector::data_chunk_t>>>
    manager_disk_t::read_chunks_by_key(execution_context_t ctx,
                                       components::catalog::oid_t table_oid,
                                       std::pmr::vector<std::uint64_t> key_col_indices,
                                       components::vector::data_chunk_t keys,
                                       std::pmr::vector<std::uint64_t> projected_cols) {
        // Thin router: the caller passes storage column ordinals straight to read_chunks_by_key_inner
        // (no row-major flatten, no name-resolution hop); callers read cells via chunk.data[col].get_value<T>(row).
        // It must not return an empty vector on failure: resolve operators read that as "no such row",
        // so a misrouted or agent-less read would surface as "Database does not exist" instead.
        if (key_col_indices.empty()) {
            co_return core::error_t{core::error_code_t::internal_error,
                                    std::pmr::string{"read_chunks_by_key: no key columns given", resource()}};
        }
        if (agents_.empty()) {
            co_return core::error_t{core::error_code_t::io_error,
                                    std::pmr::string{"read_chunks_by_key: no disk agents", resource()}};
        }
        const std::size_t idx = pool_idx_for_oid(table_oid, agents_.size());
        auto& agent = agents_[idx];
        if (agent == nullptr) {
            co_return core::error_t{core::error_code_t::io_error,
                                    std::pmr::string{"read_chunks_by_key: owning disk agent is null", resource()}};
        }

        auto [needs_sched, fut] = actor_zeta::otterbrix::send(agent->address(),
                                                              &agent_disk_t::read_chunks_by_key_inner,
                                                              table_oid,
                                                              std::move(key_col_indices),
                                                              std::move(keys),
                                                              std::move(projected_cols),
                                                              ctx.txn);
        if (needs_sched) {
            scheduler_disk_->enqueue(agent.get());
        }
        co_return co_await std::move(fut);
    }

    // A catalog table only: a user table's rows are read through its scan blocks.
    manager_disk_t::unique_future<core::result_wrapper_t<std::pmr::vector<components::vector::data_chunk_t>>>
    manager_disk_t::read_catalog_table(execution_context_t ctx,
                                       components::catalog::oid_t table_oid,
                                       std::vector<std::size_t> projected_cols) {
        if (catalog::find_system_table(table_oid) == nullptr) {
            co_return core::error_t{core::error_code_t::internal_error,
                                    std::pmr::string{"read_catalog_table: not a system table", resource()}};
        }
        co_return co_await scan_table(table_oid, std::move(projected_cols), ctx.txn);
    }

    manager_disk_t::unique_future<
        core::result_wrapper_t<std::pmr::vector<std::pmr::vector<components::vector::data_chunk_t>>>>
    manager_disk_t::read_chunks_by_keys(execution_context_t ctx,
                                        components::catalog::oid_t table_oid,
                                        std::pmr::vector<std::uint64_t> key_col_indices,
                                        std::pmr::vector<components::vector::data_chunk_t> keys,
                                        std::pmr::vector<std::uint64_t> projected_cols) {
        // Thin router for the multi-key batch: the caller passes storage column ordinals straight to
        // read_chunks_by_keys_inner, one mailbox hop for the whole batch. INVARIANT on success: one entry per
        // key row, in batch order. A routing failure reported as empty entries is indistinguishable
        // from "every key matched nothing" — which is how a failed FK attribute read once silently
        // produced empty fk.child_col_names.
        std::pmr::vector<std::pmr::vector<components::vector::data_chunk_t>> out(resource());
        std::uint64_t total_keys = 0;
        for (const auto& chunk : keys) {
            total_keys += chunk.size();
        }
        if (total_keys == 0) {
            co_return out;
        }
        if (key_col_indices.empty()) {
            co_return core::error_t{core::error_code_t::internal_error,
                                    std::pmr::string{"read_chunks_by_keys: no key columns given", resource()}};
        }
        if (agents_.empty()) {
            co_return core::error_t{core::error_code_t::io_error,
                                    std::pmr::string{"read_chunks_by_keys: no disk agents", resource()}};
        }
        const std::size_t idx = pool_idx_for_oid(table_oid, agents_.size());
        auto& agent = agents_[idx];
        if (agent == nullptr) {
            co_return core::error_t{core::error_code_t::io_error,
                                    std::pmr::string{"read_chunks_by_keys: owning disk agent is null", resource()}};
        }

        auto [needs_sched, fut] = actor_zeta::otterbrix::send(agent->address(),
                                                              &agent_disk_t::read_chunks_by_keys_inner,
                                                              table_oid,
                                                              std::move(key_col_indices),
                                                              std::move(keys),
                                                              std::move(projected_cols),
                                                              ctx.txn);
        if (needs_sched) {
            scheduler_disk_->enqueue(agent.get());
        }
        co_return co_await std::move(fut);
    }

} // namespace services::disk
