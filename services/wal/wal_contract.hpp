#pragma once

#include <actor-zeta/actor/dispatch_traits.hpp>
#include <actor-zeta/detail/future.hpp>

#include <components/catalog/catalog_oids.hpp>
#include <components/session/session.hpp>
#include <components/vector/data_chunk.hpp>
#include <core/result_wrapper.hpp>
#include <services/wal/base.hpp>
#include <services/wal/record.hpp>
#include <services/wal/wal_sync_mode.hpp>

namespace services::wal {

    using session_id_t = components::session::session_id_t;

    struct wal_contract {
        template<typename T>
        using unique_future = actor_zeta::unique_future<T>;
        // Every reply below carries a refusal rather than a bare id_t or void, because each of
        // them is a claim about the journal that could be false: a wal_id for
        // a record the page writer refused, a durable commit over a failed fsync, a completed
        // truncate that deleted a segment it could not read, and a record list that is empty
        // because a segment would not open.
        actor_zeta::unique_future<core::result_wrapper_t<std::vector<record_t>>> load(session_id_t session,
                                                                                      id_t wal_id);

        actor_zeta::unique_future<core::result_wrapper_t<id_t>> commit_txn(session_id_t session,
                                                                           uint64_t transaction_id,
                                                                           wal_sync_mode sync_mode,
                                                                           components::catalog::oid_t database_oid,
                                                                           uint64_t commit_id);

        actor_zeta::unique_future<core::result_wrapper_t<id_t>> rollback_to(session_id_t session,
                                                                            uint64_t transaction_id,
                                                                            uint64_t from_sub_id,
                                                                            components::catalog::oid_t database_oid);

        actor_zeta::unique_future<core::error_t> truncate_before(session_id_t session, id_t checkpoint_wal_id);

        actor_zeta::unique_future<core::result_wrapper_t<id_t>> current_wal_id(session_id_t session);

        actor_zeta::unique_future<core::result_wrapper_t<id_t>> oldest_retained_wal_id(session_id_t session);

        // Auto-checkpoint orchestration triggered by commit_txn when WAL growth
        // since the last checkpoint trips auto_checkpoint_threshold_bytes. The WAL
        // manager self-sends this fire-and-forget so the checkpoint never sits on
        // a committer's latency path. See manager_wal_replicate_t::run_auto_checkpoint.
        actor_zeta::unique_future<void> run_auto_checkpoint(session_id_t session);

        // Shutdown: no round starts after this, and the answer comes once the one in flight has ended.
        actor_zeta::unique_future<void> stop_auto_checkpoint(session_id_t session);

        // Startup: no round starts while user tables are still replaying, since a checkpoint would write their
        // half-replayed files and truncate the records they still need. Released once every one has recovered; never
        // after a replay that failed.
        actor_zeta::unique_future<void> hold_auto_checkpoint(session_id_t session);
        actor_zeta::unique_future<void> release_auto_checkpoint(session_id_t session);

        // database_oid selects the target WAL worker: manager_wal_replicate
        // routes via wal_actors_[database_oid].
        actor_zeta::unique_future<core::result_wrapper_t<id_t>>
        write_physical_insert(session_id_t session,
                              components::catalog::oid_t table_oid,
                              column_attoids_t attoids,
                              std::pmr::vector<components::vector::data_chunk_t> chunks,
                              uint64_t row_start,
                              uint64_t row_count,
                              uint64_t txn_id,
                              uint64_t sub_id,
                              components::catalog::oid_t database_oid);

        actor_zeta::unique_future<core::result_wrapper_t<id_t>>
        write_physical_delete(session_id_t session,
                              components::catalog::oid_t table_oid,
                              std::pmr::vector<int64_t> row_ids,
                              uint64_t count,
                              uint64_t txn_id,
                              uint64_t sub_id,
                              components::catalog::oid_t database_oid);

        actor_zeta::unique_future<core::result_wrapper_t<id_t>>
        write_physical_update(session_id_t session,
                              components::catalog::oid_t table_oid,
                              std::pmr::vector<int64_t> row_ids,
                              column_attoids_t attoids,
                              std::pmr::vector<components::vector::data_chunk_t> new_data,
                              uint64_t count,
                              uint64_t txn_id,
                              uint64_t sub_id,
                              components::catalog::oid_t database_oid);

        // Schema growth (dynamic add_column on computed / relkind='g' tables): the PHYSICAL_ADD_COLUMN, then the
        // PHYSICAL_INSERT that needs it, in one write, so WAL-first replay re-applies the schema before the rows.
        // schema_chunk is a 0-row data_chunk whose columns ARE the new columns (alias-tagged types).
        actor_zeta::unique_future<core::result_wrapper_t<id_t>>
        write_physical_grow(session_id_t session,
                            components::catalog::oid_t table_oid,
                            std::unique_ptr<components::vector::data_chunk_t> schema_chunk,
                            uint64_t first_position,
                            column_attoids_t attoids,
                            std::pmr::vector<components::vector::data_chunk_t> chunks,
                            uint64_t row_start,
                            uint64_t row_count,
                            uint64_t txn_id,
                            uint64_t sub_id,
                            components::catalog::oid_t database_oid);

        // ALTER TABLE ADD COLUMN's storage half: the schema record alone, with no rows to carry with it.
        // first_position is the new column's physical position
        actor_zeta::unique_future<core::result_wrapper_t<id_t>>
        write_physical_add_column(session_id_t session,
                                  components::catalog::oid_t table_oid,
                                  column_attoids_t attoids,
                                  std::unique_ptr<components::vector::data_chunk_t> schema_chunk,
                                  uint64_t first_position,
                                  uint64_t txn_id,
                                  uint64_t sub_id,
                                  components::catalog::oid_t database_oid);

        using dispatch_traits = actor_zeta::dispatch_traits<&wal_contract::load,
                                                            &wal_contract::commit_txn,
                                                            &wal_contract::rollback_to,
                                                            &wal_contract::truncate_before,
                                                            &wal_contract::current_wal_id,
                                                            &wal_contract::oldest_retained_wal_id,
                                                            &wal_contract::run_auto_checkpoint,
                                                            &wal_contract::stop_auto_checkpoint,
                                                            &wal_contract::write_physical_insert,
                                                            &wal_contract::write_physical_delete,
                                                            &wal_contract::write_physical_update,
                                                            &wal_contract::write_physical_grow,
                                                            &wal_contract::write_physical_add_column,
                                                            &wal_contract::hold_auto_checkpoint,
                                                            &wal_contract::release_auto_checkpoint>;

        wal_contract() = delete;
    };

} // namespace services::wal
