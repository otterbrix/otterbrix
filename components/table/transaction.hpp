#pragma once

#include <algorithm>
#include <components/base/collection_full_name.hpp>
#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/results/ddl_result.hpp>
#include <components/context/pg_catalog_swap.hpp>
#include <components/session/session.hpp>
#include <components/table/row_version_manager.hpp>
#include <components/table/storage_address.hpp>
#include <core/date/date_types.hpp>
#include <cstddef>
#include <cstdint>
#include <memory_resource>
#include <set>
#include <string>
#include <string_view>
#include <vector>

namespace components::table {

    // Parked by an explicit BEGIN..COMMIT txn so COMMIT publishes all statements atomically; implicit txns skip these.
    struct dml_append_range_t {
        catalog::oid_t table_oid;
        int64_t row_start;
        uint64_t row_count;
    };
    struct dml_delete_range_t {
        catalog::oid_t table_oid;
        uint64_t txn_id;
    };

    struct commit_view_t {
        transaction_data snapshot;
        // snapshot is up to date, and no additional checks are required
        bool snapshot_is_current{false};
    };

    struct referenced_delete_t {
        catalog::oid_t table_oid;
        std::vector<int64_t> row_ids;
    };

    struct dropped_object_t {
        catalog::oid_t classid;
        catalog::oid_t objid;
        catalog::drop_behavior_t behavior;
    };

    // A storage that keeps state of the transaction (a host's backend): every one the transaction read or wrote gets
    // its end. `tables` are the transaction's tables there; `wrote`: it holds writes COMMIT must prepare.
    struct participant_t {
        storage_address_t address;
        std::set<catalog::oid_t> tables{};
        bool wrote{false};
    };

    // Adds `added` to `participants`, one entry per actor and connection: two connections of one actor are two.
    void merge_participant(std::vector<participant_t>& participants, const participant_t& added);

    // An index CREATE INDEX made (table oid + pg_index.indexrelid); parked until COMMIT/ABORT resolves it.
    struct created_index_t {
        components::catalog::oid_t table_oid;
        components::catalog::oid_t index_oid;
    };

    // Everything an aborting (or refused-commit) transaction left behind. Plain std containers: it crosses the
    // dispatcher, disk and index mailboxes. The disk (abort_transaction, undo_appends_and_storages) and
    // manager_index_t::abort_transaction each undo their half of it; every participant gets its abort_transaction.
    //
    // base_append_tables / base_delete_tables name the user tables whose PENDING index entries / delete markers must
    // be reverted; pg_catalog tables are absent, they carry no indexes. pg_catalog_delete_tables are the catalog
    // tables a DROP stamped delete marks on: invisible to readers, but they block a later re-DELETE of the same row
    // until un-stamped.
    struct txn_abort_drain_t {
        transaction_data txn{0, 0};
        uint64_t from_sub_id{0};
        std::vector<pg_catalog_append_range_t> swap_appends{};
        // The USER-table ranges this txn appended, kept whole (not collapsed to oids like
        // base_append_tables) so the rows physically go, which is what stops their never-committed
        // stamps deferring every later checkpoint round.
        std::vector<pg_catalog_append_range_t> base_appends{};
        std::set<catalog::oid_t> base_append_tables{};
        std::set<catalog::oid_t> base_delete_tables{};
        std::set<catalog::oid_t> pg_catalog_delete_tables{};
        // Tables whose storage column set an ADD / DROP COLUMN of this txn stamped
        std::set<catalog::oid_t> column_stamped_tables{};
        // Storage oids retired by DROP in this txn; their drop marks are erased.
        std::vector<catalog::oid_t> dropped_storage_oids{};
        // Storage oids / indexes a CREATE in this txn brought into being; dropped again.
        std::vector<catalog::oid_t> created_storage_oids{};
        std::vector<created_index_t> created_indexes{};
        // Every storage the transaction kept state in; ROLLBACK TO undoes their writes of from_sub_id and above.
        std::vector<participant_t> participants{};
    };

    // Sizes of the ordered parked lists when a savepoint was taken
    struct parked_marks_t {
        size_t base_appends{0};
        size_t base_deletes{0};
        size_t pg_catalog_appends{0};
        size_t backfills{0};
        size_t dropped_storages{0};
        size_t created_storages{0};
        size_t created_indexes{0};
        size_t referenced_deletes{0};
        size_t dropped_objects{0};
    };

    struct savepoint_t {
        std::pmr::string name;
        uint64_t sub_id;
        parked_marks_t marks;
    };

    enum class transaction_state_t : uint8_t
    {
        active,
        committed,
        aborted
    };

    enum class transaction_scope_t : uint8_t
    {
        statement,
        until_commit
    };

    enum class transaction_control_t : uint8_t
    {
        none,
        commit,
        rollback,
        savepoint,
        rollback_to
    };

    class transaction_t {
    public:
        // resource is required, not defaulted, so allocations can't leak across the txn boundary via a global default.
        transaction_t(uint64_t transaction_id,
                      uint64_t start_time,
                      session::session_id_t session,
                      transaction_scope_t scope,
                      std::pmr::memory_resource* resource);

        // Value-copy of the cached snapshot, so reads avoid re-locking; O(in-flight commits) to copy, typically <100.
        transaction_data data() const {
            transaction_data out(transaction_id_, start_time_, snapshot_horizon_, in_flight_snapshot_);
            out.sub_id = current_sub_id_;
            out.command_id = command_id_;
            return out;
        }
        uint64_t transaction_id() const { return transaction_id_; }
        // The next statement of the block, as PostgreSQL 18's CommandCounterIncrement: its writes carry the new number.
        void start_command() noexcept { ++command_id_; }
        uint64_t start_time() const { return start_time_; }
        // The wall clock as the transaction began, set by the statement that opened it.
        core::date::timestamptz_t began_at() const noexcept { return began_at_; }
        void set_began_at(core::date::timestamptz_t instant) noexcept { began_at_ = instant; }
        uint64_t commit_id() const { return commit_id_; }
        session::session_id_t session() const { return session_; }

        transaction_state_t state() const noexcept { return state_; }
        transaction_scope_t scope() const noexcept { return scope_; }

        void set_commit_id(uint64_t id);
        void mark_committed();
        void mark_aborted();

        // Called by transaction_manager during begin_transaction, after capturing the snapshot under its lock.
        void set_snapshot(uint64_t horizon, std::pmr::vector<uint64_t> in_flight) {
            snapshot_horizon_ = horizon;
            in_flight_snapshot_ = std::move(in_flight);
        }

        void keep_until_commit() noexcept { scope_ = transaction_scope_t::until_commit; }

        void push_savepoint(std::string_view name);
        bool release_savepoint(std::string_view name);
        bool rollback_to_savepoint(std::string_view name, txn_abort_drain_t* drain);
        // The level of the latest savepoint `name`; 0 when there is none.
        uint64_t savepoint_sub_id(std::string_view name) const;

        // Kept to the end of the transaction, savepoints included: a storage that saw the transaction gets its end.
        void accumulate_participant(const participant_t& participant) {
            merge_participant(participants_, participant);
            if (participant.wrote && write_connection_.empty()) {
                write_connection_ = participant.address.connection();
            }
        }
        const std::vector<participant_t>& participants() const noexcept { return participants_; }
        std::vector<participant_t> drain_participants() {
            std::vector<participant_t> out(std::move(participants_));
            participants_.clear();
            return out;
        }
        // The connection the transaction wrote to: set at its first write there, kept to its end.
        const std::string& write_connection() const noexcept { return write_connection_; }

        void accumulate_base_append(dml_append_range_t range) { pending_base_appends_.push_back(range); }
        void accumulate_base_delete(dml_delete_range_t range) { pending_base_deletes_.push_back(range); }

        std::pmr::vector<dml_append_range_t> drain_base_appends() {
            std::pmr::vector<dml_append_range_t> out(std::move(pending_base_appends_));
            pending_base_appends_ = std::pmr::vector<dml_append_range_t>(pending_base_appends_.get_allocator());
            return out;
        }
        std::pmr::vector<dml_delete_range_t> drain_base_deletes() {
            std::pmr::vector<dml_delete_range_t> out(std::move(pending_base_deletes_));
            pending_base_deletes_ = std::pmr::vector<dml_delete_range_t>(pending_base_deletes_.get_allocator());
            return out;
        }

        // For explicit txns: parks appends/delete-tables so COMMIT drains them into one batched publish.
        void accumulate_pg_catalog_pending(std::vector<components::pg_catalog_append_range_t>&& appends,
                                           std::set<components::catalog::oid_t>&& delete_tables) {
            for (auto& a : appends) {
                pg_catalog_appends.push_back(std::move(a));
            }
            for (auto& d : delete_tables) {
                pg_catalog_delete_tables.insert(std::move(d));
            }
        }
        void drain_pg_catalog_pending(std::vector<components::pg_catalog_append_range_t>& out_appends,
                                      std::set<components::catalog::oid_t>& out_delete_tables) {
            out_appends = std::move(pg_catalog_appends);
            out_delete_tables = std::move(pg_catalog_delete_tables);
            pg_catalog_appends.clear();
            pg_catalog_delete_tables.clear();
        }

        // ALTER COLUMN backfill markers; operator_commit_transaction_t drains them post-commit_id.
        void accumulate_pg_attribute_commit_id_backfills(
            std::vector<components::pg_attribute_commit_id_backfill_t>&& backfills) {
            for (auto& b : backfills) {
                pg_attribute_commit_id_backfills.push_back(b);
            }
        }
        std::vector<components::pg_attribute_commit_id_backfill_t> drain_pg_attribute_commit_id_backfills() {
            std::vector<components::pg_attribute_commit_id_backfill_t> out(std::move(pg_attribute_commit_id_backfills));
            pg_attribute_commit_id_backfills.clear();
            return out;
        }

        // Storage oids a DROP retired; parked so the GC-remap can stamp them with the real commit_id.
        void accumulate_dropped_storage(components::catalog::oid_t oid) { dropped_storage_oids_.push_back(oid); }
        std::vector<components::catalog::oid_t> drain_dropped_storages() {
            std::vector<components::catalog::oid_t> out(std::move(dropped_storage_oids_));
            dropped_storage_oids_.clear();
            return out;
        }

        // Storage oids/indexes a CREATE made; ABORT drains them to drop still-uncommitted artifacts.
        void accumulate_created_storage(components::catalog::oid_t oid) { created_storage_oids_.push_back(oid); }
        std::vector<components::catalog::oid_t> drain_created_storages() {
            std::vector<components::catalog::oid_t> out(std::move(created_storage_oids_));
            created_storage_oids_.clear();
            return out;
        }
        void accumulate_created_index(created_index_t index) { created_indexes_.push_back(std::move(index)); }
        std::vector<created_index_t> drain_created_indexes() {
            std::vector<created_index_t> out(std::move(created_indexes_));
            created_indexes_.clear();
            return out;
        }
        void accumulate_referenced_delete(referenced_delete_t rows) { referenced_deletes_.push_back(std::move(rows)); }
        std::vector<referenced_delete_t> drain_referenced_deletes() {
            std::vector<referenced_delete_t> out(std::move(referenced_deletes_));
            referenced_deletes_.clear();
            return out;
        }
        void accumulate_dropped_object(dropped_object_t object) { dropped_objects_.push_back(object); }
        std::vector<dropped_object_t> drain_dropped_objects() {
            std::vector<dropped_object_t> out(std::move(dropped_objects_));
            dropped_objects_.clear();
            return out;
        }

        // Lets the commit-drain handler ABORT an empty COMMIT instead of allocating a commit_id for a no-op.
        bool has_accumulated() const {
            return !pending_base_appends_.empty() || !pending_base_deletes_.empty() || !pg_catalog_appends.empty() ||
                   !pg_catalog_delete_tables.empty() || !pg_attribute_commit_id_backfills.empty() ||
                   !dropped_storage_oids_.empty() || !created_storage_oids_.empty() || !created_indexes_.empty() ||
                   std::any_of(participants_.begin(), participants_.end(), [](const participant_t& participant) {
                       return participant.wrote;
                   });
        }

        struct append_info {
            int64_t row_start;
            uint64_t count;
        };
        void add_append(int64_t row_start, uint64_t count);
        const std::vector<append_info>& appends() const { return appends_; }

        // THREADING INVARIANT: transaction_manager_t::lock_ guards only the session map, not this raw
        // object. Only the dispatcher's loop touches it: statements of one transaction may run at once on
        // different executors, so every change arrives as a txn_*_msg naming the transaction it was
        // resolved against.
        std::vector<components::pg_catalog_append_range_t> pg_catalog_appends;
        std::set<components::catalog::oid_t> pg_catalog_delete_tables;
        // Drained by operator_commit_transaction_t at COMMIT.
        std::vector<components::pg_attribute_commit_id_backfill_t> pg_attribute_commit_id_backfills;

    private:
        session::session_id_t session_;
        uint64_t transaction_id_;
        uint64_t start_time_;
        core::date::timestamptz_t began_at_{};
        uint64_t commit_id_{0};
        transaction_state_t state_{transaction_state_t::active};
        transaction_scope_t scope_;
        std::vector<append_info> appends_;

        // ProcArray cached snapshot: set once during begin_transaction, never mutated after.
        uint64_t snapshot_horizon_{0};
        std::pmr::vector<uint64_t> in_flight_snapshot_;

        std::pmr::vector<dml_append_range_t> pending_base_appends_;
        std::pmr::vector<dml_delete_range_t> pending_base_deletes_;

        // Plain std::vector, not pmr: crosses no mailbox, drains into txn_commit_drain_t / txn_abort_drain_t.
        std::vector<components::catalog::oid_t> dropped_storage_oids_;

        std::vector<components::catalog::oid_t> created_storage_oids_;
        std::vector<created_index_t> created_indexes_;
        std::vector<referenced_delete_t> referenced_deletes_;
        std::vector<dropped_object_t> dropped_objects_;
        std::vector<participant_t> participants_;
        std::string write_connection_;

        uint64_t last_sub_id_{0};
        uint64_t current_sub_id_{0};
        uint64_t command_id_{0};
        std::pmr::vector<savepoint_t> savepoints_;
    };

} // namespace components::table
