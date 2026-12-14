#pragma once

#include <span>
#include <utility>

#include "collection.hpp"
#include "row_id_batch.hpp"
#include "storage/metadata_reader.hpp"
#include "storage/metadata_writer.hpp"

namespace components::table {

#ifdef DEV_MODE
    // Rows delivered by scan; a write-path handler must never pay a read that grows with the table.
    uint64_t table_scan_rows_streamed() noexcept;
    void reset_table_scan_rows_streamed() noexcept;
#endif

    struct row_range_t {
        int64_t row_start{0};
        uint64_t count{0};
    };

    enum class write_decision_t : uint8_t
    {
        proceed,
        skip,
        conflict
    };

    class data_table_t {
    public:
        data_table_t(std::pmr::memory_resource* resource,
                     storage::block_manager_t& block_manager,
                     std::vector<column_definition_t> column_definitions,
                     std::string name = "temp");
        // A failed backfill can't be returned from a constructor, so it LATCHES: has_construction_error()
        // answers true, and the parent stays root with writes to the new column refused.
        data_table_t(data_table_t& parent, column_definition_t& new_column);
        // Same latch when the parent's append packer cannot be sealed (io_error): the parent stays root.
        data_table_t(data_table_t& parent, uint64_t removed_column);

        bool has_construction_error() const noexcept { return construction_error_.contains_error(); }
        const core::error_t& construction_error() const noexcept { return construction_error_; }

        [[nodiscard]] std::pmr::vector<types::complex_logical_type> copy_types() const;
        const std::vector<column_definition_t>& columns() const;

        [[nodiscard]] std::vector<uint64_t> visible_columns(const transaction_data& txn) const;
        [[nodiscard]] std::pmr::vector<types::complex_logical_type> visible_types(const transaction_data& txn) const;
        // Every physical column's attoid, in physical order
        [[nodiscard]] std::pmr::vector<types::oid_t> column_attoids() const;
        // A write names its payload's columns: they must be the ones `txn` sees, in their order.
        [[nodiscard]] core::error_t check_payload_columns(const transaction_data& txn,
                                                          std::span<const types::oid_t> attoids) const;
        // A widened (physical) chunk: a NULL in a NOT NULL column `txn` sees refuses the write.
        [[nodiscard]] core::error_t refuse_null_values(const transaction_data& txn,
                                                       const vector::data_chunk_t& physical) const;
        // A widened (physical) chunk's columns `txn` sees, copied.
        [[nodiscard]] vector::data_chunk_t visible_copy(const transaction_data& txn,
                                                        const vector::data_chunk_t& physical) const;

        void stamp_column_identity(uint64_t position, types::oid_t attoid);
        // The committed NOT NULL pg_attribute holds: a crash before the checkpoint loses the file's flag, not the row.
        void adopt_column_not_null(uint64_t position);
        void stamp_column_added(uint64_t position, uint64_t stamp, uint64_t sub_id, uint64_t command_id);
        void stamp_column_dropped(uint64_t position, uint64_t stamp, uint64_t sub_id, uint64_t command_id);
        // ALTER's PRIMARY KEY over the column at `position`: refused while a row visible to `txn` holds NULL in it.
        [[nodiscard]] core::error_t stamp_column_not_null(const transaction_data& txn, uint64_t position);
        uint64_t publish_column_stamps(uint64_t txn_id, uint64_t commit_id);
        uint64_t revert_column_stamps(uint64_t txn_id, revert_from_t from);

        // The only write decided at write time
        // TODO: pass Isolation level here, when it will be implemented
        [[nodiscard]] static write_decision_t decide_claim(const transaction_data& txn, uint64_t stamp) noexcept;

        // Prepare for commit
        [[nodiscard]] core::error_t prepare(const transaction_data& txn);
        // Transform prepared into commit marker (commit is finished everywhere)
        void release_prepared(uint64_t txn_id);

        // Write payload is the writer's visible columns in its visible order
        // which is not complete from table point of view
        [[nodiscard]] core::error_t widen_insert(const transaction_data& txn, vector::data_chunk_t& chunk) const;
        [[nodiscard]] core::error_t
        widen_update(const transaction_data& txn, const vector::vector_t& row_ids, vector::data_chunk_t& chunk);
        // A dynamic-schema table's columns have no identity but their names.
        [[nodiscard]] core::error_t widen_by_name(const transaction_data& txn, vector::data_chunk_t& chunk) const;
        // A column the table does not have is dropped (e.g. ADD never committed); a column the payload lacks was added
        [[nodiscard]] core::error_t widen_by_attoid(std::span<const types::oid_t> attoids,
                                                    vector::data_chunk_t& chunk) const;

        [[nodiscard]] uint64_t find_visible_column(const transaction_data& txn, types::oid_t attoid) const;
        void adopt_schema(const std::pmr::vector<types::complex_logical_type>& types);

        void initialize_scan(table_scan_state& state,
                             const std::vector<storage_index_t>& column_ids,
                             transaction_data txn,
                             const table_filter_t* filter = nullptr);

        uint64_t max_threads() const;

        void scan(vector::data_chunk_t& result, table_scan_state& state);
        void scan_batched(const std::pmr::vector<types::complex_logical_type>& chunk_types,
                          std::pmr::vector<vector::data_chunk_t>& batches,
                          table_scan_state& state,
                          std::pmr::memory_resource* resource);

        // DORMANT: kept for the future buffer-pool bounded scan, not yet wired — do not delete.
        [[nodiscard]] core::result_wrapper_t<bool> fetch_next_batch(vector::data_chunk_t& result,
                                                                    const std::vector<storage_index_t>& column_ids,
                                                                    const table_filter_t* filter,
                                                                    transaction_data txn,
                                                                    int64_t& next_row,
                                                                    int64_t max_row,
                                                                    bool& drained);

        // `txn`/`visibility` have no default: under SNAPSHOT the collection drops rows the
        // transaction may not see; under RAW it drops nothing (CREATE INDEX backfill needs deleted rows).
        // result.data[i] receives column_ids[i].
        void fetch(vector::data_chunk_t& result,
                   const std::vector<storage_index_t>& column_ids,
                   const vector::vector_t& row_ids,
                   uint64_t fetch_count,
                   column_fetch_state& state,
                   const transaction_data& txn,
                   fetch_visibility_t visibility);

        [[nodiscard]] core::result_wrapper_t<uint64_t> delete_rows(std::span<row_ids_t> row_ids,
                                                                   const transaction_data& txn);

        // write_conflict when concurrent DDL altered the table (no longer root); true on success.
        [[nodiscard]] core::result_wrapper_t<bool> append_lock(table_append_state& state);
        [[nodiscard]] core::result_wrapper_t<bool> initialize_append(table_append_state& state);
        [[nodiscard]] core::result_wrapper_t<bool> append(vector::data_chunk_t& chunk, table_append_state& state);
        void finalize_append(table_append_state& state, transaction_data txn);
        void commit_append(uint64_t commit_id, int64_t row_start, uint64_t count);
        core::result_wrapper_t<bool> revert_append(int64_t row_start, uint64_t count);
        void commit_all_deletes(uint64_t txn_id, uint64_t commit_id);
        void revert_all_deletes(uint64_t txn_id, revert_from_t from);

        void merge_storage(collection_t& data);

        uint64_t column_count() const;

        std::vector<column_segment_info> get_column_segment_info();
        bool create_index_scan(table_scan_state& state, vector::data_chunk_t& result, table_scan_type type);

        std::string table_name() const;
        void set_table_name(std::string new_name);

        // Renames IN PLACE, no successor table (a name isn't part of any segment/block, so
        // existing holders stay valid). true=renamed; false=no such column here (legitimate for
        // ALTER ADD COLUMN's catalog-only case); error=`new_name` already exists.
        // NOT COSMETIC: bootstrap reconciliation matches by attoid, but the append and drop paths
        // address storage BY NAME; renaming in place keeps that cache from going stale.
        [[nodiscard]] core::result_wrapper_t<bool> rename_column(const std::string& old_name,
                                                                 const std::string& new_name);

        uint64_t row_group_size() const;

        boost::intrusive_ptr<collection_t> row_group() const;

        // Sole caller (drop_column) must run this BEFORE the rebuild forgets the dropped column, or never.
        void collect_column_disk_block_ids(uint64_t column_index, std::pmr::vector<uint64_t>& out) const;

        uint64_t calculate_size();
        void cleanup_versions(uint64_t lowest_active_start_time);
        // Drops version history, keeping only rows visible to a "see all committed" scan — only
        // when every stamp is at/below compact_watermark (older snapshots still need it).
        bool compact(uint64_t compact_watermark);

        // Bumped inside compact() whenever row_groups_ swaps (row ids MAY be renumbered); an index
        // answer stamped with an older epoch is refused by storage_fetch.
        [[nodiscard]] uint64_t compact_epoch() const noexcept { return compact_epoch_; }

        [[nodiscard]] core::result_wrapper_t<bool> checkpoint(storage::metadata_writer_t& writer);

        // True unless byte-for-byte on disk already. Lives here (not table_storage_t) so every
        // mutating method marks it directly; cleared only by load_from_disk and checkpoint's write_header commit.
        [[nodiscard]] bool modified_since_checkpoint() const noexcept { return modified_since_checkpoint_; }
        void clear_modified_since_checkpoint() noexcept { modified_since_checkpoint_ = false; }
        // data_corruption (not a throw) when the on-disk metadata chain is truncated/corrupt.
        [[nodiscard]] static core::result_wrapper_t<std::unique_ptr<data_table_t>>
        load_from_disk(std::pmr::memory_resource* resource,
                       storage::block_manager_t& block_manager,
                       storage::metadata_reader_t& reader);

#ifdef DEV_MODE
        const collection_t* collection_identity() const;
        uint64_t collection_owner_count() const;
#endif

        [[nodiscard]] std::pmr::vector<storage_index_t>
        to_physical_columns(const std::vector<storage_index_t>& column_ids, const std::vector<uint64_t>& visible) const;

    private:
        // Plain bool, not atomic: same single-actor ownership as row_groups_ below.
        void mark_modified() noexcept { modified_since_checkpoint_ = true; }

        // The parent stays root; this table lists the parent's columns and shares its collection read-only.
        void latch_construction_error(const data_table_t& parent, const core::error_t& error);

        // Refuses on the first conflict; otherwise `claimed` holds the ids still to stamp (it is cleared first).
        [[nodiscard]] core::error_t collect_claims(const int64_t* ids,
                                                   uint64_t count,
                                                   const transaction_data& txn,
                                                   std::pmr::vector<int64_t>* claimed);
        [[nodiscard]] core::result_wrapper_t<uint64_t> stamp_claimed(std::span<int64_t> claimed,
                                                                     const transaction_data& txn);

        void initialize_scan_with_offset(table_scan_state& state,
                                         const std::vector<storage_index_t>& column_ids,
                                         transaction_data txn,
                                         int64_t start_row,
                                         int64_t end_row);

        std::pmr::memory_resource* resource_;
        core::error_t construction_error_{core::error_t::no_error()};
        std::vector<column_definition_t> column_definitions_;
        // NO LOCK: reachable from exactly one disk agent, and actor-zeta resumes an actor on at
        // most one thread (the parallel replay loop was removed for racing here, TSan-confirmed).
        boost::intrusive_ptr<collection_t> row_groups_;
        // false = superseded by an ALTER successor; destroyed in the same statement that installs
        // the successor, so this should never be observed false live.
        std::atomic<bool> is_root_;
        bool modified_since_checkpoint_{true};
        uint64_t compact_epoch_{0};
        std::string name_;
        // Transaction ids between prepare and release_prepared. Same single-agent ownership as row_groups_.
        std::pmr::vector<uint64_t> prepared_;

        [[nodiscard]] bool stands_at_commit(const transaction_data& txn, uint64_t stamp) const noexcept;
        // The rows `txn` appended, found by their insert stamp: only the rare commit that must check them reads it.
        [[nodiscard]] std::pmr::vector<row_range_t> own_appends(const transaction_data& txn) const;
        [[nodiscard]] core::error_t refuse_nulls_at_commit(const transaction_data& txn,
                                                           const std::pmr::vector<storage_index_t>& columns,
                                                           std::span<const row_range_t> ranges);
        [[nodiscard]] vector::vector_t default_column(uint64_t position, const vector::data_chunk_t& chunk) const;
        [[nodiscard]] core::error_t take_payload_column(uint64_t position,
                                                        vector::vector_t& payload,
                                                        std::vector<vector::vector_t>& physical) const;
    };

} // namespace components::table