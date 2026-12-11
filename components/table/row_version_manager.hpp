#pragma once

#include <cassert>
#include <cstdlib>
#include <limits>
#include <memory>

#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include <components/vector/indexing_vector.hpp>
#include <stdexcept>
#include <vector>

namespace components::table {

#ifdef DEV_MODE
    // Version slots visited committing/reverting a transaction's deletes. Measured: committing a
    // one-row DELETE visits 1024 slots (one vector) whatever the table size.
    uint64_t version_slots_visited() noexcept;
    void reset_version_slots_visited() noexcept;

    // A different walk than the one above: commit stamps only touched vectors, cleanup re-counts every tombstone.
    uint64_t cleanup_slots_visited() noexcept;
    void reset_cleanup_slots_visited() noexcept;
#endif
    namespace storage {
        struct meta_block_pointer_t;
    } // namespace storage
    class data_table_t;
    class row_version_manager_t;

    struct delete_info;

    static constexpr uint64_t TRANSACTION_ID_START = uint64_t(4611686018427388000);
    static constexpr uint64_t NOT_DELETED_ID = std::numeric_limits<uint64_t>::max() - 1;
    static constexpr uint64_t ABORTED_ID = std::numeric_limits<uint64_t>::max() - 2;

    // A sanctioned path, not a leftover: 0 is the identity of a write that commits the instant it
    // lands (WAL replay, bootstrap); commit_all_deletes/revert_all_deletes must SKIP it.
    static constexpr uint64_t DIRECT_WRITE_TXN_ID = 0;

    [[nodiscard]] inline constexpr bool is_direct_write_txn(uint64_t transaction_id) noexcept {
        return transaction_id == DIRECT_WRITE_TXN_ID;
    }

    // An empty transaction_data is not RAW: it means "everything COMMITTED".
    // UNDELETED (CREATE INDEX backfill): RAW minus rolled-back inserts and the deletes the transaction sees.
    enum class fetch_visibility_t : uint8_t
    {
        SNAPSHOT = 0,
        RAW = 1,
        UNDELETED = 2
    };

    struct transaction_data {
        transaction_data() = default;
        transaction_data(uint64_t id, uint64_t time)
            : transaction_id(id)
            , start_time(time) {}

        // All commited transactions are affected by read and write
        static transaction_data committed() { return transaction_data{}; }
        // Used by transaction_t::data() to copy from the transaction's pmr-anchored snapshot vector.
        transaction_data(uint64_t id, uint64_t time, uint64_t horizon, const std::pmr::vector<uint64_t>& in_flight)
            : transaction_id(id)
            , start_time(time)
            , snapshot_horizon(horizon)
            , in_flight_snapshot(in_flight.begin(), in_flight.end()) {}

        uint64_t transaction_id{0};
        uint64_t start_time{0};
        uint64_t sub_id{0};
        // The statement's number in its transaction block (PostgreSQL 18's command id): the transaction's own inserts
        // and deletes carry it; 0 outside a block.
        uint64_t command_id{0};
        // A portal reads its transaction's own writes as its DECLARE found them (PostgreSQL 18's curcid): a write of a
        // command at or after this one is not seen; 0 sees them all.
        uint64_t sees_commands_before{0};

        // snapshot_horizon: ids above this committed after the snapshot, invisible. in_flight_snapshot:
        // allocated-but-unpublished ids, invisible even below the horizon. Default = see-all-committed.
        uint64_t snapshot_horizon{std::numeric_limits<uint64_t>::max()};
        // Plain std::vector, not pmr: pmr allocators don't propagate on copy/move assignment.
        std::vector<uint64_t> in_flight_snapshot;
        // Commit snapshot only
        std::vector<uint64_t> committing;
    };

    // Where an undo starts: the writes of sub-transaction sub_id and above, by command command_id and later.
    // {0, 0}: the whole transaction; {s, 0}: ROLLBACK TO; {0, c}: one statement.
    struct revert_from_t {
        uint64_t sub_id{0};
        uint64_t command_id{0};

        [[nodiscard]] bool covers(uint64_t write_sub_id, uint64_t write_command_id) const noexcept {
            return write_sub_id >= sub_id && write_command_id >= command_id;
        }
        [[nodiscard]] bool whole_transaction() const noexcept { return sub_id == 0 && command_id == 0; }
    };

    // The one visibility rule of a version stamp, for the table and the indexes alike. `command`: the command id the
    // stamp was written by, read only when the stamp is txn's own; 0 when it was no command's write.
    [[nodiscard]] bool version_visible(const transaction_data& txn, uint64_t stamp, uint64_t command) noexcept;

    enum class chunk_info_type : uint8_t
    {
        CONSTANT_INFO,
        VECTOR_INFO,
        EMPTY_INFO
    };

    class chunk_info {
    public:
        chunk_info(int64_t start, chunk_info_type type)
            : start(start)
            , type(type) {}
        virtual ~chunk_info() = default;

        int64_t start;
        chunk_info_type type;

        virtual uint64_t indexing_vector(transaction_data transaction,
                                         vector::indexing_vector_t& indexing_vector,
                                         uint64_t max_count) = 0;
        virtual bool fetch(const transaction_data& transaction, int64_t row) = 0;
        // Not rolled back, and not deleted for `transaction` (fetch_visibility_t::UNDELETED)
        virtual bool fetch_undeleted(const transaction_data& transaction, int64_t row) = 0;
        virtual void commit_append(uint64_t commit_id, uint64_t start, uint64_t end) = 0;
        virtual uint64_t committed_deleted_count(uint64_t max_count) = 0;
        virtual bool has_version_above(uint64_t watermark, uint64_t max_count) const = 0;
        virtual bool cleanup(uint64_t lowest_transaction, std::unique_ptr<chunk_info>& result) const;

        virtual bool has_deletes() const = 0;

        template<class TARGET>
        TARGET& cast() {
            return reinterpret_cast<TARGET&>(*this);
        }

        template<class TARGET>
        const TARGET& cast() const {
            return reinterpret_cast<const TARGET&>(*this);
        }
    };

    class chunk_constant_info : public chunk_info {
    public:
        static constexpr chunk_info_type TYPE = chunk_info_type::CONSTANT_INFO;

        explicit chunk_constant_info(int64_t start);

        uint64_t insert_id;
        uint64_t delete_id;
        // The command id of the transaction's own insert (see transaction_data::command_id).
        uint64_t insert_command_id{0};

        uint64_t indexing_vector(transaction_data transaction,
                                 vector::indexing_vector_t& indexing_vector,
                                 uint64_t max_count) override;
        bool fetch(const transaction_data& transaction, int64_t row) override;
        bool fetch_undeleted(const transaction_data& transaction, int64_t row) override;
        void commit_append(uint64_t commit_id, uint64_t start, uint64_t end) override;
        uint64_t committed_deleted_count(uint64_t max_count) override;
        bool has_version_above(uint64_t watermark, uint64_t max_count) const override;
        bool cleanup(uint64_t lowest_transaction, std::unique_ptr<chunk_info>& result) const override;

        bool has_deletes() const override;

    private:
        template<class OP>
        uint64_t templated_indexing_vector(const transaction_data& txn,
                                           vector::indexing_vector_t& indexing_vector,
                                           uint64_t max_count) const;
    };

    class chunk_vector_info : public chunk_info {
    public:
        static constexpr chunk_info_type TYPE = chunk_info_type::VECTOR_INFO;

        explicit chunk_vector_info(int64_t start);

        uint64_t inserted[vector::DEFAULT_VECTOR_CAPACITY];
        uint64_t insert_id;
        bool same_inserted_id;
        uint64_t deleted[vector::DEFAULT_VECTOR_CAPACITY];
        bool any_deleted;
        std::unique_ptr<uint64_t[]> deleted_sub_ids;
        // The command ids of the transaction's own inserts and deletes; made by the first write of a command in a block.
        std::unique_ptr<uint64_t[]> inserted_command_ids;
        std::unique_ptr<uint64_t[]> deleted_command_ids;

        uint64_t indexing_vector(transaction_data transaction,
                                 vector::indexing_vector_t& indexing_vector,
                                 uint64_t max_count) override;
        bool fetch(const transaction_data& transaction, int64_t row) override;
        bool fetch_undeleted(const transaction_data& transaction, int64_t row) override;
        void commit_append(uint64_t commit_id, uint64_t start, uint64_t end) override;
        bool cleanup(uint64_t lowest_transaction, std::unique_ptr<chunk_info>& result) const override;
        uint64_t committed_deleted_count(uint64_t max_count) override;
        bool has_version_above(uint64_t watermark, uint64_t max_count) const override;

        void append(uint64_t start, uint64_t end, uint64_t commit_id, uint64_t command_id);

        uint64_t
        delete_rows(uint64_t transaction_id, uint64_t sub_id, uint64_t command_id, int64_t rows[], uint64_t count);
        void commit_delete(uint64_t commit_id, const delete_info& info);
        void commit_all_deletes(uint64_t txn_id, uint64_t commit_id);
        void revert_all_deletes(uint64_t txn_id, revert_from_t from);

        bool has_deletes() const override;

    private:
        template<class OP>
        uint64_t templated_indexing_vector(const transaction_data& txn,
                                           vector::indexing_vector_t& indexing_vector,
                                           uint64_t max_count) const;
    };

    struct delete_info {
        data_table_t* table;
        row_version_manager_t* version_info;
        uint64_t vector_idx;
        uint64_t count;
        uint64_t base_row;
        bool is_consecutive;

        uint16_t* get_rows() {
            assert(!is_consecutive && "delete_info is consecutive - rows are not accessible");
            if (is_consecutive) {
                std::abort();
            }
            return rows;
        }
        const uint16_t* get_rows() const {
            assert(!is_consecutive && "delete_info is consecutive - rows are not accessible");
            if (is_consecutive) {
                std::abort();
            }
            return rows;
        }

    private:
        uint16_t rows[1] = {};
    };

    // Every vector_idx/row-offset below is GROUP-LOCAL; fetch() is the exception, taking a
    // collection-ABSOLUTE row rebased via start_. Ownership is SHARED with ALTER successors.
    class row_version_manager_t final : public boost::intrusive_ref_counter<row_version_manager_t> {
    public:
        explicit row_version_manager_t(int64_t start) noexcept;

        int64_t start() const { return start_; }
        void set_start(int64_t start);
        uint64_t committed_deleted_count(uint64_t count);
        bool has_version_above(uint64_t watermark, uint64_t count);

        uint64_t indexing_vector(transaction_data transaction,
                                 uint64_t vector_idx,
                                 vector::indexing_vector_t& indexing_vector,
                                 uint64_t max_count);
        bool fetch(const transaction_data& transaction, uint64_t row);
        bool fetch_undeleted(const transaction_data& transaction, uint64_t row);
        uint64_t delete_stamp(uint64_t row);
        void fill_stamps(uint64_t row, uint64_t count, uint64_t* inserted, uint64_t* deleted);

        void append_version_info(transaction_data transaction,
                                 uint64_t count,
                                 uint64_t row_group_start,
                                 uint64_t row_group_end);
        void commit_append(uint64_t commit_id, uint64_t row_group_start, uint64_t count);
        void abort_append(uint64_t row_group_start, uint64_t count);
        void revert_append(uint64_t start_row);
        void cleanup_append(uint64_t lowest_active_transaction, uint64_t row_group_start, uint64_t count);

        uint64_t delete_rows(uint64_t vector_idx,
                             uint64_t transaction_id,
                             uint64_t sub_id,
                             uint64_t command_id,
                             int64_t rows[],
                             uint64_t count);
        void commit_delete(uint64_t vector_idx, uint64_t commit_id, const delete_info& info);
        void commit_all_deletes(uint64_t txn_id, uint64_t commit_id);
        void revert_all_deletes(uint64_t txn_id, revert_from_t from);

    private:
        chunk_info* get_chunk_info(uint64_t vector_idx);
        chunk_vector_info& vector_info(uint64_t vector_idx);
        void fill_vector_info(uint64_t vector_idx);

        // Single-owner for these MEMBERS (see the proof on data_table_t), unlike the manager object.
        int64_t start_;
        std::vector<std::unique_ptr<chunk_info>> vector_info_;
        bool has_changes_;
        std::vector<storage::meta_block_pointer_t> storage_pointers_;
    };

} // namespace components::table