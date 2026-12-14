#pragma once
#include "column_data.hpp"
#include "row_version_manager.hpp"
#include "storage/data_pointer.hpp"
#include <boost/smart_ptr/intrusive_ptr.hpp>
#include <limits>
#include <optional>

namespace components::vector {
    class data_chunk_t;
}

namespace components::table {

#ifdef DEV_MODE
    uint64_t gathered_borrowed_strings() noexcept;
    uint64_t string_materializations() noexcept;
    uint64_t gather_rows_fetched() noexcept;
    uint64_t escaping_borrowed_cells() noexcept;
    void note_escaping_borrowed_cells(uint64_t cells) noexcept;
    void note_gather_row_fetched() noexcept;
    void note_string_materialization() noexcept;
    void reset_gathered_borrowed_strings() noexcept;
#endif
    class row_version_manager_t;

    constexpr static uint64_t MAX_ROW_GROUP_SIZE = uint64_t(1) << 30;

    class data_table_t;
    enum class table_scan_type : uint8_t;
    class scan_filter_info;
    class collection_scan_state;
    class column_definition_t;
    class collection_t;

    [[nodiscard]] core::error_t
    unwind_refused(const core::error_t& cause, const core::error_t& unwind, std::pmr::memory_resource* resource);

    class row_group_t : public segment_base_t<row_group_t> {
    public:
        friend class column_data_t;

        row_group_t(collection_t* collection, int64_t start, uint64_t count);
        ~row_group_t() = default;

    private:
        collection_t* collection_;
        // version_info_ is a non-owning cache; SHARED with ALTER successors, so the last row group to die frees it.
        std::atomic<row_version_manager_t*> version_info_ = nullptr;
        boost::intrusive_ptr<row_version_manager_t> owned_version_info_;
        uint64_t current_version_ = 0;
        std::vector<boost::intrusive_ptr<column_data_t>> columns_;

    public:
        void move_to_collection(collection_t* collection, int64_t new_start);
        collection_t& collection() { return *collection_; }

        storage::block_manager_t& block_manager();

        // TODO: type casting
        // std::unique_ptr<row_group_t> alter_type(collection_t* collection, const types::complex_logical_type &target_type, uint64_t changed_idx,
        // collection_scan_state &scan_state, vector::data_chunk_t &scan_chunk);
        // Refuses (out_of_memory) rather than assert-and-break: a successor whose new column is SHORTER
        // than count would let every scan read past its end (and the assert itself vanishes under NDEBUG).
        [[nodiscard]] core::result_wrapper_t<std::unique_ptr<row_group_t>>
        add_column(collection_t* collection,
                   column_definition_t& new_column,
                   const std::optional<vector::vector_t>& default_value,
                   vector::vector_t& intermediate);
        std::unique_ptr<row_group_t> remove_column(collection_t* collection, uint64_t removed_column);

        void initialize_empty(const std::pmr::vector<types::complex_logical_type>& types);

        bool initialize_scan(collection_scan_state& state);
        bool initialize_scan_with_offset(collection_scan_state& state, uint64_t vector_offset);
        bool check_zonemap_segments(collection_scan_state& state);
        void scan(collection_scan_state& state, vector::data_chunk_t& result);
        void scan_committed(collection_scan_state& state, vector::data_chunk_t& result, table_scan_type type);

        void fetch_row(column_fetch_state& state,
                       const std::pmr::vector<storage_index_t>& column_ids,
                       int64_t row_id,
                       vector::data_chunk_t& result,
                       uint64_t result_idx);

        // Point-fetch visibility gate asked BEFORE fetch_row gathers; no version manager means every row is visible.
        bool is_visible(const transaction_data& txn, int64_t row_id);
        // The same gate for fetch_visibility_t::UNDELETED
        bool is_undeleted(const transaction_data& txn, int64_t row_id);

        uint64_t delete_stamp(int64_t row_id);
        void fill_stamps(int64_t row_id, uint64_t count, uint64_t* inserted, uint64_t* deleted);

        void append_version_info(transaction_data txn, uint64_t count);

        void commit_append(uint64_t commit_id, uint64_t row_group_start, uint64_t count);
        void abort_append(uint64_t row_group_start, uint64_t count);
        // The count shrinks even on a column refusal: an untruncated count over a truncated column would over-read.
        // The cut was taken by snapshot_counts when the reverted append began (collection_t keeps one per session).
        [[nodiscard]] core::result_wrapper_t<bool> revert_append(uint64_t row_group_start, cut_cursor_t& cut);
        // Every column's row count, own first then its children, in the order revert_append takes them back.
        void snapshot_counts(append_cut_t& cut);
        // The same for one column only.
        void snapshot_counts(uint64_t column, append_cut_t& cut);

        uint64_t delete_rows(data_table_t& table,
                             int64_t* row_ids,
                             uint64_t count,
                             uint64_t transaction_id,
                             uint64_t sub_id,
                             uint64_t command_id);
        void commit_delete(uint64_t commit_id, uint64_t vector_idx, const delete_info& info);
        void commit_all_deletes(uint64_t txn_id, uint64_t commit_id);
        void revert_all_deletes(uint64_t txn_id, revert_from_t from);

        uint64_t committed_row_count();
        bool has_version_above(uint64_t watermark);

        [[nodiscard]] core::result_wrapper_t<bool> initialize_append(row_group_append_state& append_state);
        [[nodiscard]] core::result_wrapper_t<bool> append(row_group_append_state& append_state,
                                                          vector::data_chunk_t& chunk,
                                                          uint64_t chunk_offset,
                                                          uint64_t append_count);
        [[nodiscard]] core::error_t unwind_append(const append_cut_t& cut, uint64_t column_count);

        void get_column_segment_info(uint64_t row_group_index, std::vector<column_segment_info>& result);

        void collect_disk_block_ids(std::pmr::vector<uint64_t>& out);

        // Caller (table_storage_t::drop_column) must name the outgoing column's blocks BEFORE the rebuild destroys it.
        void collect_column_disk_block_ids(uint64_t column_index, std::pmr::vector<uint64_t>& out);

        [[nodiscard]] core::result_wrapper_t<storage::row_group_pointer_t>
        write_to_disk(storage::partial_block_manager_t& partial_block_manager);
        // A malformed pointer is data_corruption; the load fails loudly instead of returning a half-valid table.
        [[nodiscard]] core::result_wrapper_t<bool> create_from_pointer(const storage::row_group_pointer_t& pointer);

        // Re-points every column's segments to disk through the caller's packer; the caller flushes
        // it before a later scan/eviction can load() them.
        [[nodiscard]] core::result_wrapper_t<bool> transition_to_disk(storage::partial_block_manager_t& pbm);

        uint64_t allocation_size() const { return allocation_size_; }

        void next_vector(collection_scan_state& state);

        uint64_t row_group_size() const;
        row_version_manager_t& get_or_create_version_info();
        boost::intrusive_ptr<row_version_manager_t> get_or_create_version_info_ptr();

        uint64_t calculate_size();

#ifdef DEV_MODE
        const column_data_t* column_identity(uint64_t c) const;
        uint64_t column_owner_count(uint64_t c) const;

        const row_version_manager_t* version_manager_identity() const;
        const row_version_manager_t* version_manager_published() const;
        uint64_t version_manager_owner_count() const;
#endif

    private:
        uint64_t indexing_vector(transaction_data txn,
                                 uint64_t vector_idx,
                                 vector::indexing_vector_t& indexing_vector,
                                 uint64_t max_count);
        boost::intrusive_ptr<row_version_manager_t> get_or_create_version_info_internal();
        row_version_manager_t* version_info();
        void set_version_info(boost::intrusive_ptr<row_version_manager_t> version);
        column_data_t& get_column(uint64_t c);
        column_data_t& get_column(const storage_index_t& c);
        uint64_t get_column_count() const;
        std::vector<boost::intrusive_ptr<column_data_t>>& columns();

        // A scan position the filter does not read.
        static constexpr size_t predicate_input_absent = std::numeric_limits<size_t>::max();
        template<table_scan_type TYPE>
        core::result_wrapper_t<vector::vector_t> evaluate_predicate(collection_scan_state& state,
                                                                    const vector::data_chunk_t& result,
                                                                    uint64_t max_count,
                                                                    std::pmr::vector<size_t>& input_of,
                                                                    std::pmr::vector<vector::vector_t>& inputs);

        template<table_scan_type TYPE>
        void templated_scan(collection_scan_state& state, vector::data_chunk_t& result);

        std::vector<storage::meta_block_pointer_t> column_pointers_;
        std::unique_ptr<std::atomic<bool>[]> is_loaded_;
        uint64_t allocation_size_;
    };
} // namespace components::table