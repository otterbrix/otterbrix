#pragma once

#include <core/result_wrapper.hpp>

#include <components/expressions/forward.hpp>
#include <components/table/row_version_manager.hpp>
#include <components/types/physical_value.hpp>
#include <core/b_plus_tree/b_plus_tree.hpp>
#include <core/pmr/budget_resource.hpp>

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <memory>
#include <memory_resource>
#include <string_view>
#include <utility>
#include <vector>

namespace services::index {

    struct sweep_counts_t {
        uint64_t removed{0};
        uint64_t given_back{0};
    };

    // TODO: add checkpoints to avoid flushing b+tree after each call
    class btree_index_disk_t final {
    public:
        using key_t = components::types::physical_value;
        using path_t = std::filesystem::path;
        using result = std::pmr::vector<int64_t>;

        static constexpr uint64_t default_flush_threshold_{1000};

        btree_index_disk_t(const path_t& path,
                           std::pmr::memory_resource* resource,
                           uint64_t flush_threshold = default_flush_threshold_,
                           uint64_t memory_limit = std::numeric_limits<uint64_t>::max());
        ~btree_index_disk_t();

        btree_index_disk_t(const btree_index_disk_t&) = delete;
        btree_index_disk_t& operator=(const btree_index_disk_t&) = delete;

        [[nodiscard]] std::pmr::memory_resource* resource() const noexcept { return resource_; }

        // Only the entries `txn` reads (record_visible). An undecodable record surfaces as data_corruption, never a
        // fabricated row id 0.
        [[nodiscard]] core::error_t
        find(const key_t& value, const components::table::transaction_data& txn, result& res) const;
        [[nodiscard]] core::error_t scan_range(components::expressions::compare_type compare,
                                               const key_t& value,
                                               const components::table::transaction_data& txn,
                                               result& res) const;

        // Copies out the entry of `row_id` under the key of `probe` whose insert is not aborted and that no one has
        // deleted, preferring one `txn` reads; *found is false when there is none.
        [[nodiscard]] core::error_t find_live_record(core::b_plus_tree::btree_t::item_data probe,
                                                     int64_t row_id,
                                                     const components::table::transaction_data& txn,
                                                     std::pmr::string* record,
                                                     bool* found) const;

        // Replaces the record byte-equal to old_record; *updated is false when there is none.
        // out_of_memory: the record had to move and the tree's memory limit cannot hold it; nothing was changed.
        [[nodiscard]] core::error_t update(core::b_plus_tree::btree_t::item_data old_record,
                                           core::b_plus_tree::btree_t::item_data new_record,
                                           bool* updated);

        // Removes the records no snapshot at or above `watermark` reads, and a dead transaction's inserts; resets a
        // dead transaction's delete stamp. live_txns (sorted) holds every transaction whose pending stamps are alive.
        // out_of_memory: a change the tree could not hold; what was swept before it stays swept.
        [[nodiscard]] core::error_t
        sweep_versions(uint64_t watermark, const std::pmr::vector<uint64_t>& live_txns, sweep_counts_t* counts);

        void drop();
        [[nodiscard]] core::error_t clear();
        // The caller must fail the statement on io_error, or the table and its index silently disagree.
        [[nodiscard]] core::error_t force_flush();

        // Byte-identical records are dropped by the tree (block_t::append); no flush happens per call.
        // out_of_memory: the tree's memory limit cannot hold the change, and nothing was changed.
        [[nodiscard]] core::error_t insert_bulk_unchecked(core::b_plus_tree::btree_t::item_data record);
        [[nodiscard]] core::error_t remove_bulk_unchecked(core::b_plus_tree::btree_t::item_data record);

    private:
        [[nodiscard]] bool should_flush() const noexcept { return ops_since_flush_ >= flush_threshold_; }
        void mark_operation_dirty() noexcept {
            dirty_ = true;
            ++ops_since_flush_;
        }
        [[nodiscard]] bool is_dirty() const noexcept { return dirty_; }
        void reset_flush_state() noexcept {
            dirty_ = false;
            ops_since_flush_ = 0;
        }
        [[nodiscard]] core::error_t flush_if_needed();

        std::pmr::memory_resource* resource_;
        core::pmr::budget_resource_t tree_budget_;
        uint64_t flush_threshold_;
        bool dirty_{false};
        uint64_t ops_since_flush_{0};
        std::filesystem::path path_;
        core::filesystem::local_file_system_t fs_;
        std::unique_ptr<core::b_plus_tree::btree_t> db_;
        // why the last load() built nothing
        core::b_plus_tree::memory_shortfall_t load_shortfall_;
    };

} // namespace services::index
