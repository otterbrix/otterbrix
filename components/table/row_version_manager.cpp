#include "row_version_manager.hpp"

#include <algorithm>
#include <atomic>
#include <core/tracy/tracy.hpp>

#include <cassert>
#include <cstdlib>

#include "collection.hpp"

namespace components::table {

#ifdef DEV_MODE
    namespace {
        std::atomic<uint64_t> g_version_slots_visited{0};
        std::atomic<uint64_t> g_cleanup_slots_visited{0};
    } // namespace
    uint64_t version_slots_visited() noexcept { return g_version_slots_visited.load(std::memory_order_relaxed); }
    void reset_version_slots_visited() noexcept { g_version_slots_visited.store(0, std::memory_order_relaxed); }
    uint64_t cleanup_slots_visited() noexcept { return g_cleanup_slots_visited.load(std::memory_order_relaxed); }
    void reset_cleanup_slots_visited() noexcept { g_cleanup_slots_visited.store(0, std::memory_order_relaxed); }
#endif

    // in_flight_snapshot holds ids committed but not yet publish()-published, along with
    // still-running ones — both count as not-yet-visible. NOT_DELETED_ID is huge (>> TRANSACTION_ID_START),
    // so the id >= TRANSACTION_ID_START check below already treats it as pending for free.
    // `command` counts only for the transaction's own stamps, as PostgreSQL 18 compares cmin / cmax with curcid only
    // for them.
    bool version_visible(const transaction_data& txn, uint64_t stamp, uint64_t command) noexcept {
        if (txn.transaction_id != 0 && stamp == txn.transaction_id) {
            return txn.sees_commands_before == 0 || command < txn.sees_commands_before;
        }
        if (stamp >= TRANSACTION_ID_START) {
            return std::binary_search(txn.committing.begin(), txn.committing.end(), stamp);
        }
        if (stamp > txn.snapshot_horizon) {
            return false;
        }
        return !std::binary_search(txn.in_flight_snapshot.begin(), txn.in_flight_snapshot.end(), stamp);
    }

    // `commands`: the command ids of the stamps, null when none was a write of a command.
    struct transaction_version_operator {
        static bool
        use_inserted_version(const transaction_data& txn, uint64_t id, const uint64_t* commands, uint64_t row) {
            return version_visible(txn, id, commands == nullptr ? 0 : commands[row]);
        }

        static bool
        use_deleted_version(const transaction_data& txn, uint64_t id, const uint64_t* commands, uint64_t row) {
            return !use_inserted_version(txn, id, commands, row);
        }
    };

    static bool use_version(const transaction_data& transaction, uint64_t id, const uint64_t* commands, uint64_t row) {
        return transaction_version_operator::use_inserted_version(transaction, id, commands, row);
    }

    bool chunk_info::cleanup(uint64_t /* lowest_transaction */, std::unique_ptr<chunk_info>& /* result */) const {
        return false;
    }

    chunk_constant_info::chunk_constant_info(int64_t start)
        : chunk_info(start, chunk_info_type::CONSTANT_INFO)
        , insert_id(0)
        , delete_id(NOT_DELETED_ID) {}

    template<class OP>
    uint64_t chunk_constant_info::templated_indexing_vector(const transaction_data& txn,
                                                            vector::indexing_vector_t&,
                                                            uint64_t max_count) const {
        if (OP::use_inserted_version(txn, insert_id, &insert_command_id, 0) &&
            OP::use_deleted_version(txn, delete_id, nullptr, 0)) {
            return max_count;
        }
        return 0;
    }

    uint64_t chunk_constant_info::indexing_vector(transaction_data transaction,
                                                  vector::indexing_vector_t& indexing_vector,
                                                  uint64_t max_count) {
        return templated_indexing_vector<transaction_version_operator>(transaction, indexing_vector, max_count);
    }

    bool chunk_constant_info::fetch(const transaction_data& transaction, int64_t) {
        return use_version(transaction, insert_id, &insert_command_id, 0) &&
               !use_version(transaction, delete_id, nullptr, 0);
    }

    bool chunk_constant_info::fetch_undeleted(const transaction_data& transaction, int64_t) {
        return insert_id != ABORTED_ID && !use_version(transaction, delete_id, nullptr, 0);
    }

    void chunk_constant_info::commit_append(uint64_t commit_id, uint64_t start, uint64_t end) {
        assert((start == 0 && end == vector::DEFAULT_VECTOR_CAPACITY) &&
               "chunk_constant_info::commit_append does not cover whole range");
        if (start != 0 || end != vector::DEFAULT_VECTOR_CAPACITY) {
            std::abort();
        }
        insert_id = commit_id;
        insert_command_id = 0;
    }

    bool chunk_constant_info::has_deletes() const {
        bool is_deleted = insert_id >= TRANSACTION_ID_START || delete_id < TRANSACTION_ID_START;
        return is_deleted;
    }

    uint64_t chunk_constant_info::committed_deleted_count(uint64_t max_count) {
        return delete_id < TRANSACTION_ID_START ? max_count : 0;
    }

    bool chunk_constant_info::has_version_above(uint64_t watermark, uint64_t /*max_count*/) const {
        // Pending txn ids (>= TRANSACTION_ID_START) are always above any watermark
        // (watermarks live in the commit-id/timestamp space far below 2^62).
        if (insert_id > watermark) {
            return true;
        }
        return delete_id != NOT_DELETED_ID && delete_id > watermark;
    }

    bool chunk_constant_info::cleanup(uint64_t lowest_transaction, std::unique_ptr<chunk_info>&) const {
        if (insert_id > lowest_transaction) {
            return false;
        }
        // Any delete stamp pins this slot, committed or not: returning true here would let
        // cleanup_append install a null chunk_info — "all rows visible" — resurrecting every deleted row.
        if (delete_id != NOT_DELETED_ID) {
            return false;
        }
        return true;
    }

    chunk_vector_info::chunk_vector_info(int64_t start)
        : chunk_info(start, chunk_info_type::VECTOR_INFO)
        , insert_id(0)
        , same_inserted_id(true)
        , any_deleted(false) {
        for (uint64_t i = 0; i < vector::DEFAULT_VECTOR_CAPACITY; i++) {
            inserted[i] = 0;
            deleted[i] = NOT_DELETED_ID;
        }
    }

    template<class OP>
    uint64_t chunk_vector_info::templated_indexing_vector(const transaction_data& txn,
                                                          vector::indexing_vector_t& indexing_vector,
                                                          uint64_t max_count) const {
        uint64_t count = 0;
        const uint64_t* inserted_commands = inserted_command_ids.get();
        const uint64_t* deleted_commands = deleted_command_ids.get();
        // The transaction's own rows of several commands, read by a portal: one insert id, but not one answer.
        const bool same_insert =
            same_inserted_id &&
            !(inserted_commands != nullptr && insert_id == txn.transaction_id && txn.sees_commands_before != 0);
        if (same_insert && !any_deleted) {
            if (OP::use_inserted_version(txn, insert_id, nullptr, 0)) {
                return max_count;
            } else {
                return 0;
            }
        } else if (same_insert) {
            if (!OP::use_inserted_version(txn, insert_id, nullptr, 0)) {
                return 0;
            }
            for (uint64_t i = 0; i < max_count; i++) {
                if (OP::use_deleted_version(txn, deleted[i], deleted_commands, i)) {
                    indexing_vector.set_index(count++, i);
                }
            }
        } else if (!any_deleted) {
            for (uint64_t i = 0; i < max_count; i++) {
                if (OP::use_inserted_version(txn, inserted[i], inserted_commands, i)) {
                    indexing_vector.set_index(count++, i);
                }
            }
        } else {
            for (uint64_t i = 0; i < max_count; i++) {
                if (OP::use_inserted_version(txn, inserted[i], inserted_commands, i) &&
                    OP::use_deleted_version(txn, deleted[i], deleted_commands, i)) {
                    indexing_vector.set_index(count++, i);
                }
            }
        }
        return count;
    }

    uint64_t chunk_vector_info::indexing_vector(transaction_data transaction,
                                                vector::indexing_vector_t& indx_vector,
                                                uint64_t max_count) {
        return templated_indexing_vector<transaction_version_operator>(transaction, indx_vector, max_count);
    }

    bool chunk_vector_info::fetch(const transaction_data& transaction, int64_t row) {
        const auto slot = static_cast<uint64_t>(row);
        return use_version(transaction, inserted[row], inserted_command_ids.get(), slot) &&
               !use_version(transaction, deleted[row], deleted_command_ids.get(), slot);
    }

    bool chunk_vector_info::fetch_undeleted(const transaction_data& transaction, int64_t row) {
        const auto slot = static_cast<uint64_t>(row);
        return inserted[row] != ABORTED_ID && !use_version(transaction, deleted[row], deleted_command_ids.get(), slot);
    }

    uint64_t chunk_vector_info::delete_rows(uint64_t transaction_id,
                                            uint64_t sub_id,
                                            uint64_t command_id,
                                            int64_t rows[],
                                            uint64_t count) {
        any_deleted = true;
        if (sub_id != 0 && !deleted_sub_ids) {
            deleted_sub_ids = std::make_unique<uint64_t[]>(vector::DEFAULT_VECTOR_CAPACITY);
        }
        if (command_id != 0 && !deleted_command_ids) {
            deleted_command_ids = std::make_unique<uint64_t[]>(vector::DEFAULT_VECTOR_CAPACITY);
        }

        // data_table_t::delete_rows deals with taken slots
        for (uint64_t i = 0; i < count; i++) {
            assert(deleted[rows[i]] == NOT_DELETED_ID && "chunk_vector_info::delete_rows: the slot is taken");
            deleted[rows[i]] = transaction_id;
            if (deleted_sub_ids) {
                deleted_sub_ids[static_cast<std::size_t>(rows[i])] = sub_id;
            }
            if (deleted_command_ids) {
                deleted_command_ids[static_cast<std::size_t>(rows[i])] = command_id;
            }
        }
        return count;
    }

    void chunk_vector_info::commit_delete(uint64_t commit_id, const delete_info& info) {
        if (info.is_consecutive) {
            for (uint64_t i = 0; i < info.count; i++) {
                deleted[i] = commit_id;
            }
        } else {
            auto rows = info.get_rows();
            for (uint64_t i = 0; i < info.count; i++) {
                deleted[rows[i]] = commit_id;
            }
        }
    }

    void chunk_vector_info::commit_all_deletes(uint64_t txn_id, uint64_t commit_id) {
        if (!any_deleted) {
            return;
        }
#ifdef DEV_MODE
        g_version_slots_visited.fetch_add(vector::DEFAULT_VECTOR_CAPACITY, std::memory_order_relaxed);
#endif
        for (uint64_t i = 0; i < vector::DEFAULT_VECTOR_CAPACITY; i++) {
            if (deleted[i] == txn_id) {
                deleted[i] = commit_id;
            }
        }
    }

    void chunk_vector_info::revert_all_deletes(uint64_t txn_id, revert_from_t from) {
        // Reverses commit_all_deletes: un-stamps this txn's pending deletes back to NOT_DELETED_ID so an
        // aborted DELETE leaves rows visible again. any_deleted stays as-is — a conservative hint;
        // indexing/cleanup re-check each slot.
        if (!any_deleted) {
            return;
        }
        // An absent array holds only 0s: no delete here was made at a later sub-transaction or command
        if ((from.sub_id != 0 && !deleted_sub_ids) || (from.command_id != 0 && !deleted_command_ids)) {
            return;
        }
#ifdef DEV_MODE
        g_version_slots_visited.fetch_add(vector::DEFAULT_VECTOR_CAPACITY, std::memory_order_relaxed);
#endif
        for (uint64_t i = 0; i < vector::DEFAULT_VECTOR_CAPACITY; i++) {
            if (deleted[i] != txn_id) {
                continue;
            }
            const uint64_t sub_id = deleted_sub_ids ? deleted_sub_ids[i] : 0;
            const uint64_t command_id = deleted_command_ids ? deleted_command_ids[i] : 0;
            if (from.covers(sub_id, command_id)) {
                deleted[i] = NOT_DELETED_ID;
            }
        }
    }

    void chunk_vector_info::append(uint64_t start, uint64_t end, uint64_t commit_id, uint64_t command_id) {
        if (start == 0) {
            insert_id = commit_id;
        } else if (insert_id != commit_id) {
            same_inserted_id = false;
            insert_id = NOT_DELETED_ID;
        }
        for (uint64_t i = start; i < end; i++) {
            inserted[i] = commit_id;
        }
        if (command_id != 0 && !inserted_command_ids) {
            inserted_command_ids = std::make_unique<uint64_t[]>(vector::DEFAULT_VECTOR_CAPACITY);
        }
        if (inserted_command_ids) {
            std::fill(inserted_command_ids.get() + start, inserted_command_ids.get() + end, command_id);
        }
    }

    void chunk_vector_info::commit_append(uint64_t commit_id, uint64_t start, uint64_t end) {
        if (same_inserted_id) {
            insert_id = commit_id;
        }
        for (uint64_t i = start; i < end; i++) {
            inserted[i] = commit_id;
        }
    }

    bool chunk_vector_info::cleanup(uint64_t lowest_transaction, std::unique_ptr<chunk_info>& result) const {
        if (!same_inserted_id) {
            for (uint64_t idx = 0; idx < vector::DEFAULT_VECTOR_CAPACITY; idx++) {
                if (inserted[idx] > lowest_transaction) {
                    return false;
                }
            }
        } else if (insert_id > lowest_transaction) {
            return false;
        }

        if (any_deleted) {
            bool any_delete_stamp = false;
            bool all_deleted = true;
            bool same_delete_id = true;
            uint64_t first_delete_id = NOT_DELETED_ID;
            for (uint64_t i = 0; i < vector::DEFAULT_VECTOR_CAPACITY; i++) {
                if (deleted[i] == NOT_DELETED_ID) {
                    all_deleted = false;
                    continue;
                }
                if (deleted[i] >= TRANSACTION_ID_START || deleted[i] > lowest_transaction) {
                    return false;
                }
                if (!any_delete_stamp) {
                    first_delete_id = deleted[i];
                } else if (deleted[i] != first_delete_id) {
                    same_delete_id = false;
                }
                any_delete_stamp = true;
            }
            // A committed delete stamp must survive: cleanup_append installs `result` here, and a null
            // slot means all rows visible again (see chunk_constant_info::cleanup).
            if (all_deleted && same_delete_id) {
                // Collapsing to a constant_info only works when every row shares ONE delete id — mixed
                // ids would rewrite some rows' delete time, hiding or revealing rows a snapshot must not.
                auto constant = std::make_unique<chunk_constant_info>(start);
                constant->insert_id = same_inserted_id ? insert_id : inserted[0];
                constant->delete_id = first_delete_id;
                result = std::move(constant);
                return true;
            }
            if (any_delete_stamp) {
                // Partial or mixed-id deletes: per-row stamps are the only record of which rows went
                // and when, so nothing here is reclaimable — physical reclaim is data_table_t::compact's job.
                return false;
            }
            // any_deleted can be a stale hint from revert_all_deletes with no stamps left; the slot is
            // still reclaimable on the insert-only terms below.
        }
        return true;
    }

    bool chunk_vector_info::has_deletes() const { return any_deleted; }

    bool chunk_vector_info::has_version_above(uint64_t watermark, uint64_t max_count) const {
        if (same_inserted_id) {
            if (insert_id > watermark) {
                return true;
            }
        } else {
            for (uint64_t i = 0; i < max_count; i++) {
                if (inserted[i] > watermark) {
                    return true;
                }
            }
        }
        if (any_deleted) {
            for (uint64_t i = 0; i < max_count; i++) {
                if (deleted[i] != NOT_DELETED_ID && deleted[i] > watermark) {
                    return true;
                }
            }
        }
        return false;
    }

    uint64_t chunk_vector_info::committed_deleted_count(uint64_t max_count) {
        if (!any_deleted) {
            return 0;
        }
#ifdef DEV_MODE
        g_cleanup_slots_visited.fetch_add(max_count, std::memory_order_relaxed);
#endif
        uint64_t delete_count = 0;
        for (uint64_t i = 0; i < max_count; i++) {
            if (deleted[i] < TRANSACTION_ID_START) {
                delete_count++;
            }
        }
        return delete_count;
    }

    row_version_manager_t::row_version_manager_t(int64_t start) noexcept
        : start_(start)
        , has_changes_(false) {}

    void row_version_manager_t::set_start(int64_t new_start) {
        this->start_ = new_start;
        int64_t current_start = start_;
        for (auto& info : vector_info_) {
            if (info) {
                info->start = current_start;
            }
            current_start += static_cast<int64_t>(vector::DEFAULT_VECTOR_CAPACITY);
        }
    }

    uint64_t row_version_manager_t::committed_deleted_count(uint64_t count) {
        uint64_t deleted_count = 0;
        for (uint64_t r = 0, i = 0; r < count; r += vector::DEFAULT_VECTOR_CAPACITY, i++) {
            if (i >= vector_info_.size() || !vector_info_[i]) {
                continue;
            }
            uint64_t max_count = std::min<uint64_t>(vector::DEFAULT_VECTOR_CAPACITY, count - r);
            if (max_count == 0) {
                break;
            }
            deleted_count += vector_info_[i]->committed_deleted_count(max_count);
        }
        return deleted_count;
    }

    bool row_version_manager_t::has_version_above(uint64_t watermark, uint64_t count) {
        for (uint64_t r = 0, i = 0; r < count; r += vector::DEFAULT_VECTOR_CAPACITY, i++) {
            if (i >= vector_info_.size() || !vector_info_[i]) {
                continue;
            }
            // Bound by the live row count: revert_append truncates rows but may
            // leave stale pending stamps in the tail of a partial vector.
            uint64_t max_count = std::min<uint64_t>(vector::DEFAULT_VECTOR_CAPACITY, count - r);
            if (max_count == 0) {
                break;
            }
            if (vector_info_[i]->has_version_above(watermark, max_count)) {
                return true;
            }
        }
        return false;
    }

    chunk_info* row_version_manager_t::get_chunk_info(uint64_t vector_idx) {
        if (vector_idx >= vector_info_.size()) {
            return nullptr;
        }
        return vector_info_[vector_idx].get();
    }

    uint64_t row_version_manager_t::indexing_vector(transaction_data transaction,
                                                    uint64_t vector_idx,
                                                    vector::indexing_vector_t& indexing_vector,
                                                    uint64_t max_count) {
        auto chunk_info = get_chunk_info(vector_idx);
        if (!chunk_info) {
            return max_count;
        }
        return chunk_info->indexing_vector(transaction, indexing_vector, max_count);
    }

    bool row_version_manager_t::fetch(const transaction_data& transaction, uint64_t row) {
        // `row` is collection-absolute; vector_info_ slots are group-local, so fetch rebases by start_
        // (which moves with the group via row_group_t::move_to_collection).
        assert(row >= static_cast<uint64_t>(start_));
        const uint64_t local_row = row - static_cast<uint64_t>(start_);
        uint64_t vector_index = local_row / vector::DEFAULT_VECTOR_CAPACITY;
        auto info = get_chunk_info(vector_index);
        if (!info) {
            return true;
        }
        return info->fetch(transaction,
                           static_cast<int64_t>(local_row - vector_index * vector::DEFAULT_VECTOR_CAPACITY));
    }

    bool row_version_manager_t::fetch_undeleted(const transaction_data& transaction, uint64_t row) {
        assert(row >= static_cast<uint64_t>(start_));
        const uint64_t local_row = row - static_cast<uint64_t>(start_);
        const uint64_t vector_index = local_row / vector::DEFAULT_VECTOR_CAPACITY;
        auto* info = get_chunk_info(vector_index);
        if (!info) {
            return true;
        }
        return info->fetch_undeleted(transaction,
                                     static_cast<int64_t>(local_row - vector_index * vector::DEFAULT_VECTOR_CAPACITY));
    }

    uint64_t row_version_manager_t::delete_stamp(uint64_t row) {
        assert(row >= static_cast<uint64_t>(start_));
        const uint64_t local_row = row - static_cast<uint64_t>(start_);
        const uint64_t vector_index = local_row / vector::DEFAULT_VECTOR_CAPACITY;
        auto* info = get_chunk_info(vector_index);
        if (!info) {
            return NOT_DELETED_ID;
        }
        const uint64_t idx = local_row - vector_index * vector::DEFAULT_VECTOR_CAPACITY;
        if (info->type == chunk_info_type::CONSTANT_INFO) {
            return info->cast<chunk_constant_info>().delete_id;
        }
        return info->cast<chunk_vector_info>().deleted[idx];
    }

    void row_version_manager_t::fill_stamps(uint64_t row, uint64_t count, uint64_t* inserted, uint64_t* deleted) {
        assert(row >= static_cast<uint64_t>(start_));
        uint64_t local_row = row - static_cast<uint64_t>(start_);
        uint64_t filled = 0;
        while (filled < count) {
            const uint64_t vector_index = local_row / vector::DEFAULT_VECTOR_CAPACITY;
            const uint64_t idx = local_row - vector_index * vector::DEFAULT_VECTOR_CAPACITY;
            const uint64_t take = std::min(count - filled, vector::DEFAULT_VECTOR_CAPACITY - idx);
            auto* info = get_chunk_info(vector_index);
            if (!info) {
                // No version info: committed as it landed, never deleted.
                std::fill_n(inserted + filled, take, uint64_t{0});
                std::fill_n(deleted + filled, take, NOT_DELETED_ID);
            } else if (info->type == chunk_info_type::CONSTANT_INFO) {
                const auto& constant = info->cast<chunk_constant_info>();
                std::fill_n(inserted + filled, take, constant.insert_id);
                std::fill_n(deleted + filled, take, constant.delete_id);
            } else {
                const auto& vector_info = info->cast<chunk_vector_info>();
                std::copy_n(vector_info.inserted + idx, take, inserted + filled);
                std::copy_n(vector_info.deleted + idx, take, deleted + filled);
            }
            filled += take;
            local_row += take;
        }
    }

    void row_version_manager_t::fill_vector_info(uint64_t vector_idx) {
        if (vector_idx < vector_info_.size()) {
            return;
        }
        vector_info_.reserve(vector_idx + 1);
        for (uint64_t i = vector_info_.size(); i <= vector_idx; i++) {
            vector_info_.emplace_back();
        }
    }

    void row_version_manager_t::append_version_info(transaction_data transaction,
                                                    uint64_t,
                                                    uint64_t row_group_start,
                                                    uint64_t row_group_end) {
        OTB_ZONE_N("row_version_manager::append_version_info");
        has_changes_ = true;
        uint64_t start_vector_idx = row_group_start / vector::DEFAULT_VECTOR_CAPACITY;
        uint64_t end_vector_idx = (row_group_end - 1) / vector::DEFAULT_VECTOR_CAPACITY;
        fill_vector_info(end_vector_idx);

        for (uint64_t vector_idx = start_vector_idx; vector_idx <= end_vector_idx; vector_idx++) {
            uint64_t vector_start = vector_idx == start_vector_idx
                                        ? row_group_start - start_vector_idx * vector::DEFAULT_VECTOR_CAPACITY
                                        : 0;
            uint64_t vector_end = vector_idx == end_vector_idx
                                      ? row_group_end - end_vector_idx * vector::DEFAULT_VECTOR_CAPACITY
                                      : vector::DEFAULT_VECTOR_CAPACITY;
            if (vector_start == 0 && vector_end == vector::DEFAULT_VECTOR_CAPACITY) {
                auto constant_info = std::make_unique<chunk_constant_info>(
                    start_ + static_cast<int64_t>(vector_idx * vector::DEFAULT_VECTOR_CAPACITY));
                constant_info->insert_id = transaction.transaction_id;
                constant_info->delete_id = NOT_DELETED_ID;
                constant_info->insert_command_id = transaction.command_id;
                vector_info_[vector_idx] = std::move(constant_info);
            } else {
                chunk_vector_info* new_info;
                if (!vector_info_[vector_idx]) {
                    auto insert_info = std::make_unique<chunk_vector_info>(
                        start_ + static_cast<int64_t>(vector_idx * vector::DEFAULT_VECTOR_CAPACITY));
                    new_info = insert_info.get();
                    vector_info_[vector_idx] = std::move(insert_info);
                } else if (vector_info_[vector_idx]->type == chunk_info_type::VECTOR_INFO) {
                    new_info = &vector_info_[vector_idx]->cast<chunk_vector_info>();
                } else {
                    assert(false && "Error in row_version_manager_t::append_version_info - "
                                    "expected either a chunk_vector_info or no version info");
                    std::abort();
                }
                new_info->append(vector_start, vector_end, transaction.transaction_id, transaction.command_id);
            }
        }
    }

    void row_version_manager_t::commit_append(uint64_t commit_id, uint64_t row_group_start, uint64_t count) {
        OTB_ZONE_N("row_version_manager::commit_append");
        if (count == 0) {
            return;
        }
        uint64_t row_group_end = row_group_start + count;

        uint64_t start_vector_idx = row_group_start / vector::DEFAULT_VECTOR_CAPACITY;
        uint64_t end_vector_idx = (row_group_end - 1) / vector::DEFAULT_VECTOR_CAPACITY;
        for (uint64_t vector_idx = start_vector_idx; vector_idx <= end_vector_idx; vector_idx++) {
            uint64_t vstart = vector_idx == start_vector_idx
                                  ? row_group_start - start_vector_idx * vector::DEFAULT_VECTOR_CAPACITY
                                  : 0;
            uint64_t vend = vector_idx == end_vector_idx
                                ? row_group_end - end_vector_idx * vector::DEFAULT_VECTOR_CAPACITY
                                : vector::DEFAULT_VECTOR_CAPACITY;
            auto& info = *vector_info_[vector_idx];
            info.commit_append(commit_id, vstart, vend);
        }
    }

    void row_version_manager_t::abort_append(uint64_t row_group_start, uint64_t count) {
        OTB_ZONE_N("row_version_manager::abort_append");
        has_changes_ = true;
        commit_append(ABORTED_ID, row_group_start, count);
    }

    void row_version_manager_t::cleanup_append(uint64_t lowest_active_transaction,
                                               uint64_t row_group_start,
                                               uint64_t count) {
        OTB_ZONE_N("row_version_manager::cleanup_append");
        if (count == 0) {
            return;
        }
        uint64_t row_group_end = row_group_start + count;

        uint64_t start_vector_idx = row_group_start / vector::DEFAULT_VECTOR_CAPACITY;
        uint64_t end_vector_idx = (row_group_end - 1) / vector::DEFAULT_VECTOR_CAPACITY;
        for (uint64_t vector_idx = start_vector_idx; vector_idx <= end_vector_idx; vector_idx++) {
            uint64_t vcount = vector_idx == end_vector_idx
                                  ? row_group_end - end_vector_idx * vector::DEFAULT_VECTOR_CAPACITY
                                  : vector::DEFAULT_VECTOR_CAPACITY;
            if (vcount != vector::DEFAULT_VECTOR_CAPACITY) {
                continue;
            }
            if (vector_idx >= vector_info_.size() || !vector_info_[vector_idx]) {
                continue;
            }
            auto& info = *vector_info_[vector_idx];
            std::unique_ptr<chunk_info> new_info;
            auto cleanup = info.cleanup(lowest_active_transaction, new_info);
            if (cleanup) {
                vector_info_[vector_idx] = std::move(new_info);
            }
        }
    }

    void row_version_manager_t::revert_append(uint64_t start_row) {
        OTB_ZONE_N("row_version_manager::revert_append");
        uint64_t start_vector_idx =
            (start_row + (vector::DEFAULT_VECTOR_CAPACITY - 1)) / vector::DEFAULT_VECTOR_CAPACITY;
        for (uint64_t vector_idx = start_vector_idx; vector_idx < vector_info_.size(); vector_idx++) {
            vector_info_[vector_idx].reset();
        }
    }

    chunk_vector_info& row_version_manager_t::vector_info(uint64_t vector_idx) {
        fill_vector_info(vector_idx);

        if (!vector_info_[vector_idx]) {
            vector_info_[vector_idx] = std::make_unique<chunk_vector_info>(
                start_ + static_cast<int64_t>(vector_idx * vector::DEFAULT_VECTOR_CAPACITY));
        } else if (vector_info_[vector_idx]->type == chunk_info_type::CONSTANT_INFO) {
            auto& constant = vector_info_[vector_idx]->cast<chunk_constant_info>();
            auto new_info = std::make_unique<chunk_vector_info>(
                start_ + static_cast<int64_t>(vector_idx * vector::DEFAULT_VECTOR_CAPACITY));
            new_info->insert_id = constant.insert_id;
            for (uint64_t i = 0; i < vector::DEFAULT_VECTOR_CAPACITY; i++) {
                new_info->inserted[i] = constant.insert_id;
            }
            if (constant.insert_command_id != 0) {
                new_info->inserted_command_ids = std::make_unique<uint64_t[]>(vector::DEFAULT_VECTOR_CAPACITY);
                std::fill_n(new_info->inserted_command_ids.get(),
                            vector::DEFAULT_VECTOR_CAPACITY,
                            constant.insert_command_id);
            }
            vector_info_[vector_idx] = std::move(new_info);
        }
        assert(vector_info_[vector_idx]->type == chunk_info_type::VECTOR_INFO);
        return vector_info_[vector_idx]->cast<chunk_vector_info>();
    }

    uint64_t row_version_manager_t::delete_rows(uint64_t vector_idx,
                                                uint64_t transaction_id,
                                                uint64_t sub_id,
                                                uint64_t command_id,
                                                int64_t rows[],
                                                uint64_t count) {
        OTB_ZONE_N("row_version_manager::delete_rows");
        has_changes_ = true;
        return vector_info(vector_idx).delete_rows(transaction_id, sub_id, command_id, rows, count);
    }

    void row_version_manager_t::commit_delete(uint64_t vector_idx, uint64_t commit_id, const delete_info& info) {
        has_changes_ = true;
        vector_info(vector_idx).commit_delete(commit_id, info);
    }

    void row_version_manager_t::commit_all_deletes(uint64_t txn_id, uint64_t commit_id) {
        OTB_ZONE_N("row_version_manager::commit_all_deletes");
        for (auto& info : vector_info_) {
            if (info && info->type == chunk_info_type::VECTOR_INFO) {
                info->cast<chunk_vector_info>().commit_all_deletes(txn_id, commit_id);
            }
        }
    }

    void row_version_manager_t::revert_all_deletes(uint64_t txn_id, revert_from_t from) {
        OTB_ZONE_N("row_version_manager::revert_all_deletes");
        for (auto& info : vector_info_) {
            if (info && info->type == chunk_info_type::VECTOR_INFO) {
                info->cast<chunk_vector_info>().revert_all_deletes(txn_id, from);
            }
        }
    }

} // namespace components::table
