#pragma once

#include <components/index/binary_codec.hpp>
#include <components/table/row_version_manager.hpp>
#include <core/b_plus_tree/b_plus_tree.hpp>

#include <cstddef>
#include <cstdint>
#include <memory_resource>
#include <string>

namespace services::index {

    // A tree record: [tagged key][row id i64][insert id][delete id][insert command][delete command], every number
    // little-endian. The stamps mean what the table's mean (components/table/row_version_manager.hpp).

    // btree_t requires a raw function pointer here, so it can't report a decode failure: a
    // refused record sorts last instead of erroring. find()/scan_range() catch it afterwards
    // via read_record_tail() below, which does carry an error channel.
    inline auto item_key_getter =
        [](const core::b_plus_tree::btree_t::item_data& item) -> core::b_plus_tree::btree_t::index_t {
        size_t pos = 0;
        return components::index::codec::read_tagged_value(item.data, item.size, pos);
    };

    struct record_stamps_t {
        uint64_t insert_id;
        uint64_t delete_id;
        uint64_t insert_command;
        uint64_t delete_command;
    };

    struct record_tail_t {
        int64_t row_id;
        record_stamps_t stamps;
    };

    inline constexpr size_t record_tail_size = sizeof(int64_t) + 4 * sizeof(uint64_t);

    // Committed for every snapshot and written by no command: WAL replay, rebuilds.
    inline constexpr record_stamps_t direct_write_stamps{components::table::DIRECT_WRITE_TXN_ID,
                                                         components::table::NOT_DELETED_ID,
                                                         0,
                                                         0};

    // Appended after the key bytes.
    void append_record_tail(std::pmr::string* record, int64_t row_id, const record_stamps_t& stamps);

    // Sets *ok to false when the key will not decode or the tail is not exactly record_tail_size, so a damaged record
    // is never read as row 0.
    [[nodiscard]] record_tail_t read_record_tail(const core::b_plus_tree::btree_t::item_data& item, bool* ok);

    // Overwrites the stamps of a whole record in place; its size does not change.
    void write_record_stamps(char* record, size_t size, const record_stamps_t& stamps);

    // The entry `txn` reads: its insert visible and its delete not.
    [[nodiscard]] bool record_visible(const components::table::transaction_data& txn,
                                      const record_stamps_t& stamps) noexcept;

} // namespace services::index