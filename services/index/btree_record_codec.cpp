#include "btree_record_codec.hpp"

#include <cassert>

namespace services::index {

    namespace codec = components::index::codec;

    void append_record_tail(std::pmr::string* record, int64_t row_id, const record_stamps_t& stamps) {
        codec::append_le<int64_t>(*record, row_id);
        codec::append_le<uint64_t>(*record, stamps.insert_id);
        codec::append_le<uint64_t>(*record, stamps.delete_id);
        codec::append_le<uint64_t>(*record, stamps.insert_command);
        codec::append_le<uint64_t>(*record, stamps.delete_command);
    }

    record_tail_t read_record_tail(const core::b_plus_tree::btree_t::item_data& item, bool* ok) {
        size_t pos = 0;
        bool key_ok = true;
        codec::skip_tagged_value(item.data, item.size, pos, &key_ok);
        if (!key_ok || item.size - pos != record_tail_size) {
            *ok = false;
            return record_tail_t{};
        }
        record_tail_t tail{};
        tail.row_id = codec::read_le_raw<int64_t>(item.data, item.size, pos);
        tail.stamps.insert_id = codec::read_le_raw<uint64_t>(item.data, item.size, pos);
        tail.stamps.delete_id = codec::read_le_raw<uint64_t>(item.data, item.size, pos);
        tail.stamps.insert_command = codec::read_le_raw<uint64_t>(item.data, item.size, pos);
        tail.stamps.delete_command = codec::read_le_raw<uint64_t>(item.data, item.size, pos);
        return tail;
    }

    void write_record_stamps(char* record, size_t size, const record_stamps_t& stamps) {
        assert(size >= record_tail_size && "write_record_stamps: not a whole record");
        auto* out = reinterpret_cast<uint8_t*>(record + size - 4 * sizeof(uint64_t));
        codec::write_le_ptr<uint64_t>(out, stamps.insert_id);
        codec::write_le_ptr<uint64_t>(out + sizeof(uint64_t), stamps.delete_id);
        codec::write_le_ptr<uint64_t>(out + 2 * sizeof(uint64_t), stamps.insert_command);
        codec::write_le_ptr<uint64_t>(out + 3 * sizeof(uint64_t), stamps.delete_command);
    }

    bool record_visible(const components::table::transaction_data& txn, const record_stamps_t& stamps) noexcept {
        return components::table::version_visible(txn, stamps.insert_id, stamps.insert_command) &&
               !components::table::version_visible(txn, stamps.delete_id, stamps.delete_command);
    }

} // namespace services::index
