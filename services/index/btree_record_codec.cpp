#include "btree_record_codec.hpp"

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

} // namespace services::index
