#pragma once

#include <algorithm>
#include <cstddef>
#include <map>
#include <memory_resource>
#include <string>
#include <tuple>
#include <vector>

#include <components/catalog/catalog_oids.hpp>
#include <core/result_wrapper.hpp>
#include <services/wal/base.hpp>
#include <services/wal/record.hpp>

namespace components::vector {
    class data_chunk_t;
} // namespace components::vector

namespace services::wal {

    // -----------------------------------------------------------------------
    // Encode functions
    //
    // Each appends a complete binary WAL record to \p buffer and returns
    // the CRC32 of the freshly written record (which becomes the
    // "last_crc32" for the next record in the chain).
    //
    // Records carry table_oid (4 bytes) instead of (database, collection)
    // strings.
    // -----------------------------------------------------------------------

    // The shape every physical record must have: one attoid per column of every chunk. The reader refuses a
    // record that breaks it, so the writers refuse it first.
    bool attoids_match_chunks(const column_attoids_t& attoids,
                              const std::pmr::vector<components::vector::data_chunk_t>& chunks);

    // The whole chunk batch as ONE record (count-prefixed, each chunk length-prefixed); a batch one record
    // cannot hold is refused (the writers cut it into parts instead, below). A chunk the codec cannot carry
    // refuses the record (serialize_binary), and \p buffer is left as it was; likewise for encode_add_column
    // and encode_update.
    [[nodiscard]] core::result_wrapper_t<crc32_t>
    encode_insert(buffer_t& buffer,
                  std::pmr::memory_resource* resource,
                  crc32_t last_crc32,
                  id_t wal_id,
                  uint64_t txn_id,
                  uint64_t sub_id,
                  components::catalog::oid_t table_oid,
                  const column_attoids_t& attoids,
                  const std::pmr::vector<components::vector::data_chunk_t>& chunks,
                  uint64_t row_start,
                  uint64_t row_count);

    crc32_t encode_delete(buffer_t& buffer,
                          crc32_t last_crc32,
                          id_t wal_id,
                          uint64_t txn_id,
                          uint64_t sub_id,
                          components::catalog::oid_t table_oid,
                          const int64_t* row_ids,
                          uint64_t count);

    // Schema-growth record: payload is a data_chunk whose columns ARE the new columns (alias-tagged
    // types), with one row holding each column's default. Written BEFORE the dependent PHYSICAL_INSERT.
    [[nodiscard]] core::result_wrapper_t<crc32_t>
    encode_add_column(buffer_t& buffer,
                      crc32_t last_crc32,
                      id_t wal_id,
                      uint64_t txn_id,
                      uint64_t sub_id,
                      components::catalog::oid_t table_oid,
                      const column_attoids_t& attoids,
                      const components::vector::data_chunk_t& schema_chunk,
                      uint64_t first_position);

    [[nodiscard]] core::result_wrapper_t<crc32_t>
    encode_update(buffer_t& buffer,
                  std::pmr::memory_resource* resource,
                  crc32_t last_crc32,
                  id_t wal_id,
                  uint64_t txn_id,
                  uint64_t sub_id,
                  components::catalog::oid_t table_oid,
                  const int64_t* row_ids,
                  const column_attoids_t& attoids,
                  const std::pmr::vector<components::vector::data_chunk_t>& new_chunks,
                  uint64_t count);

    // -----------------------------------------------------------------------
    // Operations larger than one record
    //
    // An INSERT / UPDATE whose payload passes the part budget is written as a group of *_PART records
    // under its one wal id, each [part_index:4][part_count:4] + the whole type's payload for its chunks
    // (an UPDATE part carries those chunks' row ids). An operation that fits is one whole record, as before.
    // -----------------------------------------------------------------------

    // The payload one part carries at most; a chunk larger than that is a part of its own.
    inline constexpr std::size_t WAL_PART_PAYLOAD_BYTES = std::size_t{64} << 20;

    [[nodiscard]] std::size_t wal_part_payload_bytes() noexcept;
#ifdef DEV_MODE
    // Test seam: 0 restores WAL_PART_PAYLOAD_BYTES.
    void dev_set_wal_part_payload_bytes(std::size_t bytes) noexcept;
#endif

    struct wal_part_t {
        std::size_t first_chunk{0};
        std::size_t chunk_count{0};
        uint64_t first_row{0};
        uint64_t row_count{0};
    };

    // The operation's chunks, serialized once, and the parts they are cut into.
    struct wal_operation_t {
        std::pmr::vector<buffer_t> chunks;
        std::pmr::vector<wal_part_t> parts;
    };

    // Refuses a chunk the codec cannot carry (serialize_binary) and a chunk no record can hold.
    [[nodiscard]] core::result_wrapper_t<wal_operation_t>
    cut_into_parts(const std::pmr::vector<components::vector::data_chunk_t>& chunks,
                   std::size_t attoid_count,
                   bool carries_row_ids,
                   std::size_t part_bytes,
                   std::pmr::memory_resource* resource);

    // One part of \p operation; with a single part it is the whole record, carrying \p row_count.
    crc32_t encode_insert_part(buffer_t& buffer,
                               crc32_t last_crc32,
                               id_t wal_id,
                               uint64_t txn_id,
                               uint64_t sub_id,
                               components::catalog::oid_t table_oid,
                               const column_attoids_t& attoids,
                               const wal_operation_t& operation,
                               std::size_t part,
                               uint64_t row_start,
                               uint64_t row_count);

    // One part of \p operation; \p row_ids are the whole operation's, one per row of its chunks in order.
    crc32_t encode_update_part(buffer_t& buffer,
                               crc32_t last_crc32,
                               id_t wal_id,
                               uint64_t txn_id,
                               uint64_t sub_id,
                               components::catalog::oid_t table_oid,
                               const int64_t* row_ids,
                               const column_attoids_t& attoids,
                               const wal_operation_t& operation,
                               std::size_t part,
                               uint64_t count);

    template<typename record_type>
    struct combined_parts_t {
        std::vector<record_type> records;
        std::size_t dropped_groups{0};
    };

    using combined_records_t = combined_parts_t<record_t>;
    using combined_headers_t = combined_parts_t<record_header_t>;

    // The one place parts are joined, for records and headers alike: a whole group becomes one record of its whole
    // type, in place of its first part. A group missing a part, or whose parts disagree, is a write that did not
    // finish: it is dropped, as if never journaled, and counted. same_shape(first, part) is the type's own agreement
    // check; join(joined, part) moves the part's contents onto the joined record.
    template<typename record_type, typename same_shape_t, typename join_t>
    [[nodiscard]] combined_parts_t<record_type>
    combine_parts(std::vector<record_type>&& records, same_shape_t same_shape, join_t join) {
        using group_key_t = std::tuple<id_t, uint64_t, uint32_t, uint8_t>;
        const auto key_of = [](const record_type& record) {
            return group_key_t{record.id,
                               record.transaction_id,
                               static_cast<uint32_t>(record.table_oid),
                               static_cast<uint8_t>(record.record_type)};
        };
        std::map<group_key_t, std::vector<std::size_t>> groups;
        for (std::size_t index = 0; index < records.size(); ++index) {
            if (records[index].is_part()) {
                groups[key_of(records[index])].push_back(index);
            }
        }

        // Whole: as many parts as each names, every index once, all valid and of one shape.
        const auto whole = [&records, &same_shape](std::vector<std::size_t>& members) {
            const auto& first = records[members.front()];
            if (members.size() != first.part_count) {
                return false;
            }
            std::sort(members.begin(), members.end(), [&records](std::size_t left, std::size_t right) {
                return records[left].part_index < records[right].part_index;
            });
            for (std::size_t position = 0; position < members.size(); ++position) {
                const auto& part = records[members[position]];
                if (!part.is_valid() || part.part_index != position || part.part_count != first.part_count ||
                    part.sub_id != first.sub_id || !same_shape(first, part)) {
                    return false;
                }
            }
            return true;
        };

        combined_parts_t<record_type> combined;
        combined.records.reserve(records.size());
        for (std::size_t index = 0; index < records.size(); ++index) {
            if (!records[index].is_part()) {
                combined.records.push_back(std::move(records[index]));
                continue;
            }
            auto group = groups.find(key_of(records[index]));
            if (group == groups.end()) {
                continue; // already joined, or dropped, at its first part
            }
            auto members = std::move(group->second);
            groups.erase(group);
            if (!whole(members)) {
                ++combined.dropped_groups;
                continue;
            }
            record_type joined = std::move(records[members.front()]);
            for (std::size_t position = 1; position < members.size(); ++position) {
                auto& part = records[members[position]];
                join(joined, part);
                joined.physical_row_count += part.physical_row_count;
            }
            joined.record_type = whole_record_type(joined.record_type);
            joined.part_index = 0;
            joined.part_count = 1;
            combined.records.push_back(std::move(joined));
        }
        return combined;
    }

    [[nodiscard]] combined_records_t combine_record_parts(std::vector<record_t>&& records);

    // A header group's locations, in part order, are where load reads its parts back from.
    [[nodiscard]] combined_headers_t combine_header_parts(std::vector<record_header_t>&& headers);

    // commit_id (from transaction_manager_t::commit()) is appended to COMMIT
    // records so replay can rebuild published_horizon_.
    crc32_t encode_commit(buffer_t& buffer, crc32_t last_crc32, id_t wal_id, uint64_t txn_id, uint64_t commit_id);

    crc32_t
    encode_rollback_to(buffer_t& buffer, crc32_t last_crc32, id_t wal_id, uint64_t txn_id, uint64_t from_sub_id);

    // -----------------------------------------------------------------------
    // Decode
    // -----------------------------------------------------------------------

    /// Parse a single WAL record from a buffer.
    record_t decode_record(const buffer_t& buffer, std::pmr::memory_resource* resource);

    /// Parse a single WAL record from raw memory.
    record_t decode_record(const char* data, size_t len, std::pmr::memory_resource* resource);

    /// Parse a record's header only: no payload is deserialized, and only a COMMIT or ROLLBACK_TO marker has its CRC
    /// checked. A record whose header fields do not fit its framing is corrupt; locations are left to the caller.
    record_header_t decode_record_header(const char* data, size_t len, std::pmr::memory_resource* resource);

    // -----------------------------------------------------------------------
    // CRC helpers
    // -----------------------------------------------------------------------

    /// Extract the CRC that is stored in the last 4 bytes of an encoded record.
    crc32_t extract_crc(const buffer_t& buffer);
    crc32_t extract_crc(const char* data, size_t len);

} // namespace services::wal
