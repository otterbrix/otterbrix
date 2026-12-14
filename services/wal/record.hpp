#pragma once

#include "base.hpp"

#include <components/catalog/catalog_oids.hpp>
#include <components/vector/data_chunk.hpp>

namespace services::wal {

    using column_attoids_t = std::pmr::vector<components::catalog::oid_t>;

    enum class wal_record_type : uint8_t
    {
        COMMIT = 1,
        ROLLBACK_TO = 2,
        PHYSICAL_INSERT = 10,
        PHYSICAL_DELETE = 11,
        PHYSICAL_UPDATE = 12,
        PHYSICAL_ADD_COLUMN = 13,
        // INSERT / UPDATE too large for one record. All parts share the operation's wal id
        PHYSICAL_INSERT_PART = 14,
        PHYSICAL_UPDATE_PART = 15,
    };

    // The record type a part completes; any other type is its own.
    [[nodiscard]] constexpr wal_record_type whole_record_type(wal_record_type type) noexcept {
        switch (type) {
            case wal_record_type::PHYSICAL_INSERT_PART:
                return wal_record_type::PHYSICAL_INSERT;
            case wal_record_type::PHYSICAL_UPDATE_PART:
                return wal_record_type::PHYSICAL_UPDATE;
            default:
                return type;
        }
    }

    struct record_t final {
        // Resource must arrive at construction: pmr move-assignment doesn't adopt the source's
        // allocator, so assigning it after construction left decode_record allocating on the
        // process-global arena; last_crc32/id are likewise zeroed until the CRC check succeeds.
        explicit record_t(std::pmr::memory_resource* resource)
            : physical_data(resource)
            , physical_attoids(resource)
            , physical_row_ids(resource) {}

        size_tt size{0};
        crc32_t crc32{0};
        crc32_t last_crc32{0};
        id_t id{0};
        uint64_t transaction_id{0};
        // From txn_manager_->commit(); replay uses it to restore published_horizon_/in_flight; 0 on non-COMMIT records.
        uint64_t commit_id{0};
        // ROLLBACK_TO id, so we won't replay the rest
        uint64_t sub_id{0};
        wal_record_type record_type{wal_record_type::COMMIT};

        // physical_data batches the payload as ≤DEFAULT_VECTOR_CAPACITY chunks; empty for DELETE/no-payload records.
        components::catalog::oid_t table_oid{components::catalog::INVALID_OID};
        std::pmr::vector<components::vector::data_chunk_t> physical_data;
        // INSERT/UPDATE: replay places physical_data's columns by attoid
        column_attoids_t physical_attoids;
        std::pmr::vector<int64_t> physical_row_ids;
        uint64_t physical_row_start{0};
        uint64_t physical_row_count{0};
        // A *_PART record: its place in the operation's group (part_count >= 2). A whole record has 0 of 1.
        uint32_t part_index{0};
        uint32_t part_count{1};
        core::date::timezone_offset_t session_tz{};

        bool is_corrupt{false};

        bool is_valid() const { return size > 0 && !is_corrupt; }
        bool is_commit_marker() const { return record_type == wal_record_type::COMMIT; }
        bool is_rollback_to_marker() const { return record_type == wal_record_type::ROLLBACK_TO; }
        bool is_physical() const {
            return record_type == wal_record_type::PHYSICAL_INSERT || record_type == wal_record_type::PHYSICAL_DELETE ||
                   record_type == wal_record_type::PHYSICAL_UPDATE ||
                   record_type == wal_record_type::PHYSICAL_ADD_COLUMN || is_part();
        }
        bool is_part() const { return record_type != whole_record_type(record_type); }
    };

    // Where one encoded record lies: its first byte at `offset` into the data area of data page `page` of segment
    // `segment` (an index into the reader's segment list), `size` bytes in all, continuing across the data areas of
    // the pages after it.
    struct record_location_t {
        uint32_t segment{0};
        uint64_t page{0};
        uint32_t offset{0};
        uint64_t size{0};
    };

    // A record without its payload: what the commit filter, the part join and the checkpoint floors decide on.
    // Its payload is read back through `locations` (one per part, in part order) only when it is replayed. Only
    // COMMIT and ROLLBACK_TO markers have their record CRC checked here; a DML record's CRC is checked when it is
    // decoded.
    struct record_header_t final {
        explicit record_header_t(std::pmr::memory_resource* resource)
            : locations(resource) {}

        size_tt size{0};
        // As stored: verified for markers only.
        crc32_t crc32{0};
        id_t id{0};
        uint64_t transaction_id{0};
        uint64_t commit_id{0};
        uint64_t sub_id{0};
        wal_record_type record_type{wal_record_type::COMMIT};
        components::catalog::oid_t table_oid{components::catalog::INVALID_OID};
        uint64_t physical_row_start{0};
        uint64_t physical_row_count{0};
        uint32_t part_index{0};
        uint32_t part_count{1};
        std::pmr::vector<record_location_t> locations;

        bool is_corrupt{false};

        bool is_valid() const { return size > 0 && !is_corrupt; }
        bool is_commit_marker() const { return record_type == wal_record_type::COMMIT; }
        bool is_rollback_to_marker() const { return record_type == wal_record_type::ROLLBACK_TO; }
        bool is_physical() const {
            return record_type == wal_record_type::PHYSICAL_INSERT || record_type == wal_record_type::PHYSICAL_DELETE ||
                   record_type == wal_record_type::PHYSICAL_UPDATE ||
                   record_type == wal_record_type::PHYSICAL_ADD_COLUMN || is_part();
        }
        bool is_part() const { return record_type != whole_record_type(record_type); }
    };

} // namespace services::wal
