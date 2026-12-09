#pragma once
#include <atomic>
#include <charconv>
#include <cstdint>
#include <limits>
#include <memory_resource>
#include <string>
#include <string_view>

#include <components/catalog/catalog_oids.hpp>
#include <core/result_wrapper.hpp>

#include <filesystem>
#include <vector>

namespace services::wal {

    using id_t = std::uint64_t;
    using atomic_id_t = std::atomic<id_t>;
    using buffer_t = std::pmr::string;
    using size_tt = std::uint32_t;
    using crc32_t = std::uint32_t;

    // THE one classification of a directory name under the WAL root (a database directory
    // is named std::to_string(oid), nothing else). The manager's startup scan and
    // wal_reader_t's replay walk MUST agree on this — divergence once let a foreign-named
    // directory get replayed while nothing managed it, so its wal ids never bounded the
    // id allocator. Returns false when the name is foreign; on success writes the oid into out.
    inline bool parse_database_dir_name(const std::string& name, components::catalog::oid_t& out) {
        unsigned long parsed = 0;
        const char* first = name.data();
        const char* last = first + name.size();
        const auto [ptr, ec] = std::from_chars(first, last, parsed);
        if (ec != std::errc{} || ptr != last || std::to_string(parsed) != name ||
            parsed > std::numeric_limits<std::uint32_t>::max()) {
            return false;
        }
        out = components::catalog::oid_t{static_cast<std::uint32_t>(parsed)};
        return true;
    }

    // The journal segments of one database directory: regular files whose name starts with `prefix`, sorted by
    // name (the zero-padded suffix sorts numerically). A missing directory holds none; one that cannot be listed,
    // or an entry that cannot be examined, refuses.
    [[nodiscard]] core::result_wrapper_t<std::pmr::vector<std::filesystem::path>>
    find_wal_segments(std::pmr::memory_resource* resource,
                      const std::filesystem::path& database_dir,
                      std::string_view prefix);

    // Where one database's journal ends, found by the startup scan and handed to its WAL worker, which continues
    // the journal from here without reading it again.
    struct journal_end_t {
        components::catalog::oid_t database_oid{components::catalog::INVALID_OID};
        // Over every page whose checksum verifies, past a break too: an id the files still hold is never reissued.
        id_t max_wal_id{0};
        // The last record read and its CRC, which the chain continues from; a break hides what lies behind it.
        id_t last_readable_id{0};
        crc32_t last_crc{0};
        // From the file names, not the scan, which stops at a break.
        uint32_t max_segment_index{0};
        // The segment writing would resume in has a broken chain: writing continues in a new one.
        bool resume_segment_broken{false};
        // The journal past a replay break could not be read in full: the worker refuses every write.
        core::error_t recovery_error{core::error_t::no_error()};
    };

    using journal_ends_t = std::pmr::vector<journal_end_t>;

    inline void next_id(atomic_id_t& id, id_t stride = 1) { id += stride; }

    inline void next_id(id_t& id, id_t stride = 1) { id += stride; }

    inline id_t id_from_string(const std::string& value) {
        if (value.empty()) {
            return 0;
        }
        return std::strtoull(value.data(), nullptr, 10);
    }

} //namespace services::wal
