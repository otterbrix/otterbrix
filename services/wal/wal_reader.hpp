#pragma once

#include <cstdint>
#include <filesystem>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include <components/configuration/configuration.hpp>
#include <components/log/log.hpp>
#include <core/result_wrapper.hpp>
#include <memory_resource>
#include <services/wal/base.hpp>
#include <services/wal/record.hpp>

namespace services::wal {

    class wal_page_reader_t;

    using segment_paths_t = std::vector<std::filesystem::path>;

    /// Reads back and decodes the records the scan found, over the segments it found them in. One reader per thread:
    /// it keeps the segment it read last open.
    class wal_record_loader_t {
    public:
        wal_record_loader_t(std::pmr::memory_resource* resource, std::shared_ptr<const segment_paths_t> segments);
        wal_record_loader_t(wal_record_loader_t&&) noexcept;
        wal_record_loader_t& operator=(wal_record_loader_t&&) noexcept;
        ~wal_record_loader_t();

        /// The record \p header names, decoded, its parts joined and its commit id filled in. Refuses when it cannot
        /// be read or does not decode (its CRC included). A part group whose decoded parts disagree is answered as an
        /// invalid record, which is not replayed: the same group the readers drop.
        core::result_wrapper_t<record_t> load(const record_header_t& header);
        /// The same, decoded on \p record_resource.
        core::result_wrapper_t<record_t> load(const record_header_t& header,
                                              std::pmr::memory_resource* record_resource);

    private:
        core::error_t open_segment(uint32_t segment);

        std::pmr::memory_resource* resource_;
        std::shared_ptr<const segment_paths_t> segments_;
        std::unique_ptr<wal_page_reader_t> reader_;
        uint32_t open_segment_{0};
        std::pmr::vector<char> bytes_;
    };

    /// The committed records of the journal as headers, sorted by wal_id ascending, and the segments they lie in.
    /// A record's payload is read back and decoded only by load.
    class wal_journal_t {
    public:
        explicit wal_journal_t(std::pmr::memory_resource* resource);
        wal_journal_t(wal_journal_t&&) noexcept;
        wal_journal_t& operator=(wal_journal_t&&) noexcept;
        ~wal_journal_t();

        [[nodiscard]] std::vector<record_header_t>& records() noexcept { return records_; }
        [[nodiscard]] const std::vector<record_header_t>& records() const noexcept { return records_; }

        /// Where each database's journal ends, one entry per database holding a segment: what its WAL worker
        /// continues from.
        [[nodiscard]] const journal_ends_t& ends() const noexcept { return ends_; }

        /// The segments the records lie in, shared with every wal_record_loader_t that reads them back.
        [[nodiscard]] const std::shared_ptr<segment_paths_t>& segments() const noexcept { return segments_; }

        /// wal_record_loader_t::load over this journal's segments.
        core::result_wrapper_t<record_t> load(const record_header_t& header);

        void clear();

    private:
        friend class wal_reader_t;

        std::pmr::memory_resource* resource_;
        std::vector<record_header_t> records_;
        std::shared_ptr<segment_paths_t> segments_;
        journal_ends_t ends_;
        std::unique_ptr<wal_record_loader_t> loader_;
    };

    /// Standalone, non-actor WAL reader: used by base_spaces.cpp during startup recovery, before
    /// the actor system is running.
    class wal_reader_t {
    public:
        /// resource backs the decoded records and every diagnostic below.
        wal_reader_t(std::pmr::memory_resource* resource, const configuration::config_wal& config, log_t& log);

        /// Returns records from every database under config_.path, sorted by wal_id ascending. When
        /// committed_out is non-null, it receives the COMMIT IDS of every durable COMMIT marker
        /// scanned, for the bitcask index txn-log recover gate to discard frames whose WAL commit
        /// marker never landed (index frames are fsync'd durable before the WAL marker). Commit ids,
        /// not txn ids: txn ids recycle per-process (restart at TRANSACTION_ID_START), so an earlier
        /// incarnation's COMMIT marker could vouch for a later transaction reusing the same id.
        ///
        /// REFUSES when a segment cannot be opened — an empty list would be indistinguishable from
        /// "nothing to replay" (see base_spaces.cpp's caller for why that stops startup).
        ///
        /// When txn_id_high_water_out is non-null, it receives the highest transaction id of ANY record read,
        /// committed or not: an id the journal still holds must never be issued again, or that transaction's
        /// COMMIT marker would vouch for the uncommitted records filed under the same id.
        core::result_wrapper_t<std::vector<record_t>>
        read_committed_records(std::set<std::uint64_t>* committed_out = nullptr,
                               std::uint64_t* txn_id_high_water_out = nullptr);

        /// read_committed_records without decoding: the same records, same refusals and same out-parameters, as
        /// headers whose payloads wal_journal_t::load reads back, and where each database's journal ends.
        core::result_wrapper_t<wal_journal_t> scan_committed_records(std::set<std::uint64_t>* committed_out = nullptr,
                                                                     std::uint64_t* txn_id_high_water_out = nullptr);

    private:
        core::error_t listing_refused(const std::filesystem::path& dir, const std::error_code& ec);

        /// Appends this database's segments, committed headers and journal end to \p journal. committed_out, when
        /// non-null, receives this database's committed COMMIT IDS; txn_id_high_water_out, when non-null, is raised
        /// to the highest transaction id of any record read.
        core::error_t scan_database_segments(const std::filesystem::path& db_dir,
                                             components::catalog::oid_t db_oid,
                                             wal_journal_t& journal,
                                             std::set<std::uint64_t>* committed_out,
                                             std::uint64_t* txn_id_high_water_out);

        std::pmr::memory_resource* resource_;
        configuration::config_wal config_;
        log_t log_;
    };

} // namespace services::wal
