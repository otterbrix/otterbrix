#include "wal_reader.hpp"

#include <algorithm>
#include <set>
#include <system_error>

#include <core/file/list_dir.hpp>
#include <core/tracy/tracy.hpp>
#include <services/wal/wal.hpp>
#include <services/wal/wal_page_reader.hpp>

namespace services::wal {

    core::result_wrapper_t<std::pmr::vector<std::filesystem::path>>
    find_wal_segments(std::pmr::memory_resource* resource,
                      const std::filesystem::path& database_dir,
                      std::string_view prefix) {
        OTB_ZONE_N("wal::find_wal_segments");
        std::pmr::vector<std::filesystem::path> segments(resource);
        const auto refused = [&](const std::string& why) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"wal: the journal segments of " + database_dir.string() +
                                                      " could not be listed: " + why,
                                                  resource});
        };
        std::error_code ec;
        const bool present = std::filesystem::exists(database_dir, ec);
        if (ec) {
            return refused(ec.message());
        }
        if (!present) {
            return segments;
        }
        auto listed = core::filesystem::list_dir(resource, database_dir);
        if (listed.has_error()) {
            return refused(listed.error().what.c_str());
        }
        for (auto& entry : listed.value()) {
            const auto name = entry.path.filename().string();
            if (entry.kind == std::filesystem::file_type::regular && name.size() >= prefix.size() &&
                name.compare(0, prefix.size(), prefix) == 0) {
                segments.push_back(std::move(entry.path));
            }
        }
        std::sort(segments.begin(), segments.end());
        return segments;
    }

    wal_reader_t::wal_reader_t(std::pmr::memory_resource* resource, const configuration::config_wal& config, log_t& log)
        : resource_(resource)
        , config_(config)
        , log_(log.clone()) {
        trace(log_, "wal_reader::create , path : {}", config_.path.string());
    }

    core::error_t wal_reader_t::listing_refused(const std::filesystem::path& dir, const std::error_code& ec) {
        core::error_t refusal(core::error_code_t::io_error,
                              std::pmr::string{"wal_reader: the directory " + dir.string() +
                                                   " could not be listed, replay refuses rather than coming up "
                                                   "without what it holds: " +
                                                   ec.message(),
                                               resource_});
        error(log_, "{}", refusal.what);
        return refusal;
    }

    wal_record_loader_t::wal_record_loader_t(std::pmr::memory_resource* resource,
                                             std::shared_ptr<const segment_paths_t> segments)
        : resource_(resource)
        , segments_(std::move(segments))
        , bytes_(resource) {}

    wal_record_loader_t::wal_record_loader_t(wal_record_loader_t&&) noexcept = default;
    wal_record_loader_t& wal_record_loader_t::operator=(wal_record_loader_t&&) noexcept = default;
    wal_record_loader_t::~wal_record_loader_t() = default;

    core::error_t wal_record_loader_t::open_segment(uint32_t segment) {
        if (reader_ != nullptr && open_segment_ == segment) {
            return core::error_t::no_error();
        }
        reader_ = std::make_unique<wal_page_reader_t>(resource_, segments_->at(segment));
        open_segment_ = segment;
        if (!reader_->is_open()) {
            auto refusal = reader_->open_error();
            reader_.reset();
            return refusal;
        }
        return core::error_t::no_error();
    }

    core::result_wrapper_t<record_t> wal_record_loader_t::load(const record_header_t& header) {
        return load(header, resource_);
    }

    core::result_wrapper_t<record_t> wal_record_loader_t::load(const record_header_t& header,
                                                               std::pmr::memory_resource* record_resource) {
        OTB_ZONE_N("wal::journal::load");
        std::vector<record_t> parts;
        parts.reserve(header.locations.size());
        for (const auto& location : header.locations) {
            RETURN_IF_ERROR(open_segment(location.segment));
            RETURN_IF_ERROR(reader_->read_record_bytes(location, bytes_));
            auto part = decode_record(bytes_.data(), bytes_.size(), record_resource);
            if (!part.is_valid() || part.id != header.id || part.transaction_id != header.transaction_id) {
                return core::error_t(core::error_code_t::data_corruption,
                                     std::pmr::string{"wal: the record with id " + std::to_string(header.id) +
                                                          " in segment " + segments_->at(location.segment).string() +
                                                          " does not decode",
                                                      resource_});
            }
            parts.push_back(std::move(part));
        }
        if (parts.size() == 1) {
            parts.front().commit_id = header.commit_id;
            return std::move(parts.front());
        }
        auto combined = combine_record_parts(std::move(parts));
        if (combined.records.size() != 1) {
            record_t dropped{record_resource};
            dropped.is_corrupt = true;
            return dropped;
        }
        combined.records.front().commit_id = header.commit_id;
        return std::move(combined.records.front());
    }

    wal_journal_t::wal_journal_t(std::pmr::memory_resource* resource)
        : resource_(resource)
        , segments_(std::make_shared<segment_paths_t>())
        , ends_(resource) {}

    wal_journal_t::wal_journal_t(wal_journal_t&&) noexcept = default;
    wal_journal_t& wal_journal_t::operator=(wal_journal_t&&) noexcept = default;
    wal_journal_t::~wal_journal_t() = default;

    void wal_journal_t::clear() {
        records_.clear();
        records_.shrink_to_fit();
        segments_ = std::make_shared<segment_paths_t>();
        ends_.clear();
        loader_.reset();
    }

    core::result_wrapper_t<record_t> wal_journal_t::load(const record_header_t& header) {
        if (loader_ == nullptr) {
            loader_ = std::make_unique<wal_record_loader_t>(resource_, segments_);
        }
        return loader_->load(header);
    }

    core::result_wrapper_t<std::vector<record_t>>
    wal_reader_t::read_committed_records(std::set<std::uint64_t>* committed_out, std::uint64_t* txn_id_high_water_out) {
        OTB_ZONE_N("wal::reader::read_committed_records");
        VALUE_OR_RETURN(auto journal, scan_committed_records(committed_out, txn_id_high_water_out));
        std::vector<record_t> records;
        records.reserve(journal.records().size());
        for (const auto& header : journal.records()) {
            VALUE_OR_RETURN(auto record, journal.load(header));
            if (record.is_valid()) {
                records.push_back(std::move(record));
            }
        }
        return records;
    }

    core::result_wrapper_t<wal_journal_t> wal_reader_t::scan_committed_records(std::set<std::uint64_t>* committed_out,
                                                                               std::uint64_t* txn_id_high_water_out) {
        OTB_ZONE_N("wal::reader::scan_committed_records");
        wal_journal_t journal(resource_);

        std::error_code ec;
        if (!std::filesystem::exists(config_.path, ec)) {
            if (ec) {
                return listing_refused(config_.path, ec);
            }
            trace(log_, "wal_reader::scan_committed_records , WAL path does not exist : {}", config_.path.string());
            return journal;
        }

        auto listed = core::filesystem::list_dir(resource_, config_.path);
        if (listed.has_error()) {
            error(log_,
                  "wal_reader: replay refuses rather than coming up without what it cannot see: {}",
                  listed.error().what);
            return listed.error();
        }
        for (const auto& entry : listed.value()) {
            if (entry.kind != std::filesystem::file_type::directory) {
                continue;
            }

            auto db_name = entry.path.filename().string();
            // Must classify like the manager's startup scan (parse_database_dir_name, base.hpp).
            components::catalog::oid_t db_oid;
            if (!parse_database_dir_name(db_name, db_oid)) {
                warn(log_,
                     "wal_reader::scan_committed_records , '{}' under the WAL root is not a database oid "
                     "directory , skipping it (the engine never writes this name)",
                     db_name);
                continue;
            }
            trace(log_, "wal_reader::scan_committed_records , scanning database '{}'", db_name);

            RETURN_IF_ERROR(scan_database_segments(entry.path, db_oid, journal, committed_out, txn_id_high_water_out));
        }

        std::sort(journal.records_.begin(),
                  journal.records_.end(),
                  [](const record_header_t& a, const record_header_t& b) { return a.id < b.id; });

        trace(log_, "wal_reader::scan_committed_records , total committed records : {}", journal.records_.size());
        return journal;
    }

    core::error_t wal_reader_t::scan_database_segments(const std::filesystem::path& db_dir,
                                                       components::catalog::oid_t db_oid,
                                                       wal_journal_t& journal,
                                                       std::set<std::uint64_t>* committed_out,
                                                       std::uint64_t* txn_id_high_water_out) {
        OTB_ZONE_N("wal::reader::scan_database_segments");
        auto found = find_wal_segments(resource_, db_dir, "wal_");
        if (found.has_error()) {
            error(log_, "wal_reader: {}", found.error().what);
            return found.error();
        }
        const auto& segments = found.value();
        if (segments.empty()) {
            return core::error_t::no_error();
        }

        const auto db_dir_name = db_dir.filename().string();
        journal_end_t end;
        end.database_oid = db_oid;
        for (const auto& seg_path : segments) {
            const uint32_t index = wal_worker_t::parse_segment_index(seg_path, db_dir_name);
            if (index != static_cast<uint32_t>(-1) && index > end.max_segment_index) {
                end.max_segment_index = index;
            }
        }

        // Replay stops at the first break (STOP-A); the walk goes on to find where the journal ends, and a segment
        // behind the break that cannot be read latches the worker instead of refusing the open.
        bool replaying = true;
        record_location_t last_location{};
        bool has_last = false;
        std::vector<record_header_t> all_headers;
        for (const auto& seg_path : segments) {
            OTB_ZONE_N("wal::reader::segment");
            wal_page_reader_t reader(resource_, seg_path);
            OTB_ZONE_VALUE(reader.page_count());

            // Unlike a CRC break (yields every record before it), an unopened segment yields NOTHING
            // while later ones open fine, opening a HOLE if replay continued; refuse instead.
            if (!reader.is_open()) {
                error(log_,
                      "wal_reader , segment '{}' could not be opened , {}: {}",
                      seg_path.filename().string(),
                      replaying ? "replay refuses rather than coming up without the transactions it holds"
                                : "the journal REFUSES every write until it can be read",
                      reader.open_error().what);
                if (replaying) {
                    return reader.open_error();
                }
                end.recovery_error = reader.open_error();
                break;
            }

            // One read of the segment: the headers up to the break, and the scan of every page; if pages verify past
            // the break, committed transactions sit beyond replay's reach — logged at error, not warn.
            const auto segment = static_cast<uint32_t>(journal.segments_->size());
            journal.segments_->push_back(seg_path);
            wal_page_reader_t::segment_scan_t scan;
            auto seg_headers = reader.read_all_headers(segment, &scan);
            if (seg_headers.has_error()) {
                if (replaying) {
                    return seg_headers.error();
                }
                error(log_,
                      "wal_reader , segment '{}' behind a replay break does not read , the journal REFUSES every "
                      "write until it can be: {}",
                      seg_path.filename().string(),
                      seg_headers.error().what);
                end.recovery_error = seg_headers.error();
                break;
            }
            if (scan.highest_page_end_lsn > end.max_wal_id) {
                end.max_wal_id = scan.highest_page_end_lsn;
            }
            const bool chain_ok = scan.chain_intact;
            if (!chain_ok && wal_worker_t::parse_segment_index(seg_path, db_dir_name) == end.max_segment_index) {
                end.resume_segment_broken = true;
            }
            if (!chain_ok && scan.verified_pages_after_break > 0) {
                error(log_,
                      "wal_reader , CRC chain broken in segment '{}' at data page {} , {} later page(s) still "
                      "verify , REPLAY STOPS HERE and the committed transactions after the break (ids up to {}) "
                      "are NOT re-applied , their ids stay reserved , restore or repair the segment to replay them",
                      seg_path.filename().string(),
                      scan.first_broken_page,
                      scan.verified_pages_after_break,
                      scan.highest_page_end_lsn);
            } else if (!chain_ok) {
                warn(log_,
                     "wal_reader , CRC chain broken in segment '{}' at data page {} , nothing verifies after it , "
                     "replay stops there and loses no whole page",
                     seg_path.filename().string(),
                     scan.first_broken_page);
            }

            for (auto& header : seg_headers.value()) {
                if (txn_id_high_water_out != nullptr && header.is_valid() &&
                    header.transaction_id > *txn_id_high_water_out) {
                    *txn_id_high_water_out = header.transaction_id;
                }
                // >=: the parts of one operation share its id, and the chain ends at the last of them.
                if (header.is_valid() && header.id >= end.last_readable_id) {
                    end.last_readable_id = header.id;
                    end.last_crc = header.crc32;
                    last_location = header.locations.front();
                    has_last = true;
                }
                if (replaying) {
                    all_headers.push_back(std::move(header));
                }
            }

            if (!chain_ok) {
                replaying = false;
            }
        }

        // The walk checks only markers' CRCs; the record the chain continues from is decoded, so its CRC is checked.
        if (has_last && !end.recovery_error.contains_error()) {
            wal_page_reader_t reader(resource_, journal.segments_->at(last_location.segment));
            std::pmr::vector<char> bytes(resource_);
            auto read = reader.read_record_bytes(last_location, bytes);
            if (read.contains_error()) {
                end.recovery_error = read;
            } else if (auto last = decode_record(bytes.data(), bytes.size(), resource_);
                       !last.is_valid() || last.crc32 != end.last_crc) {
                end.recovery_error =
                    core::error_t(core::error_code_t::data_corruption,
                                  std::pmr::string{"wal_reader: the last record of " + db_dir.string() + " (id " +
                                                       std::to_string(end.last_readable_id) +
                                                       ") does not decode, so the journal cannot continue from it",
                                                   resource_});
            }
            if (end.recovery_error.contains_error()) {
                error(log_, "wal_reader , {} , the journal REFUSES every write", end.recovery_error.what);
            }
        }
        journal.ends_.push_back(std::move(end));

        auto combined = combine_header_parts(std::move(all_headers));
        if (combined.dropped_groups > 0) {
            error(log_,
                  "wal_reader , database '{}' holds {} operation(s) whose parts did not all reach the journal , "
                  "they are not replayed: a write that did not finish journals nothing",
                  db_dir.filename().string(),
                  combined.dropped_groups);
        }

        // Shares wal_worker_t::load's filter: an independent copy would test membership by
        // (recycled) txn id and could promote uncommitted records under a stale marker.
        auto committed = filter_committed_records(std::move(combined.records));

        // COMMIT IDS, issued once and never 0.
        if (committed_out != nullptr) {
            for (const auto& header : committed) {
                if (header.is_commit_marker() && header.commit_id != 0) {
                    committed_out->insert(header.commit_id);
                }
            }
        }
        for (auto& header : committed) {
            journal.records_.push_back(std::move(header));
        }
        return core::error_t::no_error();
    }

} // namespace services::wal
