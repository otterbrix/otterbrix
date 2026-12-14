#include "wal_page_reader.hpp"
#include "wal_binary.hpp"

#include <core/tracy/tracy.hpp>

#include <algorithm>
#include <cstring>

namespace services::wal {

    namespace {
        constexpr size_t READ_WINDOW_PAGES = 16;
    } // namespace

    wal_page_reader_t::wal_page_reader_t(std::pmr::memory_resource* resource, const std::filesystem::path& segment_path)
        : resource_(resource)
        , path_(segment_path)
        , open_error_(core::error_t::no_error())
        , window_(resource) {
        auto flags = core::filesystem::file_flags::READ;
        file_ = core::filesystem::open_file(fs_, path_, flags, core::filesystem::file_lock_type::NO_LOCK);
#ifdef DEV_MODE
        if (auto* interposer = dev_wal_file_interposer(); interposer != nullptr) {
            file_ = interposer->wrap(path_, std::move(file_));
        }
#endif
        if (file_) {
            file_size_ = file_->file_size();
            return;
        }
        // Keep the reason. Everything downstream reads zero pages from an unopened
        // segment, and without this the zero is read as "the segment is empty".
        open_error_ = core::error_t(
            core::error_code_t::io_error,
            std::pmr::string{"wal segment could not be opened for reading: " + path_.string(), resource_});
    }

    // A read that fails is narrowed to the page asked for: one bad page must not hide the readable pages around it.
    const char* wal_page_reader_t::page_bytes(size_t page_index) {
        if (page_index >= window_first_ && page_index < window_first_ + window_pages_) {
            return window_.data() + (page_index - window_first_) * PAGE_SIZE;
        }
        const size_t pages_in_file = file_size_ / PAGE_SIZE;
        if (page_index >= pages_in_file) {
            return nullptr;
        }
        const size_t pages = std::min(READ_WINDOW_PAGES, pages_in_file - page_index);
        window_.resize(READ_WINDOW_PAGES * PAGE_SIZE);
        window_pages_ = 0;
        const uint64_t offset = static_cast<uint64_t>(page_index) * PAGE_SIZE;
        if (file_->read(window_.data(), static_cast<uint64_t>(pages) * PAGE_SIZE, offset)) {
            window_pages_ = pages;
        } else if (pages > 1 && file_->read(window_.data(), static_cast<uint64_t>(PAGE_SIZE), offset)) {
            window_pages_ = 1;
        } else {
            return nullptr;
        }
        window_first_ = page_index;
        return window_.data();
    }

    // TEST-ONLY OBSERVER: answers a zeroed header for a page it cannot read, deliberately —
    // no production decision hangs off it any more. truncate_before, the one caller that
    // unlinked files from this answer, reads through read_verified_page_header below, which
    // CANNOT answer zeros. The read goes through page_bytes so a failed read yields the whole
    // zeroed header rather than a partially filled one.
    wal_page_header_t wal_page_reader_t::read_page_header(size_t page_index) {
        wal_page_header_t hdr;
        std::memset(&hdr, 0, sizeof(hdr));

        const char* page_buf = page_bytes(page_index);
        if (page_buf == nullptr) {
            return hdr;
        }
        std::memcpy(&hdr, page_buf, PAGE_HEADER_SIZE);
        return hdr;
    }

    // ONE PAGE, ONE READ. The header this answers comes from the SAME bytes the checksum
    // verified. Verifying the page with one read and re-reading the header with a second — the
    // shape its caller truncate_before would otherwise take — answers a ZEROED header when
    // that second read fails, and page_end_lsn == 0 is <= every checkpoint id: the segment
    // gets unlinked for a read failure. Returning false covers both "unreadable" and "does not
    // verify"; the caller cannot tell them apart and must not: both mean "this file's bound is
    // unknown, keep it".
    bool wal_page_reader_t::read_verified_page_header(size_t page_index, wal_page_header_t& out) {
        const char* page_buf = page_bytes(page_index);
        if (page_buf == nullptr) {
            return false;
        }
        wal_page_header_t hdr;
        std::memcpy(&hdr, page_buf, PAGE_HEADER_SIZE);
        if (!hdr.verify_checksum(page_buf)) {
            return false;
        }
        out = hdr;
        return true;
    }

    size_t wal_page_reader_t::page_count() const {
        if (file_size_ <= PAGE_SIZE) {
            return 0; // only file header or empty
        }
        return (file_size_ / PAGE_SIZE) - 1; // subtract file header page
    }

    bool wal_page_reader_t::verify_page_checksum(size_t page_index) {
        wal_page_header_t ignored;
        return read_verified_page_header(page_index, ignored);
    }

    // One data page's part in a segment scan, \p verified null for a page that failed its checksum or could not be
    // read. scan_pages and the record walk both record their pages here, so the two cannot disagree.
    void wal_page_reader_t::note_page(segment_scan_t& scan, size_t page, const wal_page_header_t* verified) {
        if (verified == nullptr) {
            scan.chain_intact = false;
            if (scan.first_broken_page == 0) {
                scan.first_broken_page = page;
            }
            return;
        }

        // The page vouches for its own header, so page_end_lsn is usable — and it is
        // usable whether or not an earlier page failed.
        if (scan.first_broken_page != 0) {
            ++scan.verified_pages_after_break;
            if (scan.first_verified_lsn_after_break == 0) {
                scan.first_verified_lsn_after_break = verified->page_lsn;
            }
        }
        if (scan.first_verified_page_lsn == 0) {
            scan.first_verified_page_lsn = verified->page_lsn;
        }
        if (verified->page_end_lsn > scan.highest_page_end_lsn) {
            scan.highest_page_end_lsn = verified->page_end_lsn;
        }
    }

    wal_page_reader_t::segment_scan_t wal_page_reader_t::scan_pages() {
        OTB_ZONE_N("wal::page_reader::scan_pages");
        segment_scan_t scan;
        if (!is_open()) {
            return scan;
        }

        const size_t count = page_count();
        for (size_t pi = 1; pi <= count; ++pi) { // data pages start at index 1
            wal_page_header_t hdr{};
            const char* page_buf = page_bytes(pi);
            const bool readable = page_buf != nullptr;
            if (readable) {
                std::memcpy(&hdr, page_buf, PAGE_HEADER_SIZE);
            }
            note_page(scan, pi, readable && hdr.verify_checksum(page_buf) ? &hdr : nullptr);
        }
        return scan;
    }

    // The chain answer is one field of the scan above; keeping a second loop here would be a
    // second place for the two to disagree.
    bool wal_page_reader_t::verify_chain() { return scan_pages().chain_intact; }

    core::error_t wal_page_reader_t::malformed(size_t page_index, const char* what) const {
        std::pmr::string message{resource_};
        message.append("wal segment ");
        message.append(path_.string());
        message.append(", data page ");
        message.append(std::to_string(page_index));
        message.append(" verifies its checksum but ");
        message.append(what);
        return core::error_t(core::error_code_t::data_corruption, std::move(message));
    }

    // The data areas of consecutive pages form one stream of [size:4][body][crc:4] records; a record that does not
    // fit spills into the next page. PARTIAL_CONT alone cannot say whether a page starts with a spill or ends with
    // one, so a page continues the previous one exactly when that page spills and this page's page_lsn names the
    // spilled record (ids are unique, and a page appended after a restart starts past every id already written).
    template<typename visit_t>
    core::error_t wal_page_reader_t::walk_records(visit_t&& visit, segment_scan_t* scan) {
        // AN UNREADABLE SEGMENT IS NOT AN EMPTY ONE. Returning {} here is what made every
        // committed transaction living in this segment disappear from startup replay in
        // silence; the caller now has to look at the refusal before it looks at the rows.
        if (!is_open()) {
            return open_error_;
        }

        const size_t count = page_count();
        size_t span_page = 0;
        uint32_t span_offset = 0;

        std::pmr::vector<char> span(resource_);
        bool prev_spills = false;
        id_t prev_end_lsn = 0;

        bool stopped = false;
        for (size_t pi = 1; pi <= count; ++pi) {
            // Past the break no record is read: the pages are only verified, for the scan.
            const char* page_buf = page_bytes(pi);
            if (stopped) {
                wal_page_header_t hdr{};
                const bool readable = page_buf != nullptr;
                if (readable) {
                    std::memcpy(&hdr, page_buf, PAGE_HEADER_SIZE);
                }
                note_page(*scan, pi, readable && hdr.verify_checksum(page_buf) ? &hdr : nullptr);
                continue;
            }
            // Every page below page_count() lies inside the file: a failed read is an I/O error, and the
            // records on and after this page are not a shorter journal.
            if (page_buf == nullptr) {
                std::pmr::string message{resource_};
                message.append("wal segment ");
                message.append(path_.string());
                message.append(", data page ");
                message.append(std::to_string(pi));
                message.append(" could not be read");
                return core::error_t(core::error_code_t::io_error, std::move(message));
            }
            wal_page_header_t hdr;
            std::memcpy(&hdr, page_buf, PAGE_HEADER_SIZE);
            if (!hdr.verify_checksum(page_buf)) {
                if (scan == nullptr) {
                    break; // STOP-A
                }
                note_page(*scan, pi, nullptr);
                stopped = true;
                continue;
            }
            if (scan != nullptr) {
                note_page(*scan, pi, &hdr);
            }
            if (hdr.data_size > PAGE_DATA_SIZE || (hdr.flags & ~(PAGE_PARTIAL_CONT | PAGE_PARTIAL_END)) != 0) {
                return malformed(pi, "its header is out of range");
            }

            const char* data = page_buf + PAGE_HEADER_SIZE;
            const size_t data_size = hdr.data_size;
            const bool spills = (hdr.flags & PAGE_PARTIAL_CONT) != 0;
            const bool ends_span = (hdr.flags & PAGE_PARTIAL_END) != 0;
            const bool continues = prev_spills && hdr.page_lsn == prev_end_lsn;

            auto take = [&](const char* rec, size_t size, size_t page, uint32_t at) -> core::error_t {
                if (!visit(rec, size, page, at)) {
                    return malformed(pi, "holds a record that does not decode");
                }
                return core::error_t::no_error();
            };

            size_t offset = 0;
            if (!continues) {
                if (ends_span) {
                    return malformed(pi, "ends a record no earlier page started");
                }
                // A crash cut the spilled record short and this page was appended after the restart.
                span.clear();
            } else {
                // A page filled exactly yet flagged as spilling: the next record starts here, through this path.
                if (span.empty()) {
                    span_page = pi;
                    span_offset = 0;
                }
                if (span.size() < sizeof(uint32_t)) {
                    offset = std::min(sizeof(uint32_t) - span.size(), data_size);
                    span.insert(span.end(), data, data + offset);
                }
                if (span.size() >= sizeof(uint32_t)) {
                    uint32_t body = 0;
                    std::memcpy(&body, span.data(), sizeof(uint32_t));
                    const size_t total = size_t{body} + 8;
                    const size_t n = std::min(total - span.size(), data_size - offset);
                    span.insert(span.end(), data + offset, data + offset + n);
                    offset += n;
                    if (span.size() == total) {
                        if (!ends_span) {
                            return malformed(pi, "completes a spilled record without PARTIAL_END");
                        }
                        if (auto err = take(span.data(), total, span_page, span_offset); err.contains_error()) {
                            return err;
                        }
                        span.clear();
                    }
                }
                if (!span.empty() || offset == 0) {
                    if (offset != PAGE_DATA_SIZE || data_size != PAGE_DATA_SIZE || ends_span || !spills ||
                        hdr.num_records != 0) {
                        return malformed(pi, "neither ends the spilled record nor is wholly its middle");
                    }
                    prev_spills = true;
                    prev_end_lsn = hdr.page_end_lsn;
                    continue;
                }
            }

            uint32_t whole = 0;
            while (data_size - offset >= sizeof(uint32_t)) {
                uint32_t body = 0;
                std::memcpy(&body, data + offset, sizeof(uint32_t));
                if (body == 0) {
                    return malformed(pi, "holds a zero-length record");
                }
                const size_t total = size_t{body} + 8;
                if (total > data_size - offset) {
                    break;
                }
                if (auto err = take(data + offset, total, pi, static_cast<uint32_t>(offset)); err.contains_error()) {
                    return err;
                }
                ++whole;
                offset += total;
            }
            if (whole != hdr.num_records) {
                return malformed(pi, "holds a different number of whole records than its header counts");
            }
            if (offset < data_size) {
                if (!spills) {
                    return malformed(pi, "has bytes after its last whole record and does not spill");
                }
                span.assign(data + offset, data + data_size);
                span_page = pi;
                span_offset = static_cast<uint32_t>(offset);
            }
            prev_spills = spills;
            prev_end_lsn = hdr.page_end_lsn;
        }

        return core::error_t::no_error();
    }

    core::result_wrapper_t<std::vector<record_t>> wal_page_reader_t::read_all_records(id_t after_id) {
        OTB_ZONE_N("wal::page_reader::read_all_records");
        std::vector<record_t> records;
        const auto decode = [&](const char* rec, size_t size, size_t, uint32_t) {
            auto record = decode_record(rec, size, resource_);
            if (!record.is_valid()) {
                return false;
            }
            if (record.id > after_id) {
                records.push_back(std::move(record));
            }
            return true;
        };
        auto walked = walk_records(decode, nullptr);
        if (walked.contains_error()) {
            return walked;
        }
        return records;
    }

    core::result_wrapper_t<std::vector<record_header_t>> wal_page_reader_t::read_all_headers(uint32_t segment,
                                                                                             segment_scan_t* scan_out) {
        OTB_ZONE_N("wal::page_reader::read_all_headers");
        std::vector<record_header_t> headers;
        const auto keep_header = [&](const char* rec, size_t size, size_t page, uint32_t at) {
            auto header = decode_record_header(rec, size, resource_);
            if (!header.is_valid()) {
                return false;
            }
            header.locations.push_back(record_location_t{segment, page, at, size});
            headers.push_back(std::move(header));
            return true;
        };
        auto walked = walk_records(keep_header, scan_out);
        if (walked.contains_error()) {
            return walked;
        }
        return headers;
    }

    core::error_t wal_page_reader_t::read_record_bytes(const record_location_t& location, std::pmr::vector<char>& out) {
        if (!is_open()) {
            return open_error_;
        }
        out.clear();
        out.reserve(location.size);
        size_t page = location.page;
        size_t offset = location.offset;
        while (out.size() < location.size) {
            const char* page_buf = page == 0 || page > page_count() ? nullptr : page_bytes(page);
            if (page_buf == nullptr) {
                std::pmr::string message{resource_};
                message.append("wal segment ");
                message.append(path_.string());
                message.append(", data page ");
                message.append(std::to_string(page));
                message.append(" could not be read back for a record the scan found on it");
                return core::error_t(core::error_code_t::io_error, std::move(message));
            }
            wal_page_header_t hdr;
            std::memcpy(&hdr, page_buf, PAGE_HEADER_SIZE);
            if (hdr.data_size > PAGE_DATA_SIZE || offset >= hdr.data_size) {
                return malformed(page, "no longer holds a record the scan found on it");
            }
            const size_t take = std::min<size_t>(location.size - out.size(), hdr.data_size - offset);
            const char* data = page_buf + PAGE_HEADER_SIZE + offset;
            out.insert(out.end(), data, data + take);
            ++page;
            offset = 0;
        }
        return core::error_t::no_error();
    }

} // namespace services::wal
