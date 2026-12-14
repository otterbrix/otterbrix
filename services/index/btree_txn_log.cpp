#include "btree_txn_log.hpp"

#include <core/file/local_file_system.hpp>
#include <core/tracy/tracy.hpp>

#include "absl/crc/crc32c.h"

#include <cstring>
#include <string>
#include <system_error>
#include <vector>

namespace services::index {

    using core::error_code_t;
    using core::filesystem::file_flags;
    using core::filesystem::open_file;

    namespace {

        constexpr const char* log_file = "btree.txn.log";
        constexpr uint32_t frame_magic = 0x31585442; // BTX1

        struct frame_header_t {
            uint32_t magic;
            uint32_t crc;
            uint64_t txn_id;
            uint64_t commit_id;
            uint64_t payload_size;
        };

        uint32_t frame_crc(const frame_header_t& header, std::string_view payload) {
            constexpr size_t covered = sizeof(frame_header_t) - offsetof(frame_header_t, txn_id);
            absl::crc32c_t crc =
                absl::ComputeCrc32c(absl::string_view(reinterpret_cast<const char*>(&header.txn_id), covered));
            if (!payload.empty()) {
                crc = absl::ExtendCrc32c(crc, absl::string_view(payload.data(), payload.size()));
            }
            return static_cast<uint32_t>(crc);
        }

    } // namespace

    btree_txn_log_t::btree_txn_log_t(std::filesystem::path directory, std::pmr::memory_resource* resource)
        : directory_(std::move(directory))
        , file_(directory_ / log_file)
        , resource_(resource) {}

    std::pmr::string btree_txn_log_t::what_(std::string_view reason) const {
        std::pmr::string message{"btree index txn log ", resource_};
        message += file_.string();
        message += ": ";
        message += reason;
        return message;
    }

    core::error_t btree_txn_log_t::append(uint64_t txn_id, uint64_t commit_id, std::string_view payload) {
        OTB_ZONE_N("index::btree_txn_log::append");
        std::error_code ec;
        std::filesystem::create_directories(directory_, ec);
        if (ec) {
            return core::error_t{error_code_t::io_error, what_("its directory could not be created: " + ec.message())};
        }
        core::filesystem::local_file_system_t fs;
        auto file = open_file(fs, file_, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE);
        if (!file) {
            return core::error_t{error_code_t::io_error, what_("could not be opened for an append")};
        }
        const uint64_t frame_offset = file->file_size();
        if (!file->seek(frame_offset)) {
            return core::error_t{error_code_t::io_error, what_("could not be positioned for an append")};
        }
        frame_header_t header{frame_magic, 0, txn_id, commit_id, payload.size()};
        header.crc = frame_crc(header, payload);
        std::pmr::vector<char> frame(sizeof(header) + payload.size(), resource_);
        std::memcpy(frame.data(), &header, sizeof(header));
        if (!payload.empty()) {
            std::memcpy(frame.data() + sizeof(header), payload.data(), payload.size());
        }
        const auto written = file->write(frame.data(), frame.size());
        if (!written.complete) {
            // A torn frame would end every later replay
            if (written.partial() && (!file->truncate(static_cast<int64_t>(frame_offset)) || !file->sync())) {
                return core::error_t{error_code_t::io_error, what_("a partly written frame could not be removed")};
            }
            return core::error_t{error_code_t::io_error, what_("a frame could not be written")};
        }
        if (!file->sync()) {
            return core::error_t{error_code_t::io_error, what_("a frame could not be made durable")};
        }
        return file->close();
    }

    core::error_t btree_txn_log_t::truncate() {
        OTB_ZONE_N("index::btree_txn_log::truncate");
        std::error_code ec;
        const bool present = std::filesystem::exists(file_, ec);
        if (ec) {
            return core::error_t{error_code_t::io_error, what_("could not be examined: " + ec.message())};
        }
        if (!present) {
            return core::error_t::no_error();
        }
        core::filesystem::local_file_system_t fs;
        auto file = open_file(fs, file_, file_flags::READ | file_flags::WRITE);
        if (!file) {
            return core::error_t{error_code_t::io_error, what_("could not be opened to be emptied")};
        }
        if (file->file_size() != 0 && (!file->truncate(0) || !file->sync())) {
            return core::error_t{error_code_t::io_error, what_("could not be emptied")};
        }
        return file->close();
    }

    core::error_t btree_txn_log_t::replay(const frame_visitor_t& visit) {
        OTB_ZONE_N("index::btree_txn_log::replay");
        std::error_code ec;
        const bool present = std::filesystem::exists(file_, ec);
        if (ec) {
            return core::error_t{error_code_t::io_error, what_("could not be examined: " + ec.message())};
        }
        if (!present) {
            return core::error_t::no_error();
        }
        core::filesystem::local_file_system_t fs;
        auto file = open_file(fs, file_, file_flags::READ);
        if (!file) {
            return core::error_t{error_code_t::io_error, what_("could not be opened for recovery")};
        }
        const uint64_t size = file->file_size();
        uint64_t offset = 0;
        std::pmr::string payload(resource_);
        while (offset + sizeof(frame_header_t) <= size) {
            frame_header_t header{};
            if (!file->read(&header, sizeof(header), offset)) {
                return core::error_t{error_code_t::io_error, what_("refused a frame header during recovery")};
            }
            const uint64_t payload_offset = offset + sizeof(header);
            // Torn: never durable, so its commit was never acknowledged
            if (header.magic != frame_magic || header.payload_size > size - payload_offset) {
                break;
            }
            payload.resize(static_cast<size_t>(header.payload_size));
            if (header.payload_size != 0 && !file->read(payload.data(), header.payload_size, payload_offset)) {
                return core::error_t{error_code_t::io_error, what_("refused a frame payload during recovery")};
            }
            if (frame_crc(header, payload) != header.crc) {
                break;
            }
            RETURN_IF_ERROR(visit(header.txn_id, header.commit_id, payload));
            offset = payload_offset + header.payload_size;
        }
        return file->close();
    }

} // namespace services::index
