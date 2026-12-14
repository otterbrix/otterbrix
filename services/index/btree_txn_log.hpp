#pragma once

#include <core/result_wrapper.hpp>

#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory_resource>
#include <string_view>

namespace services::index {

    // One durable frame per committing transaction, written before the WAL commit marker.
    // Opened per call: clear() removes its directory.
    class btree_txn_log_t {
    public:
        using frame_visitor_t = std::function<core::error_t(uint64_t txn_id, uint64_t commit_id, std::string_view)>;

        btree_txn_log_t(std::filesystem::path directory, std::pmr::memory_resource* resource);

        [[nodiscard]] core::error_t append(uint64_t txn_id, uint64_t commit_id, std::string_view payload);
        [[nodiscard]] core::error_t truncate();
        // In write order; a torn tail ends the walk
        [[nodiscard]] core::error_t replay(const frame_visitor_t& visit);

    private:
        [[nodiscard]] std::pmr::string what_(std::string_view reason) const;

        std::filesystem::path directory_;
        std::filesystem::path file_;
        std::pmr::memory_resource* resource_;
    };

} // namespace services::index
