#pragma once

#include <catch2/catch_test_macros.hpp>
#include <components/configuration/configuration.hpp>
#include <components/log/log.hpp>
#include <services/wal/wal_reader.hpp>

namespace wal_test {

    // Where each database's journal on disk ends, from the startup scan the engine hands to the WAL manager.
    inline services::wal::journal_ends_t
    journal_ends_on_disk(std::pmr::memory_resource* resource, const configuration::config_wal& config, log_t& log) {
        services::wal::wal_reader_t reader(resource, config, log);
        auto scanned = reader.scan_committed_records();
        REQUIRE_FALSE(scanned.has_error());
        return services::wal::journal_ends_t(scanned.value().ends(), resource);
    }

} // namespace wal_test
