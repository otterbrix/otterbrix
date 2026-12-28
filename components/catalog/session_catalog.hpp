#pragma once

#include <components/catalog/sql_mode.hpp>
#include <core/date/time_zone.hpp>

#include <cstdint>
#include <string>

namespace components::catalog {

    // The values of the settings; default-constructed, the built-in ones.
    struct session_catalog_t {
        std::string timezone_name{"UTC"};
        core::date::time_zone_t timezone_offset{};
        bool autocommit{true};
        // The current place as the session keeps it (see place.hpp): 'database.schema' or
        // 'connection.database.schema', or one part as ALTER SYSTEM SET wrote it, read against main.
        std::string search_path{"main.public"};
        // What a transaction starts as, and what the current one is
        bool default_transaction_read_only{false};
        bool transaction_read_only{false};
        sql_mode_t sql_mode{};
        // Seconds, for the host that holds the client's connection to read: the engine has no connection to time out.
        uint32_t wait_timeout{28800};
        uint32_t net_read_timeout{30};
        uint32_t net_write_timeout{60};
    };

} // namespace components::catalog
