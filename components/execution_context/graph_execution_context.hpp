#pragma once

#include <core/date/time_zone.hpp>

#include <cstdint>

namespace components {

    struct graph_execution_context {
        core::date::time_zone_t timezone_offset;
        // When the transaction and the statement began.
        core::date::timestamptz_t transaction_time{};
        core::date::timestamptz_t statement_time{};
    };

} // namespace components
