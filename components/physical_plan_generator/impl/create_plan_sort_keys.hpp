#pragma once

#include <components/expressions/forward.hpp>
#include <components/physical_plan/operators/sort/sort.hpp>

namespace services::planner::impl {

    // PostgreSQL's default when a query gives no NULLS placement: ASC -> last, DESC -> first.
    // Stated once so ORDER BY and a window's ORDER BY cannot drift apart.
    inline components::sort::null_order physical_null_order(components::expressions::sort_null_order requested,
                                                            components::sort::order order) noexcept {
        switch (requested) {
            case components::expressions::sort_null_order::nulls_first:
                return components::sort::null_order::first;
            case components::expressions::sort_null_order::nulls_last:
                return components::sort::null_order::last;
            default:
                return order == components::sort::order::ascending ? components::sort::null_order::last
                                                                   : components::sort::null_order::first;
        }
    }

    inline components::sort::order physical_order(components::expressions::sort_order order) noexcept {
        return order == components::expressions::sort_order::desc ? components::sort::order::descending
                                                                  : components::sort::order::ascending;
    }

} // namespace services::planner::impl
