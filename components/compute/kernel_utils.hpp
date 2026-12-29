#pragma once

#include <components/execution_context/graph_execution_context.hpp>
#include <components/types/types.hpp>
#include <components/vector/data_chunk.hpp>
#include <core/date/date_types.hpp>
#include <core/date/time_zone.hpp>
#include <core/result_wrapper.hpp>
#include <memory_resource>
#include <random>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

namespace components::compute {
    class compute_kernel;
    class function_registry_t;
    class function_options;

    // True when no row of a kernel's (flattened) input column is null. An NA column is null in every
    // row by its type and keeps no validity mask, so the mask alone would call it all valid.
    bool column_all_valid(const vector::vector_t& column);
    bool all_inputs_valid(const vector::data_chunk_t& inputs);
    bool row_contains_null(const vector::data_chunk_t& inputs, uint64_t row);

    // PostgreSQL's quote_identifier: lower-case letters, digits and underscores need no quotes, unless they spell a
    // keyword that is reserved to some extent.
    void append_identifier(std::string_view name, std::pmr::string* text);

    // PostgreSQL's SplitIdentifierString on '.': an unquoted part is trimmed and folded to lower case, a quoted one
    // keeps its case, "" standing for a quote. False on a malformed name.
    [[nodiscard]] bool split_qualified_name(std::string_view text, std::pmr::vector<std::pmr::string>* parts);

    // The engine of the volatile functions that draw at random, one per thread.
    std::mt19937_64& random_engine();

    // timestamptz + interval: the months and days move the wall time of `zone`, the time the instant. False when the
    // sum is out of range.
    [[nodiscard]] bool shift_instant(core::date::timestamptz_t instant,
                                     const core::date::interval_t& interval,
                                     const core::date::time_zone_t& zone,
                                     core::date::timestamptz_t* shifted);

    // Calls `apply` for every row of no NULL argument; the other rows answer NULL.
    template<typename Apply>
    core::error_t for_each_strict(const vector::data_chunk_t& inputs, vector::vector_t& output, Apply&& apply) {
        const bool all_valid = all_inputs_valid(inputs);
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && row_contains_null(inputs, row)) {
                output.set_null(row, true);
                continue;
            }
            if constexpr (std::is_same_v<std::invoke_result_t<Apply&, uint64_t>, core::error_t>) {
                RETURN_IF_ERROR(apply(row));
            } else {
                apply(row);
            }
        }
        return core::error_t::no_error();
    }

    class exec_context_t {
    public:
        explicit exec_context_t(std::pmr::memory_resource* resource);

        exec_context_t(const exec_context_t&) = default;
        exec_context_t(exec_context_t&& other) = default;
        exec_context_t& operator=(const exec_context_t&) = default;
        exec_context_t& operator=(exec_context_t&& other) = default;

        std::pmr::memory_resource* resource() const;

        // The statement's settings (its time zone) the chunk runs under, which the caller sets before it executes;
        // null until then.
        const graph_execution_context* settings() const noexcept { return settings_; }
        void set_settings(const graph_execution_context* settings) noexcept { settings_ = settings; }

    private:
        std::pmr::memory_resource* resource_;
        const graph_execution_context* settings_{nullptr};
    };

    // No default_exec_context(): a defaulted `ctx` backed by get_default_resource() (banned)
    // made every unnamed-context caller share one process-wide arena -- measured at
    // 134 allocations / 29 860 bytes for a single one-row execute(). Every caller names its
    // resource explicitly instead.

    struct kernel_init_args {
        const compute_kernel& kernel;
        const std::pmr::vector<types::complex_logical_type>& inputs;
        const function_options* options;
    };
} // namespace components::compute
