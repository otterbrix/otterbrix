#include "../function.hpp"
#include "../kernel_utils.hpp"
#include <components/types/operations_helper.hpp>
#include <components/vector/operations/apply_operator.hpp>
#include <components/vector/vector_operations.hpp>

#include <algorithm>
#include <cassert>
#include <cmath>
#include <compare>
#include <initializer_list>
#include <string_view>

using namespace components::compute;
using namespace components::types;
using namespace components::vector;

namespace {
    void register_kernel(std::pmr::memory_resource* resource, auto& fn, auto kernel) {
        // Bound, not std::ignore'd (<tuple> is banned): add_kernel only refuses on a full slot
        // table or an arity mismatch, both compile-time constants here, so the assert states a
        // file invariant rather than screening runtime input.
        [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(kernel));
        assert(!added.contains_error() && "aggregate kernel must fit the declared slots and arity");
    }

    template<typename T>
    concept addable = requires(T& a, const T& b) {
        a += b;
    };
    template<typename T>
    concept comparable = requires(const T& a, const T& b) {
        a < b;
    };
    template<typename T>
    concept dividable = requires(const T& a, const T& b) {
        a / b;
    };

    // An aggregate accumulates into one state per group, addressed by group id

    template<typename T>
    struct numeric_state_t {
        T value{};
        bool has_value{false};
    };

    struct avg_wide_state_t {
        int128_t exact{0};
        double inexact{0};
        uint64_t count{0};
    };

    struct count_state_t {
        uint64_t value{0};
    };

    // How sum/avg accumulate an argument type (Trino semantics). Unsigned integers have no Trino counterpart
    // and widen like the signed ones, into UBIGINT; HUGEINT and UHUGEINT sum in their own type and average in DOUBLE.
    enum class accumulation
    {
        widened_signed,
        widened_unsigned,
        wide_integer,
        decimal,
        floating,
        input_type
    };

    accumulation accumulation_of(const complex_logical_type& type) {
        switch (type.type()) {
            case logical_type::TINYINT:
            case logical_type::SMALLINT:
            case logical_type::INTEGER:
            case logical_type::BIGINT:
                return accumulation::widened_signed;
            case logical_type::UTINYINT:
            case logical_type::USMALLINT:
            case logical_type::UINTEGER:
            case logical_type::UBIGINT:
                return accumulation::widened_unsigned;
            case logical_type::HUGEINT:
            case logical_type::UHUGEINT:
                return accumulation::wide_integer;
            case logical_type::DECIMAL:
                return accumulation::decimal;
            case logical_type::FLOAT:
            case logical_type::DOUBLE:
                return accumulation::floating;
            default:
                return accumulation::input_type;
        }
    }

    core::result_wrapper_t<complex_logical_type> sum_result_type(std::pmr::memory_resource* resource,
                                                                 const std::pmr::vector<complex_logical_type>& inputs) {
        if (inputs.size() != 1) {
            return core::error_t(core::error_code_t::internal_error,
                                 std::pmr::string{"the aggregate takes exactly one argument", resource});
        }
        const auto& input = inputs.front();
        switch (accumulation_of(input)) {
            case accumulation::widened_signed:
                return complex_logical_type{logical_type::BIGINT};
            case accumulation::widened_unsigned:
                return complex_logical_type{logical_type::UBIGINT};
            case accumulation::decimal:
                return complex_logical_type::create_decimal(
                    resource,
                    DECIMAL_MAX_WIDTH,
                    input.extension_as<decimal_logical_type_extension>()->scale());
            case accumulation::wide_integer:
            case accumulation::floating:
            case accumulation::input_type:
                return input;
        }
        return input;
    }

    core::result_wrapper_t<complex_logical_type> avg_result_type(std::pmr::memory_resource* resource,
                                                                 const std::pmr::vector<complex_logical_type>& inputs) {
        if (inputs.size() != 1) {
            return core::error_t(core::error_code_t::internal_error,
                                 std::pmr::string{"the aggregate takes exactly one argument", resource});
        }
        switch (accumulation_of(inputs.front())) {
            case accumulation::widened_signed:
            case accumulation::widened_unsigned:
            case accumulation::wide_integer:
                return complex_logical_type{logical_type::DOUBLE};
            case accumulation::decimal:
            case accumulation::floating:
            case accumulation::input_type:
                break;
        }
        return inputs.front();
    }

    // Adds without ever wrapping: false means the total left the accumulator's range.
    bool checked_add(int64_t& total, int64_t value) { return !__builtin_add_overflow(total, value, &total); }
    bool checked_add(uint64_t& total, uint64_t value) { return !__builtin_add_overflow(total, value, &total); }

    bool checked_add(int128_t& total, int128_t value) {
        // The largest unscaled DECIMAL(38, s) payload.
        static constexpr int128_t limit = POWERS_OF_TEN[DECIMAL_MAX_WIDTH] - 1;
        if ((value > 0 && total > limit - value) || (value < 0 && total < -limit - value)) {
            return false;
        }
        total += value;
        return true;
    }

    // Folds every non-null row into its group's accumulator; stops at the first refused addition.
    template<typename in_t, typename state_t, typename add_t>
    bool fold(const vector_t& input, core::span<const uint32_t> groups, aggregate_states_t states, add_t add) {
        const auto* data = input.data<in_t>();
        const bool all_valid = column_all_valid(input);
        for (uint64_t row = 0; row < groups.size(); row++) {
            if (!all_valid && input.is_null(row)) {
                continue;
            }
            if (!add(states.at<state_t>(groups[row]), data[row])) {
                return false;
            }
        }
        return true;
    }

    template<template<typename> class op_t, typename fallback_t, typename... args_t>
    auto arithmetic_dispatch(const complex_logical_type& type, fallback_t fallback, args_t&&... args)
        -> decltype(fallback()) {
        switch (type.type()) {
            case logical_type::TINYINT:
                return op_t<int8_t>{}(std::forward<args_t>(args)...);
            case logical_type::SMALLINT:
                return op_t<int16_t>{}(std::forward<args_t>(args)...);
            case logical_type::INTEGER:
                return op_t<int32_t>{}(std::forward<args_t>(args)...);
            case logical_type::BIGINT:
                return op_t<int64_t>{}(std::forward<args_t>(args)...);
            case logical_type::HUGEINT:
                return op_t<int128_t>{}(std::forward<args_t>(args)...);
            case logical_type::UTINYINT:
                return op_t<uint8_t>{}(std::forward<args_t>(args)...);
            case logical_type::USMALLINT:
                return op_t<uint16_t>{}(std::forward<args_t>(args)...);
            case logical_type::UINTEGER:
                return op_t<uint32_t>{}(std::forward<args_t>(args)...);
            case logical_type::UBIGINT:
                return op_t<uint64_t>{}(std::forward<args_t>(args)...);
            case logical_type::UHUGEINT:
                return op_t<uint128_t>{}(std::forward<args_t>(args)...);
            case logical_type::FLOAT:
                return op_t<float>{}(std::forward<args_t>(args)...);
            case logical_type::DOUBLE:
                return op_t<double>{}(std::forward<args_t>(args)...);
            case logical_type::DECIMAL:
                switch (type.to_physical_type()) {
                    case physical_type::INT16:
                        return op_t<int16_t>{}(std::forward<args_t>(args)...);
                    case physical_type::INT32:
                        return op_t<int32_t>{}(std::forward<args_t>(args)...);
                    case physical_type::INT64:
                        return op_t<int64_t>{}(std::forward<args_t>(args)...);
                    case physical_type::INT128:
                        return op_t<int128_t>{}(std::forward<args_t>(args)...);
                    default:
                        return fallback();
                }
            default:
                return fallback();
        }
    }

    template<template<typename> class op_t, typename fallback_t, typename... args_t>
    auto ordered_dispatch(const complex_logical_type& type, fallback_t fallback, args_t&&... args)
        -> decltype(fallback()) {
        switch (type.to_physical_type()) {
            case physical_type::BOOL:
            case physical_type::INT8:
                return op_t<int8_t>{}(std::forward<args_t>(args)...);
            case physical_type::INT16:
                return op_t<int16_t>{}(std::forward<args_t>(args)...);
            case physical_type::INT32:
                return op_t<int32_t>{}(std::forward<args_t>(args)...);
            case physical_type::INT64:
                return op_t<int64_t>{}(std::forward<args_t>(args)...);
            case physical_type::INT128:
                return op_t<int128_t>{}(std::forward<args_t>(args)...);
            case physical_type::UINT8:
                return op_t<uint8_t>{}(std::forward<args_t>(args)...);
            case physical_type::UINT16:
                return op_t<uint16_t>{}(std::forward<args_t>(args)...);
            case physical_type::UINT32:
                return op_t<uint32_t>{}(std::forward<args_t>(args)...);
            case physical_type::UINT64:
                return op_t<uint64_t>{}(std::forward<args_t>(args)...);
            case physical_type::UINT128:
                return op_t<uint128_t>{}(std::forward<args_t>(args)...);
            case physical_type::FLOAT:
                return op_t<float>{}(std::forward<args_t>(args)...);
            case physical_type::DOUBLE:
                return op_t<double>{}(std::forward<args_t>(args)...);
            default:
                return fallback();
        }
    }

    // ---- layouts ---------------------------------------------------------------------------

    template<typename T>
    struct numeric_layout_t {
        aggregate_state_layout_t operator()() const { return aggregate_state_of<numeric_state_t<T>>(); }
    };

    aggregate_state_layout_t no_layout() { return {}; }

    aggregate_state_layout_t sum_layout(const std::pmr::vector<complex_logical_type>& inputs) {
        if (inputs.size() != 1) {
            return {};
        }
        switch (accumulation_of(inputs.front())) {
            case accumulation::widened_signed:
                return aggregate_state_of<numeric_state_t<int64_t>>();
            case accumulation::widened_unsigned:
                return aggregate_state_of<numeric_state_t<uint64_t>>();
            case accumulation::decimal:
                return aggregate_state_of<numeric_state_t<int128_t>>();
            case accumulation::wide_integer:
            case accumulation::floating:
            case accumulation::input_type:
                break;
        }
        return arithmetic_dispatch<numeric_layout_t>(inputs.front(), no_layout);
    }

    // MIN/MAX does not accumulate a running total: it keeps the winning ROW
    struct min_max_state_t {
        bool has_value{false};
    };

    template<typename>
    struct orderable_t {
        bool operator()() const { return true; }
    };

    [[nodiscard]] bool is_orderable(const complex_logical_type& type) {
        if (type.type() == logical_type::LIST || type.type() == logical_type::ARRAY) {
            return is_orderable(type.child_type());
        }
        if (type.to_physical_type() == physical_type::TEXT || type.type() == logical_type::INTERVAL) {
            return true;
        }
        return ordered_dispatch<orderable_t>(type, [] { return false; });
    }

    aggregate_state_layout_t min_max_layout(const std::pmr::vector<complex_logical_type>& inputs) {
        if (inputs.size() != 1 || !is_orderable(inputs.front())) {
            return {};
        }
        auto layout = aggregate_state_of<min_max_state_t>();
        layout.argument_type = inputs.front();
        return layout;
    }

    aggregate_state_layout_t avg_layout(const std::pmr::vector<complex_logical_type>& inputs) {
        if (inputs.size() != 1) {
            return {};
        }
        return aggregate_state_of<avg_wide_state_t>();
    }

    aggregate_state_layout_t count_layout(const std::pmr::vector<complex_logical_type>&) {
        return aggregate_state_of<count_state_t>();
    }

    // ---- updates ---------------------------------------------------------------------------

    template<typename T>
    struct sum_update_t {
        core::error_t
        operator()(const vector_t& input, core::span<const uint32_t> groups, aggregate_states_t states) const {
            const auto* data = input.data<T>();
            const bool all_valid = column_all_valid(input);
            for (uint64_t row = 0; row < groups.size(); row++) {
                if (!all_valid && input.is_null(row)) {
                    continue;
                }
                auto& accumulator = states.at<numeric_state_t<T>>(groups[row]);
                accumulator.value = static_cast<T>(accumulator.value + data[row]);
                accumulator.has_value = true;
            }
            return core::error_t::no_error();
        }
    };

    core::error_t sum_update(kernel_context& ctx,
                             const data_chunk_t& input,
                             core::span<const uint32_t> groups,
                             aggregate_states_t states) {
        const auto& column = input.data.front();
        using sum64_t = numeric_state_t<int64_t>;
        using sum_u64_t = numeric_state_t<uint64_t>;
        using sum128_t = numeric_state_t<int128_t>;
        auto add64 = [](sum64_t& total, auto value) {
            total.has_value = true;
            return checked_add(total.value, static_cast<int64_t>(value));
        };
        auto add_u64 = [](sum_u64_t& total, auto value) {
            total.has_value = true;
            return checked_add(total.value, static_cast<uint64_t>(value));
        };
        auto add128 = [](sum128_t& total, auto value) {
            total.has_value = true;
            return checked_add(total.value, static_cast<int128_t>(value));
        };
        bool fits = true;
        switch (column.type().type()) {
            case logical_type::TINYINT:
                fits = fold<int8_t, sum64_t>(column, groups, states, add64);
                break;
            case logical_type::SMALLINT:
                fits = fold<int16_t, sum64_t>(column, groups, states, add64);
                break;
            case logical_type::INTEGER:
                fits = fold<int32_t, sum64_t>(column, groups, states, add64);
                break;
            case logical_type::BIGINT:
                fits = fold<int64_t, sum64_t>(column, groups, states, add64);
                break;
            case logical_type::UTINYINT:
                fits = fold<uint8_t, sum_u64_t>(column, groups, states, add_u64);
                break;
            case logical_type::USMALLINT:
                fits = fold<uint16_t, sum_u64_t>(column, groups, states, add_u64);
                break;
            case logical_type::UINTEGER:
                fits = fold<uint32_t, sum_u64_t>(column, groups, states, add_u64);
                break;
            case logical_type::UBIGINT:
                fits = fold<uint64_t, sum_u64_t>(column, groups, states, add_u64);
                break;
            case logical_type::DECIMAL:
                switch (column.type().to_physical_type()) {
                    case physical_type::INT16:
                        fits = fold<int16_t, sum128_t>(column, groups, states, add128);
                        break;
                    case physical_type::INT32:
                        fits = fold<int32_t, sum128_t>(column, groups, states, add128);
                        break;
                    case physical_type::INT64:
                        fits = fold<int64_t, sum128_t>(column, groups, states, add128);
                        break;
                    case physical_type::INT128:
                        fits = fold<int128_t, sum128_t>(column, groups, states, add128);
                        break;
                    default:
                        return core::error_t(core::error_code_t::internal_error,
                                             std::pmr::string{"sum does not accumulate the type it was given",
                                                              ctx.exec_context().resource()});
                }
                break;
            default:
                return arithmetic_dispatch<sum_update_t>(
                    column.type(),
                    [&ctx] {
                        return core::error_t(core::error_code_t::internal_error,
                                             std::pmr::string{"sum does not accumulate the type it was given",
                                                              ctx.exec_context().resource()});
                    },
                    column,
                    groups,
                    states);
        }
        if (!fits) {
            return core::error_t(core::error_code_t::numeric_value_out_of_range,
                                 std::pmr::string{"sum overflow: the total leaves the range of its result type",
                                                  ctx.exec_context().resource()});
        }
        return core::error_t::no_error();
    }

    // One update for every type MIN/MAX accepts: order the incoming row against the group's
    // current winner, and when it wins, copy it in. `wants_greater` picks max.
    template<bool wants_greater>
    core::error_t min_max_update(const vector_t& input, core::span<const uint32_t> groups, aggregate_states_t states) {
        const bool all_valid = column_all_valid(input);
        for (uint64_t row = 0; row < groups.size(); row++) {
            if (!all_valid && input.is_null(row)) {
                continue;
            }
            auto& accumulator = states.at<min_max_state_t>(groups[row]);
            vector_t& winners = states.values(groups[row]);
            const uint64_t slot = states.slot_of(groups[row]);
            if (accumulator.has_value) {
                const std::partial_ordering ordering = operations::compare_cells(input, row, winners, slot);
                const bool wins = wants_greater ? ordering == std::partial_ordering::greater
                                                : ordering == std::partial_ordering::less;
                if (!wins) {
                    continue;
                }
            }
            vector_ops::copy(input, winners, row + 1, row, slot);
            accumulator.has_value = true;
        }
        return core::error_t::no_error();
    }

    core::error_t min_update(kernel_context&,
                             const data_chunk_t& input,
                             core::span<const uint32_t> groups,
                             aggregate_states_t states) {
        return min_max_update</*wants_greater*/ false>(input.data.front(), groups, states);
    }

    core::error_t max_update(kernel_context&,
                             const data_chunk_t& input,
                             core::span<const uint32_t> groups,
                             aggregate_states_t states) {
        return min_max_update</*wants_greater*/ true>(input.data.front(), groups, states);
    }

    core::error_t avg_update(kernel_context& ctx,
                             const data_chunk_t& input,
                             core::span<const uint32_t> groups,
                             aggregate_states_t states) {
        const auto& column = input.data.front();
        auto add_signed = [](avg_wide_state_t& total, auto value) {
            total.exact += static_cast<int128_t>(static_cast<int64_t>(value));
            total.count++;
            return true;
        };
        auto add_unsigned = [](avg_wide_state_t& total, auto value) {
            total.exact += static_cast<int128_t>(static_cast<uint64_t>(value));
            total.count++;
            return true;
        };
        auto add_decimal = [](avg_wide_state_t& total, auto value) {
            total.count++;
            return checked_add(total.exact, static_cast<int128_t>(value));
        };
        auto add_floating = [](avg_wide_state_t& total, auto value) {
            total.inexact += static_cast<double>(value);
            total.count++;
            return true;
        };
        bool fits = true;
        switch (column.type().type()) {
            case logical_type::TINYINT:
                fits = fold<int8_t, avg_wide_state_t>(column, groups, states, add_signed);
                break;
            case logical_type::SMALLINT:
                fits = fold<int16_t, avg_wide_state_t>(column, groups, states, add_signed);
                break;
            case logical_type::INTEGER:
                fits = fold<int32_t, avg_wide_state_t>(column, groups, states, add_signed);
                break;
            case logical_type::BIGINT:
                fits = fold<int64_t, avg_wide_state_t>(column, groups, states, add_signed);
                break;
            case logical_type::UTINYINT:
                fits = fold<uint8_t, avg_wide_state_t>(column, groups, states, add_unsigned);
                break;
            case logical_type::USMALLINT:
                fits = fold<uint16_t, avg_wide_state_t>(column, groups, states, add_unsigned);
                break;
            case logical_type::UINTEGER:
                fits = fold<uint32_t, avg_wide_state_t>(column, groups, states, add_unsigned);
                break;
            case logical_type::UBIGINT:
                fits = fold<uint64_t, avg_wide_state_t>(column, groups, states, add_unsigned);
                break;
            case logical_type::HUGEINT:
                fits = fold<int128_t, avg_wide_state_t>(column, groups, states, add_floating);
                break;
            case logical_type::UHUGEINT:
                fits = fold<uint128_t, avg_wide_state_t>(column, groups, states, add_floating);
                break;
            case logical_type::FLOAT:
                fits = fold<float, avg_wide_state_t>(column, groups, states, add_floating);
                break;
            case logical_type::DOUBLE:
                fits = fold<double, avg_wide_state_t>(column, groups, states, add_floating);
                break;
            case logical_type::DECIMAL:
                switch (column.type().to_physical_type()) {
                    case physical_type::INT16:
                        fits = fold<int16_t, avg_wide_state_t>(column, groups, states, add_decimal);
                        break;
                    case physical_type::INT32:
                        fits = fold<int32_t, avg_wide_state_t>(column, groups, states, add_decimal);
                        break;
                    case physical_type::INT64:
                        fits = fold<int64_t, avg_wide_state_t>(column, groups, states, add_decimal);
                        break;
                    case physical_type::INT128:
                        fits = fold<int128_t, avg_wide_state_t>(column, groups, states, add_decimal);
                        break;
                    default:
                        return core::error_t(core::error_code_t::internal_error,
                                             std::pmr::string{"avg does not accumulate the type it was given",
                                                              ctx.exec_context().resource()});
                }
                break;
            default:
                return core::error_t(
                    core::error_code_t::internal_error,
                    std::pmr::string{"avg does not accumulate the type it was given", ctx.exec_context().resource()});
        }
        if (!fits) {
            return core::error_t(core::error_code_t::numeric_value_out_of_range,
                                 std::pmr::string{"avg overflow: the total leaves the range of its result type",
                                                  ctx.exec_context().resource()});
        }
        return core::error_t::no_error();
    }

    // COUNT(x) counts the rows where x is not null.
    core::error_t count_update(kernel_context&,
                               const data_chunk_t& input,
                               core::span<const uint32_t> groups,
                               aggregate_states_t states) {
        const auto& column = input.data.front();
        const bool all_valid = column_all_valid(column);
        for (uint64_t row = 0; row < groups.size(); row++) {
            if (!all_valid && column.is_null(row)) {
                continue;
            }
            states.at<count_state_t>(groups[row]).value++;
        }
        return core::error_t::no_error();
    }

    // COUNT(*) takes no argument column: every row counts.
    core::error_t count_star_update(kernel_context&,
                                    const data_chunk_t&,
                                    core::span<const uint32_t> groups,
                                    aggregate_states_t states) {
        for (uint64_t row = 0; row < groups.size(); row++) {
            states.at<count_state_t>(groups[row]).value++;
        }
        return core::error_t::no_error();
    }

    // ---- finalizes -------------------------------------------------------------------------

    template<typename T>
    struct numeric_finalize_t {
        core::error_t operator()(aggregate_states_t states, uint64_t first, uint64_t count, vector_t& output) const {
            auto* data = output.data<T>();
            for (uint64_t row = 0; row < count; row++) {
                const auto& accumulator = states.at<numeric_state_t<T>>(first + row);
                output.set_null(row, !accumulator.has_value);
                data[row] = accumulator.has_value ? accumulator.value : T{};
            }
            return core::error_t::no_error();
        }
    };

    core::error_t
    sum_finalize(kernel_context& ctx, aggregate_states_t states, uint64_t first, uint64_t count, vector_t& output) {
        return arithmetic_dispatch<numeric_finalize_t>(
            output.type(),
            [&ctx] {
                return core::error_t(
                    core::error_code_t::internal_error,
                    std::pmr::string{"sum does not accumulate the type it was given", ctx.exec_context().resource()});
            },
            states,
            first,
            count,
            output);
    }

    core::error_t
    min_max_finalize(kernel_context&, aggregate_states_t states, uint64_t first, uint64_t count, vector_t& output) {
        // The winners already sit one row per group in a vector of this very type, so emitting
        // them is a copy — whatever the type, and with no accumulator to unpack.
        for (uint64_t row = 0; row < count; row++) {
            const uint64_t group = first + row;
            if (!states.at<min_max_state_t>(group).has_value) {
                output.set_null(row, true);
                continue;
            }
            const uint64_t slot = states.slot_of(group);
            vector_ops::copy(states.values(group), output, slot + 1, slot, row);
        }
        return core::error_t::no_error();
    }

    template<typename out_t, typename value_of_t>
    core::error_t
    emit_averages(aggregate_states_t states, uint64_t first, uint64_t count, vector_t& output, value_of_t value_of) {
        auto* data = output.data<out_t>();
        for (uint64_t row = 0; row < count; row++) {
            const auto& accumulator = states.at<avg_wide_state_t>(first + row);
            output.set_null(row, accumulator.count == 0);
            data[row] = accumulator.count == 0 ? out_t{} : value_of(accumulator);
        }
        return core::error_t::no_error();
    }

    // The unscaled DECIMAL mean, rounded half away from zero.
    int128_t decimal_average(const avg_wide_state_t& accumulator) {
        const int128_t count{accumulator.count};
        int128_t quotient = accumulator.exact / count;
        const int128_t remainder = accumulator.exact % count;
        if ((remainder < 0 ? -remainder : remainder) * 2 >= count) {
            quotient += accumulator.exact < 0 ? -1 : 1;
        }
        return quotient;
    }

    template<typename out_t>
    out_t decimal_average_as(const avg_wide_state_t& accumulator) {
        return static_cast<out_t>(decimal_average(accumulator));
    }

    core::error_t
    avg_finalize(kernel_context& ctx, aggregate_states_t states, uint64_t first, uint64_t count, vector_t& output) {
        switch (output.type().type()) {
            case logical_type::DOUBLE:
                return emit_averages<double>(states, first, count, output, [](const avg_wide_state_t& a) {
                    return (static_cast<double>(a.exact) + a.inexact) / static_cast<double>(a.count);
                });
            case logical_type::FLOAT:
                return emit_averages<float>(states, first, count, output, [](const avg_wide_state_t& a) {
                    return static_cast<float>(a.inexact / static_cast<double>(a.count));
                });
            case logical_type::DECIMAL:
                switch (output.type().to_physical_type()) {
                    case physical_type::INT16:
                        return emit_averages<int16_t>(states, first, count, output, decimal_average_as<int16_t>);
                    case physical_type::INT32:
                        return emit_averages<int32_t>(states, first, count, output, decimal_average_as<int32_t>);
                    case physical_type::INT64:
                        return emit_averages<int64_t>(states, first, count, output, decimal_average_as<int64_t>);
                    case physical_type::INT128:
                        return emit_averages<int128_t>(states, first, count, output, decimal_average);
                    default:
                        return core::error_t(core::error_code_t::internal_error,
                                             std::pmr::string{"avg does not accumulate the type it was given",
                                                              ctx.exec_context().resource()});
                }
            default:
                return core::error_t(
                    core::error_code_t::internal_error,
                    std::pmr::string{"avg does not accumulate the type it was given", ctx.exec_context().resource()});
        }
    }

    core::error_t
    count_finalize(kernel_context&, aggregate_states_t states, uint64_t first, uint64_t count, vector_t& output) {
        auto* data = output.data<uint64_t>();
        for (uint64_t row = 0; row < count; row++) {
            output.set_null(row, false);
            data[row] = states.at<count_state_t>(first + row).value;
        }
        return core::error_t::no_error();
    }

    std::pmr::vector<complex_logical_type> numeric_parameters(std::pmr::memory_resource* resource) {
        std::pmr::vector<complex_logical_type> types(resource);
        for (auto type : {logical_type::TINYINT,
                          logical_type::SMALLINT,
                          logical_type::INTEGER,
                          logical_type::BIGINT,
                          logical_type::HUGEINT,
                          logical_type::UTINYINT,
                          logical_type::USMALLINT,
                          logical_type::UINTEGER,
                          logical_type::UBIGINT,
                          logical_type::UHUGEINT,
                          logical_type::FLOAT,
                          logical_type::DOUBLE,
                          // Any (width, scale):
                          logical_type::DECIMAL}) {
            types.emplace_back(type);
        }
        return types;
    }

    core::pmr::polymorphic_unique_ptr<aggregate_function> make_sum_func(std::pmr::memory_resource* resource,
                                                                        const std::string& name,
                                                                        const std::string& short_doc,
                                                                        const std::string& full_doc,
                                                                        size_t available_kernel_slots = 1) {
        function_doc doc{resource, short_doc, full_doc, {"arg"}, false};

        auto fn = core::pmr::make_polymorphic_unique<aggregate_function>(resource,
                                                                         name,
                                                                         arity::unary(),
                                                                         doc,
                                                                         available_kernel_slots,
                                                                         /*mergeable=*/true,
                                                                         volatility_t::immutable);

        kernel_signature_t sig(function_type_t::aggregate,
                               {parameter_type::variable(0, numeric_parameters(resource))},
                               {output_type::computed(&sum_result_type)});
        aggregate_kernel k{std::move(sig), sum_layout, sum_update, sum_finalize};

        register_kernel(resource, fn, std::move(k));
        return fn;
    }

    core::pmr::polymorphic_unique_ptr<aggregate_function> make_min_func(std::pmr::memory_resource* resource,
                                                                        const std::string& name,
                                                                        const std::string& short_doc,
                                                                        const std::string& full_doc,
                                                                        size_t available_kernel_slots = 1) {
        function_doc doc{resource, short_doc, full_doc, {"arg"}, false};

        auto fn = core::pmr::make_polymorphic_unique<aggregate_function>(resource,
                                                                         name,
                                                                         arity::unary(),
                                                                         doc,
                                                                         available_kernel_slots,
                                                                         /*mergeable=*/true,
                                                                         volatility_t::immutable);

        kernel_signature_t sig(function_type_t::aggregate,
                               {parameter_type::variable(0)},
                               {output_type::computed(same_type_resolver(0))});
        aggregate_kernel k{std::move(sig), min_max_layout, min_update, min_max_finalize};

        register_kernel(resource, fn, std::move(k));
        return fn;
    }

    core::pmr::polymorphic_unique_ptr<aggregate_function> make_max_func(std::pmr::memory_resource* resource,
                                                                        const std::string& name,
                                                                        const std::string& short_doc,
                                                                        const std::string& full_doc,
                                                                        size_t available_kernel_slots = 1) {
        function_doc doc{resource, short_doc, full_doc, {"arg"}, false};

        auto fn = core::pmr::make_polymorphic_unique<aggregate_function>(resource,
                                                                         name,
                                                                         arity::unary(),
                                                                         doc,
                                                                         available_kernel_slots,
                                                                         /*mergeable=*/true,
                                                                         volatility_t::immutable);

        kernel_signature_t sig(function_type_t::aggregate,
                               {parameter_type::variable(0)},
                               {output_type::computed(same_type_resolver(0))});
        aggregate_kernel k{std::move(sig), min_max_layout, max_update, min_max_finalize};

        register_kernel(resource, fn, std::move(k));
        return fn;
    }

    core::pmr::polymorphic_unique_ptr<aggregate_function> make_count_func(std::pmr::memory_resource* resource,
                                                                          const std::string& name,
                                                                          const std::string& short_doc,
                                                                          const std::string& full_doc,
                                                                          size_t available_kernel_slots = 1) {
        function_doc doc{resource, short_doc, full_doc, {"arg"}, false};

        auto fn = core::pmr::make_polymorphic_unique<aggregate_function>(resource,
                                                                         name,
                                                                         arity::var_args(0),
                                                                         doc,
                                                                         available_kernel_slots + 1,
                                                                         /*mergeable=*/true,
                                                                         volatility_t::immutable);

        kernel_signature_t sig(function_type_t::aggregate,
                               {parameter_type::variable(0)},
                               {output_type::fixed(logical_type::UBIGINT)});
        aggregate_kernel k{std::move(sig), count_layout, count_update, count_finalize};
        register_kernel(resource, fn, std::move(k));

        // COUNT(*) — zero-argument kernel
        kernel_signature_t sig_star(function_type_t::aggregate, {}, {output_type::fixed(logical_type::UBIGINT)});
        aggregate_kernel k_star{std::move(sig_star), count_layout, count_star_update, count_finalize};
        register_kernel(resource, fn, std::move(k_star));

        return fn;
    }

    core::pmr::polymorphic_unique_ptr<aggregate_function> make_avg_func(std::pmr::memory_resource* resource,
                                                                        const std::string& name,
                                                                        const std::string& short_doc,
                                                                        const std::string& full_doc,
                                                                        size_t available_kernel_slots = 1) {
        function_doc doc{resource, short_doc, full_doc, {"arg"}, false};

        auto fn = core::pmr::make_polymorphic_unique<aggregate_function>(resource,
                                                                         name,
                                                                         arity::unary(),
                                                                         doc,
                                                                         available_kernel_slots,
                                                                         /*mergeable=*/true,
                                                                         volatility_t::immutable);

        kernel_signature_t sig(function_type_t::aggregate,
                               {parameter_type::variable(0, numeric_parameters(resource))},
                               {output_type::computed(&avg_result_type)});
        aggregate_kernel k{std::move(sig), avg_layout, avg_update, avg_finalize};

        register_kernel(resource, fn, std::move(k));
        return fn;
    }

    // ---- any_value -------------------------------------------------------------------------

    // Keeps the first row that is no NULL, whatever its type, as MIN/MAX keep their winner.
    aggregate_state_layout_t any_value_layout(const std::pmr::vector<complex_logical_type>& inputs) {
        if (inputs.size() != 1) {
            return {};
        }
        auto layout = aggregate_state_of<min_max_state_t>();
        layout.argument_type = inputs.front();
        return layout;
    }

    core::error_t any_value_update(kernel_context&,
                                   const data_chunk_t& input,
                                   core::span<const uint32_t> groups,
                                   aggregate_states_t states) {
        const auto& column = input.data.front();
        const bool all_valid = column_all_valid(column);
        for (uint64_t row = 0; row < groups.size(); row++) {
            auto& accumulator = states.at<min_max_state_t>(groups[row]);
            if (accumulator.has_value || (!all_valid && column.is_null(row))) {
                continue;
            }
            vector_ops::copy(column, states.values(groups[row]), row + 1, row, states.slot_of(groups[row]));
            accumulator.has_value = true;
        }
        return core::error_t::no_error();
    }

    // ---- bool_and, bool_or -----------------------------------------------------------------

    aggregate_state_layout_t bool_layout(const std::pmr::vector<complex_logical_type>&) {
        return aggregate_state_of<numeric_state_t<bool>>();
    }

    template<bool conjunction>
    core::error_t bool_update(kernel_context&,
                              const data_chunk_t& input,
                              core::span<const uint32_t> groups,
                              aggregate_states_t states) {
        const auto& column = input.data.front();
        const auto* data = column.data<bool>();
        const bool all_valid = column_all_valid(column);
        for (uint64_t row = 0; row < groups.size(); row++) {
            if (!all_valid && column.is_null(row)) {
                continue;
            }
            auto& accumulator = states.at<numeric_state_t<bool>>(groups[row]);
            if (!accumulator.has_value) {
                accumulator.value = data[row];
            } else if constexpr (conjunction) {
                accumulator.value = accumulator.value && data[row];
            } else {
                accumulator.value = accumulator.value || data[row];
            }
            accumulator.has_value = true;
        }
        return core::error_t::no_error();
    }

    core::error_t
    bool_finalize(kernel_context&, aggregate_states_t states, uint64_t first, uint64_t count, vector_t& output) {
        return numeric_finalize_t<bool>{}(states, first, count, output);
    }

    // ---- bit_and, bit_or, bit_xor ----------------------------------------------------------

    enum class bit_operation
    {
        conjunction,
        disjunction,
        exclusion
    };

    // op_t<T>{}(args...) with the T an integer column of `type` holds
    template<template<typename> class op_t, typename fallback_t, typename... args_t>
    auto integer_dispatch(const complex_logical_type& type, fallback_t fallback, args_t&&... args)
        -> decltype(fallback()) {
        switch (type.type()) {
            case logical_type::TINYINT:
                return op_t<int8_t>{}(std::forward<args_t>(args)...);
            case logical_type::SMALLINT:
                return op_t<int16_t>{}(std::forward<args_t>(args)...);
            case logical_type::INTEGER:
                return op_t<int32_t>{}(std::forward<args_t>(args)...);
            case logical_type::BIGINT:
                return op_t<int64_t>{}(std::forward<args_t>(args)...);
            case logical_type::HUGEINT:
                return op_t<int128_t>{}(std::forward<args_t>(args)...);
            case logical_type::UTINYINT:
                return op_t<uint8_t>{}(std::forward<args_t>(args)...);
            case logical_type::USMALLINT:
                return op_t<uint16_t>{}(std::forward<args_t>(args)...);
            case logical_type::UINTEGER:
                return op_t<uint32_t>{}(std::forward<args_t>(args)...);
            case logical_type::UBIGINT:
                return op_t<uint64_t>{}(std::forward<args_t>(args)...);
            case logical_type::UHUGEINT:
                return op_t<uint128_t>{}(std::forward<args_t>(args)...);
            default:
                return fallback();
        }
    }

    template<bit_operation operation>
    struct bits_t {
        template<typename T>
        struct update_t {
            core::error_t
            operator()(const vector_t& input, core::span<const uint32_t> groups, aggregate_states_t states) const {
                const auto* data = input.data<T>();
                const bool all_valid = column_all_valid(input);
                for (uint64_t row = 0; row < groups.size(); row++) {
                    if (!all_valid && input.is_null(row)) {
                        continue;
                    }
                    auto& accumulator = states.at<numeric_state_t<T>>(groups[row]);
                    if (!accumulator.has_value) {
                        accumulator.value = data[row];
                    } else if constexpr (operation == bit_operation::conjunction) {
                        accumulator.value = static_cast<T>(accumulator.value & data[row]);
                    } else if constexpr (operation == bit_operation::disjunction) {
                        accumulator.value = static_cast<T>(accumulator.value | data[row]);
                    } else {
                        accumulator.value = static_cast<T>(accumulator.value ^ data[row]);
                    }
                    accumulator.has_value = true;
                }
                return core::error_t::no_error();
            }
        };
    };

    aggregate_state_layout_t bit_layout(const std::pmr::vector<complex_logical_type>& inputs) {
        if (inputs.size() != 1) {
            return {};
        }
        return integer_dispatch<numeric_layout_t>(inputs.front(), no_layout);
    }

    core::error_t bits_of_another_type(kernel_context& ctx) {
        return core::error_t(
            core::error_code_t::internal_error,
            std::pmr::string{"a bit aggregate accumulates integers only", ctx.exec_context().resource()});
    }

    template<bit_operation operation>
    core::error_t bit_update(kernel_context& ctx,
                             const data_chunk_t& input,
                             core::span<const uint32_t> groups,
                             aggregate_states_t states) {
        return integer_dispatch<bits_t<operation>::template update_t>(
            input.data.front().type(),
            [&ctx] { return bits_of_another_type(ctx); },
            input.data.front(),
            groups,
            states);
    }

    core::error_t
    bit_finalize(kernel_context& ctx, aggregate_states_t states, uint64_t first, uint64_t count, vector_t& output) {
        return integer_dispatch<numeric_finalize_t>(
            output.type(),
            [&ctx] { return bits_of_another_type(ctx); },
            states,
            first,
            count,
            output);
    }

    // ---- string_agg ------------------------------------------------------------------------

    struct string_state_t {
        explicit string_state_t(std::pmr::memory_resource* resource)
            : value(resource) {}

        std::pmr::string value;
        bool has_value{false};
    };

    aggregate_state_layout_t string_agg_layout(const std::pmr::vector<complex_logical_type>&) {
        return aggregate_state_of<string_state_t>();
    }

    // The delimiter of a row comes before its value, so the first one is unused; a NULL delimiter is an empty one.
    core::error_t string_agg_update(kernel_context& ctx,
                                    const data_chunk_t& input,
                                    core::span<const uint32_t> groups,
                                    aggregate_states_t states) {
        // PostgreSQL's MaxAllocSize
        constexpr size_t max_size = 0x3fffffff;
        const auto& values = input.data[0];
        const auto& delimiters = input.data[1];
        for (uint64_t row = 0; row < groups.size(); row++) {
            if (values.is_null(row)) {
                continue;
            }
            auto& accumulator = states.at<string_state_t>(groups[row]);
            if (accumulator.has_value && !delimiters.is_null(row)) {
                accumulator.value.append(delimiters.data<std::string_view>()[row]);
            }
            accumulator.value.append(values.data<std::string_view>()[row]);
            accumulator.has_value = true;
            if (accumulator.value.size() > max_size) {
                return core::error_t(
                    core::error_code_t::program_limit_exceeded,
                    std::pmr::string{"string_agg: the result is too large", ctx.exec_context().resource()});
            }
        }
        return core::error_t::no_error();
    }

    core::error_t
    string_agg_finalize(kernel_context&, aggregate_states_t states, uint64_t first, uint64_t count, vector_t& output) {
        for (uint64_t row = 0; row < count; row++) {
            const auto& accumulator = states.at<string_state_t>(first + row);
            if (accumulator.has_value) {
                output.set_value(row, std::string_view{accumulator.value});
            } else {
                output.set_null(row, true);
            }
        }
        return core::error_t::no_error();
    }

    // ---- array_agg -------------------------------------------------------------------------

    // The rows of a group, NULL ones among them, in vectors that double up to the capacity of a chunk.
    struct list_state_t {
        static constexpr uint64_t first_capacity = 8;

        explicit list_state_t(std::pmr::memory_resource* resource)
            : parts(resource) {}

        std::pmr::vector<vector_t> parts;
        uint64_t last_size{0};
        uint64_t last_capacity{0};
    };

    core::result_wrapper_t<complex_logical_type>
    list_of_argument(std::pmr::memory_resource*, const std::pmr::vector<complex_logical_type>& inputs) {
        return complex_logical_type::create_list(inputs.front());
    }

    aggregate_state_layout_t array_agg_layout(const std::pmr::vector<complex_logical_type>& inputs) {
        if (inputs.size() != 1 || inputs.front().type() == logical_type::NA) {
            return {};
        }
        return aggregate_state_of<list_state_t>();
    }

    core::error_t array_agg_update(kernel_context&,
                                   const data_chunk_t& input,
                                   core::span<const uint32_t> groups,
                                   aggregate_states_t states) {
        const auto& column = input.data.front();
        for (uint64_t row = 0; row < groups.size(); row++) {
            auto& accumulator = states.at<list_state_t>(groups[row]);
            if (accumulator.last_size == accumulator.last_capacity) {
                accumulator.last_capacity =
                    accumulator.parts.empty()
                        ? list_state_t::first_capacity
                        : std::min<uint64_t>(accumulator.last_capacity * 2, DEFAULT_VECTOR_CAPACITY);
                accumulator.parts.emplace_back(accumulator.parts.get_allocator().resource(),
                                               column.type(),
                                               accumulator.last_capacity);
                accumulator.last_size = 0;
            }
            vector_ops::copy(column, accumulator.parts.back(), row + 1, row, accumulator.last_size);
            accumulator.last_size++;
        }
        return core::error_t::no_error();
    }

    core::error_t
    array_agg_finalize(kernel_context&, aggregate_states_t states, uint64_t first, uint64_t count, vector_t& output) {
        auto* elements = static_cast<list_vector_buffer_t*>(output.auxiliary().get());
        auto* lists = output.data<list_entry_t>();
        for (uint64_t row = 0; row < count; row++) {
            const auto& accumulator = states.at<list_state_t>(first + row);
            if (accumulator.parts.empty()) {
                output.set_null(row, true);
                continue;
            }
            const uint64_t offset = elements->size();
            uint64_t capacity = list_state_t::first_capacity;
            for (size_t part = 0; part < accumulator.parts.size(); part++) {
                const bool last = part + 1 == accumulator.parts.size();
                elements->append(accumulator.parts[part], last ? accumulator.last_size : capacity);
                capacity = std::min<uint64_t>(capacity * 2, DEFAULT_VECTOR_CAPACITY);
            }
            lists[row] = list_entry_t{offset, elements->size() - offset};
            output.set_null(row, false);
        }
        return core::error_t::no_error();
    }

    // ---- variance and deviation ------------------------------------------------------------

    // Welford's running mean and sum of squared distances from it.
    struct spread_state_t {
        uint64_t count{0};
        double mean{0};
        double squares{0};
    };

    aggregate_state_layout_t spread_layout(const std::pmr::vector<complex_logical_type>&) {
        return aggregate_state_of<spread_state_t>();
    }

    core::error_t spread_update(kernel_context&,
                                const data_chunk_t& input,
                                core::span<const uint32_t> groups,
                                aggregate_states_t states) {
        fold<double, spread_state_t>(input.data.front(), groups, states, [](spread_state_t& total, double value) {
            total.count++;
            const double distance = value - total.mean;
            total.mean += distance / static_cast<double>(total.count);
            total.squares += distance * (value - total.mean);
            return true;
        });
        return core::error_t::no_error();
    }

    template<bool sample, bool deviation>
    core::error_t
    spread_finalize(kernel_context&, aggregate_states_t states, uint64_t first, uint64_t count, vector_t& output) {
        auto* data = output.data<double>();
        for (uint64_t row = 0; row < count; row++) {
            const auto& total = states.at<spread_state_t>(first + row);
            const bool defined = total.count > (sample ? 1 : 0);
            output.set_null(row, !defined);
            if (!defined) {
                continue;
            }
            const double variance = total.squares / static_cast<double>(total.count - (sample ? 1 : 0));
            data[row] = deviation ? std::sqrt(variance) : variance;
        }
        return core::error_t::no_error();
    }

    // ---- covariance, correlation and regression --------------------------------------------

    // The same over the pairs (y, x) neither of which is NULL.
    struct pair_state_t {
        uint64_t count{0};
        double mean_x{0};
        double mean_y{0};
        double squares_x{0};
        double squares_y{0};
        double products{0};
    };

    aggregate_state_layout_t pair_layout(const std::pmr::vector<complex_logical_type>&) {
        return aggregate_state_of<pair_state_t>();
    }

    core::error_t pair_update(kernel_context&,
                              const data_chunk_t& input,
                              core::span<const uint32_t> groups,
                              aggregate_states_t states) {
        const auto* y_data = input.data[0].data<double>();
        const auto* x_data = input.data[1].data<double>();
        const bool all_valid = all_inputs_valid(input);
        for (uint64_t row = 0; row < groups.size(); row++) {
            if (!all_valid && row_contains_null(input, row)) {
                continue;
            }
            auto& total = states.at<pair_state_t>(groups[row]);
            total.count++;
            const double pairs = static_cast<double>(total.count);
            const double distance_x = x_data[row] - total.mean_x;
            const double distance_y = y_data[row] - total.mean_y;
            total.mean_x += distance_x / pairs;
            total.mean_y += distance_y / pairs;
            total.squares_x += distance_x * (x_data[row] - total.mean_x);
            total.squares_y += distance_y * (y_data[row] - total.mean_y);
            total.products += distance_x * (y_data[row] - total.mean_y);
        }
        return core::error_t::no_error();
    }

    enum class pair_result
    {
        covar_pop,
        covar_samp,
        corr,
        regr_avgx,
        regr_avgy,
        regr_sxx,
        regr_syy,
        regr_sxy,
        regr_slope,
        regr_intercept,
        regr_r2
    };

    bool is_zero(double value) noexcept { return std::fpclassify(value) == FP_ZERO; }

    template<pair_result result>
    bool is_defined(const pair_state_t& total) noexcept {
        if (total.count == 0) {
            return false;
        }
        if constexpr (result == pair_result::covar_samp) {
            return total.count > 1;
        } else if constexpr (result == pair_result::corr) {
            return !is_zero(total.squares_x) && !is_zero(total.squares_y);
        } else if constexpr (result == pair_result::regr_slope || result == pair_result::regr_intercept ||
                             result == pair_result::regr_r2) {
            return !is_zero(total.squares_x);
        } else {
            return true;
        }
    }

    template<pair_result result>
    double value_of(const pair_state_t& total) noexcept {
        if constexpr (result == pair_result::covar_pop) {
            return total.products / static_cast<double>(total.count);
        } else if constexpr (result == pair_result::covar_samp) {
            return total.products / static_cast<double>(total.count - 1);
        } else if constexpr (result == pair_result::corr) {
            // The roots apart, so that the product of the squares cannot overflow.
            const double ratio = total.products / (std::sqrt(total.squares_x) * std::sqrt(total.squares_y));
            return std::isnan(ratio) ? ratio : std::clamp(ratio, -1.0, 1.0);
        } else if constexpr (result == pair_result::regr_avgx) {
            return total.mean_x;
        } else if constexpr (result == pair_result::regr_avgy) {
            return total.mean_y;
        } else if constexpr (result == pair_result::regr_sxx) {
            return total.squares_x;
        } else if constexpr (result == pair_result::regr_syy) {
            return total.squares_y;
        } else if constexpr (result == pair_result::regr_sxy) {
            return total.products;
        } else if constexpr (result == pair_result::regr_slope) {
            return total.products / total.squares_x;
        } else if constexpr (result == pair_result::regr_intercept) {
            return total.mean_y - total.mean_x * (total.products / total.squares_x);
        } else {
            if (is_zero(total.squares_y)) {
                return 1.0;
            }
            return (total.products / total.squares_x) * (total.products / total.squares_y);
        }
    }

    template<pair_result result>
    core::error_t
    pair_finalize(kernel_context&, aggregate_states_t states, uint64_t first, uint64_t count, vector_t& output) {
        auto* data = output.data<double>();
        for (uint64_t row = 0; row < count; row++) {
            const auto& total = states.at<pair_state_t>(first + row);
            const bool defined = is_defined<result>(total);
            output.set_null(row, !defined);
            if (defined) {
                data[row] = value_of<result>(total);
            }
        }
        return core::error_t::no_error();
    }

    core::error_t
    pair_count_finalize(kernel_context&, aggregate_states_t states, uint64_t first, uint64_t count, vector_t& output) {
        auto* data = output.data<int64_t>();
        for (uint64_t row = 0; row < count; row++) {
            output.set_null(row, false);
            data[row] = static_cast<int64_t>(states.at<pair_state_t>(first + row).count);
        }
        return core::error_t::no_error();
    }

    void add_aggregate(function_registry_t& registry,
                       std::string_view name,
                       std::string_view short_doc,
                       std::string_view syntax,
                       std::initializer_list<parameter_type> inputs,
                       output_type result,
                       aggregate_layout_fn layout,
                       aggregate_update_fn update,
                       aggregate_finalize_fn finalize) {
        auto* resource = registry.resource();
        function_doc doc{resource, short_doc, syntax, {"arg"}, false};
        auto fn = core::pmr::make_polymorphic_unique<aggregate_function>(resource,
                                                                         name,
                                                                         arity::fixed_num(inputs.size()),
                                                                         doc,
                                                                         /*available_kernel_slots=*/size_t{1},
                                                                         /*mergeable=*/false,
                                                                         volatility_t::immutable);
        kernel_signature_t sig(function_type_t::aggregate,
                               std::pmr::vector<parameter_type>(inputs, resource),
                               std::pmr::vector<output_type>({std::move(result)}, resource));
        register_kernel(resource, fn, aggregate_kernel{std::move(sig), layout, update, finalize});
        registry.add_builtin(std::move(fn));
    }
} // namespace

namespace components::compute {
    // WARNING: array size, names order and uid has to be the same as in DEFAULT_FUNCTIONS
    void register_default_functions(function_registry_t& r) {
        r.add_builtin(
            make_sum_func(r.resource(),
                          "sum",
                          "Add all numeric values",
                          "BIGINT over signed integers, UBIGINT over unsigned, DECIMAL(38, s) over DECIMAL(p, s), "
                          "else the input type"));
        r.add_builtin(make_min_func(r.resource(),
                                    "min",
                                    "Selects minimal value",
                                    "Results in a single number of the same type as input"));
        r.add_builtin(make_max_func(r.resource(),
                                    "max",
                                    "Selects maximum value",
                                    "Results in a single number of the same type as input"));
        r.add_builtin(
            make_count_func(r.resource(), "count", "Return data size", "Results in a single number of uint64"));
        r.add_builtin(make_avg_func(r.resource(),
                                    "avg",
                                    "Average of all numeric values",
                                    "DOUBLE over integers, else the input type"));
        register_string_functions(r);
        register_expand_functions(r);
        register_math_functions(r);
        register_internal_functions(r);
        register_place_functions(r);
        register_setting_functions(r);
        register_boolean_test_function(r);
        register_datetime_functions(r);
        register_catalog_functions(r);
        register_text_functions(r);
        register_numeric_functions(r);
        register_aggregate_functions(r);
        register_clock_functions(r);
        register_formatting_functions(r);
        register_array_functions(r);
        register_comparison_functions(r);
        register_enum_functions(r);
        register_array_construct(r);
        register_pg_compat_functions(r);
        register_reg_type_functions(r);
        register_definition_functions(r);
        register_engine_state_functions(r);
        register_uuid_functions(r);
    }

    // WARNING: uids must mirror the DEFAULT_FUNCTIONS entries any_value (126) .. regr_r2 (152).
    void register_aggregate_functions(function_registry_t& r) {
        const auto boolean = parameter_type::exact(logical_type::BOOLEAN);
        const auto text = parameter_type::exact(logical_type::TEXT);
        const auto number = parameter_type::exact(logical_type::DOUBLE);
        const auto to_boolean = output_type::fixed(logical_type::BOOLEAN);
        const auto to_number = output_type::fixed(logical_type::DOUBLE);

        add_aggregate(r,
                      "any_value",
                      "A value that is no NULL",
                      "any_value(x)",
                      {parameter_type::variable(0)},
                      output_type::same_type_at(0),
                      any_value_layout,
                      any_value_update,
                      min_max_finalize);

        const auto of_booleans = [&](std::string_view name,
                                     std::string_view short_doc,
                                     std::string_view syntax,
                                     aggregate_update_fn update) {
            add_aggregate(r, name, short_doc, syntax, {boolean}, to_boolean, bool_layout, update, bool_finalize);
        };
        of_booleans("bool_and", "Whether every value is true", "bool_and(boolean)", bool_update<true>);
        of_booleans("bool_or", "Whether a value is true", "bool_or(boolean)", bool_update<false>);
        of_booleans("every", "Whether every value is true", "every(boolean)", bool_update<true>);

        const auto of_bits = [&](std::string_view name,
                                 std::string_view short_doc,
                                 std::string_view syntax,
                                 aggregate_update_fn update) {
            std::pmr::vector<complex_logical_type> integers(r.resource());
            for (const auto type : {logical_type::TINYINT,
                                    logical_type::SMALLINT,
                                    logical_type::INTEGER,
                                    logical_type::BIGINT,
                                    logical_type::HUGEINT,
                                    logical_type::UTINYINT,
                                    logical_type::USMALLINT,
                                    logical_type::UINTEGER,
                                    logical_type::UBIGINT,
                                    logical_type::UHUGEINT}) {
                integers.emplace_back(type);
            }
            add_aggregate(r,
                          name,
                          short_doc,
                          syntax,
                          {parameter_type::variable(0, std::move(integers))},
                          output_type::same_type_at(0),
                          bit_layout,
                          update,
                          bit_finalize);
        };
        of_bits("bit_and", "Bitwise AND", "bit_and(integer)", bit_update<bit_operation::conjunction>);
        of_bits("bit_or", "Bitwise OR", "bit_or(integer)", bit_update<bit_operation::disjunction>);
        of_bits("bit_xor", "Bitwise XOR", "bit_xor(integer)", bit_update<bit_operation::exclusion>);

        add_aggregate(r,
                      "string_agg",
                      "Joins the values with a delimiter",
                      "string_agg(text, delimiter) -> text",
                      {text, text},
                      output_type::fixed(logical_type::TEXT),
                      string_agg_layout,
                      string_agg_update,
                      string_agg_finalize);
        add_aggregate(r,
                      "array_agg",
                      "Collects the values, NULL ones among them",
                      "array_agg(x) -> a list of the argument's type",
                      {parameter_type::variable(0)},
                      output_type::computed(&list_of_argument),
                      array_agg_layout,
                      array_agg_update,
                      array_agg_finalize);

        const auto spread = [&](std::string_view name,
                                std::string_view short_doc,
                                std::string_view syntax,
                                aggregate_finalize_fn finalize) {
            add_aggregate(r, name, short_doc, syntax, {number}, to_number, spread_layout, spread_update, finalize);
        };
        spread("var_pop", "Population variance", "var_pop(x) -> double precision", spread_finalize<false, false>);
        spread("var_samp", "Sample variance", "var_samp(x) -> double precision", spread_finalize<true, false>);
        spread("variance", "Sample variance", "variance(x) -> double precision", spread_finalize<true, false>);
        spread("stddev_pop",
               "Population standard deviation",
               "stddev_pop(x) -> double precision",
               spread_finalize<false, true>);
        spread("stddev_samp",
               "Sample standard deviation",
               "stddev_samp(x) -> double precision",
               spread_finalize<true, true>);
        spread("stddev", "Sample standard deviation", "stddev(x) -> double precision", spread_finalize<true, true>);

        const auto of_pairs = [&](std::string_view name,
                                  std::string_view short_doc,
                                  std::string_view syntax,
                                  aggregate_finalize_fn finalize) {
            add_aggregate(r, name, short_doc, syntax, {number, number}, to_number, pair_layout, pair_update, finalize);
        };
        of_pairs("covar_pop", "Population covariance", "covar_pop(y, x)", pair_finalize<pair_result::covar_pop>);
        of_pairs("covar_samp", "Sample covariance", "covar_samp(y, x)", pair_finalize<pair_result::covar_samp>);
        of_pairs("corr", "Correlation coefficient", "corr(y, x)", pair_finalize<pair_result::corr>);
        add_aggregate(r,
                      "regr_count",
                      "Pairs neither of which is NULL",
                      "regr_count(y, x) -> bigint",
                      {number, number},
                      output_type::fixed(logical_type::BIGINT),
                      pair_layout,
                      pair_update,
                      pair_count_finalize);
        of_pairs("regr_avgx", "Average of x", "regr_avgx(y, x)", pair_finalize<pair_result::regr_avgx>);
        of_pairs("regr_avgy", "Average of y", "regr_avgy(y, x)", pair_finalize<pair_result::regr_avgy>);
        of_pairs("regr_sxx", "Sum of squares of x", "regr_sxx(y, x)", pair_finalize<pair_result::regr_sxx>);
        of_pairs("regr_syy", "Sum of squares of y", "regr_syy(y, x)", pair_finalize<pair_result::regr_syy>);
        of_pairs("regr_sxy", "Sum of products", "regr_sxy(y, x)", pair_finalize<pair_result::regr_sxy>);
        of_pairs("regr_slope", "Slope of the fitted line", "regr_slope(y, x)", pair_finalize<pair_result::regr_slope>);
        of_pairs("regr_intercept",
                 "Where the fitted line crosses x = 0",
                 "regr_intercept(y, x)",
                 pair_finalize<pair_result::regr_intercept>);
        of_pairs("regr_r2",
                 "Square of the correlation coefficient",
                 "regr_r2(y, x)",
                 pair_finalize<pair_result::regr_r2>);
    }
} // namespace components::compute
