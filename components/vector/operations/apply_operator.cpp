#include "apply_operator.hpp"

#include <components/types/operations_helper.hpp>
#include <components/vector/cell_equal.hpp>
#include <core/date/date_types.hpp>
#include <core/operations_helper.hpp>

#include <cassert>
#include <cmath>
#include <limits>
#include <string>
#include <type_traits>

namespace components::vector::operations {
    using operators::operator_code;

    namespace {
        template<typename T>
        inline constexpr bool is_number = (std::is_arithmetic_v<T> && !std::is_same_v<T, bool>) ||
                                          std::is_same_v<T, types::int128_t> || std::is_same_v<T, types::uint128_t>;

        template<typename T>
        inline constexpr bool
            is_integral_value = (std::is_integral_v<T> && !std::is_same_v<T, bool>) ||
                                std::is_same_v<T, types::int128_t> || std::is_same_v<T, types::uint128_t>;

        template<typename T>
        inline constexpr bool is_decimal_storage = (std::is_integral_v<T> && std::is_signed_v<T> &&
                                                    !std::is_same_v<T, bool>) ||
                                                   std::is_same_v<T, types::int128_t>;

        core::error_t shift_out_of_range(std::pmr::memory_resource* resource) {
            return core::error_t(core::error_code_t::numeric_value_out_of_range,
                                 std::pmr::string{"shift count is out of range", resource});
        }

        // MIN / -1 does not fit T: the quotient is 2^(bits-1). x86-64 raises SIGFPE on it, other targets wrap.
        template<typename T>
        const char* signed_integer_name() {
            switch (sizeof(T)) {
                case 1:
                    return "tinyint";
                case 2:
                    return "smallint";
                case 4:
                    return "integer";
                case 8:
                    return "bigint";
                default:
                    return "hugeint";
            }
        }

        template<typename T>
        bool is_min_over_minus_one(T lhs, T rhs) {
            if constexpr (is_decimal_storage<T>) {
                return rhs == static_cast<T>(-1) && lhs == std::numeric_limits<T>::min();
            } else {
                return false;
            }
        }

        template<typename T>
        bool is_zero(T value) {
            if constexpr (std::is_floating_point_v<T>) {
                return std::fpclassify(value) == FP_ZERO;
            } else {
                return value == T{};
            }
        }

        // A CASE arm runs only over the rows its WHEN selected. `active` is one bool per row, or
        // null when unconstrained; a skipped row is left exactly as it was, so cardinality never
        // changes. This is what keeps a guarded `10 / x` from dividing on the rows the guard
        // excluded, while the rows that DO select the arm still raise on a zero divisor.
        inline bool skip_row(const bool* active, uint64_t row) noexcept { return active != nullptr && !active[row]; }

        // Floats compare by core::float_order, every other type by its own operators
        template<typename T>
        bool equals(const T& lhs, const T& rhs) {
            if constexpr (std::is_floating_point_v<T>) {
                return core::float_order(lhs, rhs) == 0;
            } else {
                return lhs == rhs;
            }
        }

        template<typename T>
        bool less_than(const T& lhs, const T& rhs) {
            if constexpr (std::is_floating_point_v<T>) {
                return core::float_order(lhs, rhs) < 0;
            } else {
                return lhs < rhs;
            }
        }

        template<typename T>
        void write(vector_t* output, uint64_t row, T value) {
            output->set_null(row, false);
            output->set_value(row, std::move(value));
        }

        template<typename T>
        core::error_t arithmetic_rows(operator_code code,
                                      const vector_t& left,
                                      const vector_t& right,
                                      vector_t* output,
                                      uint64_t count,
                                      const bool* active) {
            for (uint64_t row = 0; row < count; row++) {
                if (skip_row(active, row)) {
                    continue;
                }
                if (left.is_null(row) || right.is_null(row)) {
                    output->set_null(row, true);
                    continue;
                }
                const T lhs = left.get_value<T>(row);
                const T rhs = right.get_value<T>(row);
                switch (code) {
                    case operator_code::add:
                        write<T>(output, row, static_cast<T>(lhs + rhs));
                        break;
                    case operator_code::subtract:
                        write<T>(output, row, static_cast<T>(lhs - rhs));
                        break;
                    case operator_code::multiply:
                        write<T>(output, row, static_cast<T>(lhs * rhs));
                        break;
                    case operator_code::divide:
                        if (is_zero(rhs)) {
                            return core::error_t(core::error_code_t::division_by_zero,
                                                 std::pmr::string{"division by zero", output->resource()});
                        }
                        if (is_min_over_minus_one(lhs, rhs)) {
                            return core::error_t(
                                core::error_code_t::numeric_value_out_of_range,
                                std::pmr::string{std::string(signed_integer_name<T>()) + " out of range",
                                                 output->resource()});
                        }
                        write<T>(output, row, static_cast<T>(lhs / rhs));
                        break;
                    case operator_code::mod:
                        if constexpr (std::is_floating_point_v<T>) {
                            // Not data-dependent: no float value of the operand makes % meaningful.
                            return core::error_t(
                                core::error_code_t::unrecognized_function,
                                std::pmr::string{"operator does not accept modulus on floating point types",
                                                 output->resource()});
                        } else {
                            if (is_zero(rhs)) {
                                return core::error_t(core::error_code_t::division_by_zero,
                                                     std::pmr::string{"division by zero", output->resource()});
                            }
                            write<T>(output, row, is_min_over_minus_one(lhs, rhs) ? T{} : static_cast<T>(lhs % rhs));
                        }
                        break;
                    default:
                        return core::error_t(
                            core::error_code_t::internal_error,
                            std::pmr::string{"operator encountered unsupported operator code", output->resource()});
                }
            }
            return core::error_t::no_error();
        }

        template<typename T>
        core::error_t compare_rows(operator_code code,
                                   const vector_t& left,
                                   const vector_t& right,
                                   vector_t* output,
                                   uint64_t count,
                                   const bool* active) {
            for (uint64_t row = 0; row < count; row++) {
                if (skip_row(active, row)) {
                    continue;
                }
                // Comparing against a null is UNKNOWN (encoded as null value)
                if (left.is_null(row) || right.is_null(row)) {
                    output->set_null(row, true);
                    continue;
                }
                const T lhs = left.get_value<T>(row);
                const T rhs = right.get_value<T>(row);
                switch (code) {
                    case operator_code::equal:
                        write<bool>(output, row, equals(lhs, rhs));
                        break;
                    case operator_code::not_equal:
                        write<bool>(output, row, !equals(lhs, rhs));
                        break;
                    case operator_code::less:
                        write<bool>(output, row, less_than(lhs, rhs));
                        break;
                    case operator_code::less_equal:
                        write<bool>(output, row, !less_than(rhs, lhs));
                        break;
                    case operator_code::greater:
                        write<bool>(output, row, less_than(rhs, lhs));
                        break;
                    case operator_code::greater_equal:
                        write<bool>(output, row, !less_than(lhs, rhs));
                        break;
                    default:
                        return core::error_t(
                            core::error_code_t::internal_error,
                            std::pmr::string{"compare_rows encountered unsupported operator code", output->resource()});
                }
            }
            return core::error_t::no_error();
        }

        core::error_t logical_rows(operator_code code,
                                   const vector_t& left,
                                   const vector_t& right,
                                   vector_t* output,
                                   uint64_t count,
                                   const bool* active) {
            if (left.type().to_physical_type() != types::physical_type::BOOL ||
                right.type().to_physical_type() != types::physical_type::BOOL) {
                return core::error_t(core::error_code_t::internal_error,
                                     std::pmr::string{"compare_rows encountered unsupported type", output->resource()});
            }
            for (uint64_t row = 0; row < count; row++) {
                if (skip_row(active, row)) {
                    continue;
                }
                const bool left_unknown = left.is_null(row);
                const bool right_unknown = right.is_null(row);
                const bool lhs = !left_unknown && left.get_value<bool>(row);
                const bool rhs = !right_unknown && right.get_value<bool>(row);

                if (code == operator_code::logical_and) {
                    if ((!left_unknown && !lhs) || (!right_unknown && !rhs)) {
                        write<bool>(output, row, false);
                    } else if (left_unknown || right_unknown) {
                        output->set_null(row, true);
                    } else {
                        write<bool>(output, row, true);
                    }
                } else {
                    if ((!left_unknown && lhs) || (!right_unknown && rhs)) {
                        write<bool>(output, row, true);
                    } else if (left_unknown || right_unknown) {
                        output->set_null(row, true);
                    } else {
                        write<bool>(output, row, false);
                    }
                }
            }
            return core::error_t::no_error();
        }

        template<typename Fn>
        core::error_t each_row(const vector_t& left,
                               const vector_t& right,
                               vector_t* output,
                               uint64_t count,
                               const bool* active,
                               Fn&& compute) {
            for (uint64_t row = 0; row < count; row++) {
                if (skip_row(active, row)) {
                    continue;
                }
                if (left.is_null(row) || right.is_null(row)) {
                    output->set_null(row, true);
                    continue;
                }
                output->set_null(row, false);
                compute(row);
            }
            return core::error_t::no_error();
        }

        template<typename T>
        core::error_t bitwise_rows(operator_code code,
                                   const vector_t& left,
                                   const vector_t& right,
                                   vector_t* output,
                                   uint64_t count,
                                   const bool* active) {
            if constexpr (!is_integral_value<T>) {
                return core::error_t(core::error_code_t::internal_error,
                                     std::pmr::string{"bitwise_rows encountered unsupported type", output->resource()});
            } else {
                core::error_t failure = core::error_t::no_error();
                auto error = each_row(left, right, output, count, active, [&](uint64_t row) {
                    if (failure.contains_error()) {
                        return;
                    }
                    const T lhs = left.get_value<T>(row);
                    const T rhs = right.get_value<T>(row);
                    switch (code) {
                        case operator_code::bit_and:
                            write<T>(output, row, static_cast<T>(lhs & rhs));
                            break;
                        case operator_code::bit_or:
                            write<T>(output, row, static_cast<T>(lhs | rhs));
                            break;
                        case operator_code::bit_xor:
                            write<T>(output, row, static_cast<T>(lhs ^ rhs));
                            break;
                        case operator_code::shift_left:
                        case operator_code::shift_right: {
                            // TODO: setup should be done outside the loop
                            // absl::int128 takes its shift amount as an int
                            const auto amount = static_cast<int64_t>(rhs);
                            if (amount < 0 || amount >= static_cast<int64_t>(sizeof(T) * 8)) {
                                failure = shift_out_of_range(output->resource());
                                return;
                            }
                            const int places = static_cast<int>(amount);
                            write<T>(output,
                                     row,
                                     code == operator_code::shift_left ? static_cast<T>(lhs << places)
                                                                       : static_cast<T>(lhs >> places));
                            break;
                        }
                        default:
                            failure = core::error_t(
                                core::error_code_t::internal_error,
                                std::pmr::string{"compare_rows encountered unsupported operation", output->resource()});
                            return;
                    }
                });
                return failure.contains_error() ? failure : error;
            }
        }

        constexpr bool is_bitwise(operator_code code) noexcept {
            switch (code) {
                case operator_code::bit_and:
                case operator_code::bit_or:
                case operator_code::bit_xor:
                case operator_code::shift_left:
                case operator_code::shift_right:
                    return true;
                default:
                    return false;
            }
        }

        bool is_decimal(const vector_t& vector) noexcept {
            return vector.type().type() == types::logical_type::DECIMAL;
        }

        uint8_t decimal_scale(const vector_t& vector) noexcept {
            return vector.type().extension_as<types::decimal_logical_type_extension>()->scale();
        }

        uint8_t decimal_width(const vector_t& vector) noexcept {
            return vector.type().extension_as<types::decimal_logical_type_extension>()->width();
        }

        // Check via division to avoid int128 overflow before testing the bound.
        bool multiplication_overflows(types::int128_t lhs, types::int128_t rhs) noexcept {
            if (lhs == 0 || rhs == 0) {
                return false;
            }
            constexpr types::int128_t max = std::numeric_limits<types::int128_t>::max();
            constexpr types::int128_t min = std::numeric_limits<types::int128_t>::min();
            if (lhs > 0) {
                return rhs > 0 ? lhs > max / rhs : rhs < min / lhs;
            }
            return rhs > 0 ? lhs < min / rhs : lhs < max / rhs;
        }

        // Exact scaled-integer product at operand scales (result scale = s1 + s2).
        core::error_t decimal_multiply_rows(const vector_t& left,
                                            const vector_t& right,
                                            vector_t* output,
                                            uint64_t count,
                                            const bool* active) {
            const types::int128_t limit = types::POWERS_OF_TEN[decimal_width(*output)];
            core::error_t failure = core::error_t::no_error();
            auto error = each_row(left, right, output, count, active, [&](uint64_t row) {
                if (failure.contains_error()) {
                    return;
                }
                const auto lhs = get_decimal_raw(left, row);
                const auto rhs = get_decimal_raw(right, row);
                if (multiplication_overflows(lhs, rhs)) {
                    failure = core::error_t(core::error_code_t::numeric_value_out_of_range,
                                            std::pmr::string{"decimal overflow", output->resource()});
                    return;
                }
                const types::int128_t scaled = lhs * rhs;
                if (scaled >= limit || scaled <= -limit) {
                    failure = core::error_t(core::error_code_t::numeric_value_out_of_range,
                                            std::pmr::string{"decimal overflow", output->resource()});
                    return;
                }
                set_decimal_raw(output, row, scaled);
            });
            return failure.contains_error() ? failure : error;
        }

        // Decimal division at a common scale, truncating toward zero.
        template<typename T>
        core::error_t decimal_scaled_rows(const vector_t& left,
                                          const vector_t& right,
                                          vector_t* output,
                                          uint8_t width,
                                          uint8_t scale,
                                          uint64_t count,
                                          const bool* active) {
            if constexpr (!is_decimal_storage<T>) {
                return core::error_t(
                    core::error_code_t::internal_error,
                    std::pmr::string{"decimal_scaled_rows received non-decimal type", output->resource()});
            } else {
                types::int128_t factor = types::POWERS_OF_TEN[scale];
                types::int128_t limit = types::POWERS_OF_TEN[width];
                core::error_t failure = core::error_t::no_error();
                auto error = each_row(left, right, output, count, active, [&](uint64_t row) {
                    if (failure.contains_error()) {
                        return;
                    }
                    const auto lhs = static_cast<types::int128_t>(left.get_value<T>(row));
                    const auto rhs = static_cast<types::int128_t>(right.get_value<T>(row));
                    if (rhs == 0) {
                        failure = core::error_t(core::error_code_t::division_by_zero,
                                                std::pmr::string{"division by zero", output->resource()});
                        return;
                    }
                    if (multiplication_overflows(lhs, factor)) {
                        failure = core::error_t(core::error_code_t::numeric_value_out_of_range,
                                                std::pmr::string{"decimal overflow", output->resource()});
                        return;
                    }
                    const types::int128_t scaled = lhs * factor / rhs;
                    if (scaled >= limit || scaled <= -limit) {
                        failure = core::error_t(core::error_code_t::numeric_value_out_of_range,
                                                std::pmr::string{"decimal overflow", output->resource()});
                        return;
                    }
                    write<T>(output, row, static_cast<T>(scaled));
                });
                return failure.contains_error() ? failure : error;
            }
        }

        template<typename...>
        struct decimal_dispatch {
            template<typename T>
            core::error_t operator()(const vector_t& left,
                                     const vector_t& right,
                                     vector_t* output,
                                     uint8_t width,
                                     uint8_t scale,
                                     uint64_t count,
                                     const bool* active) {
                return decimal_scaled_rows<T>(left, right, output, width, scale, count, active);
            }
        };

        constexpr core::date::microseconds ONE_DAY_US =
            std::chrono::duration_cast<core::date::microseconds>(core::date::days{1});

        bool is_temporal(types::logical_type type) noexcept {
            return type == types::logical_type::DATE || type == types::logical_type::TIME ||
                   type == types::logical_type::TIME_TZ || type == types::logical_type::TIMESTAMP ||
                   type == types::logical_type::TIMESTAMP_TZ;
        }

        core::date::days
        add_interval_to_date(core::date::days date, core::date::interval_t interval, int sign) noexcept {
            auto day = core::date::pg_epoch + std::chrono::days{date.count()};
            if (interval.month.count()) {
                day = core::date::apply_months(day, (sign * interval.month).count());
            }
            day += std::chrono::days{(sign * interval.day).count()};
            return core::date::days{static_cast<core::date::days::rep>((day - core::date::pg_epoch).count())};
        }

        core::date::microseconds add_interval_to_timestamp(core::date::microseconds timestamp,
                                                           core::date::interval_t interval,
                                                           int sign) noexcept {
            auto [day_part, time_part] = core::date::split_timestamp(timestamp);
            auto day = core::date::pg_epoch + std::chrono::days{day_part.count()};
            if (interval.month.count()) {
                day = core::date::apply_months(day, (sign * interval.month).count());
            }
            day += std::chrono::days{(sign * interval.day).count()};
            return core::date::from_sys_days_us(day, time_part + sign * interval.time);
        }

        core::date::microseconds wrap_time_of_day(core::date::microseconds time) noexcept {
            auto wrapped = time % ONE_DAY_US;
            if (wrapped.count() < 0) {
                wrapped += ONE_DAY_US;
            }
            return wrapped;
        }

        // Scaling an interval applies one factor to all three components
        double numeric_at(const vector_t& vector, uint64_t row) noexcept {
            if (is_decimal(vector)) {
                // Interval scaling operates in double and rounds to microseconds, so 1-ULP loss in decimal_to_floating
                // is acceptable here (exact cast lives in decimal_cast.hpp).
                return types::decimal_to_floating<types::int128_t, double>(get_decimal_raw(vector, row),
                                                                           decimal_scale(vector));
            }
            switch (vector.type().to_physical_type()) {
                case types::physical_type::INT8:
                    return static_cast<double>(vector.get_value<int8_t>(row));
                case types::physical_type::UINT8:
                    return static_cast<double>(vector.get_value<uint8_t>(row));
                case types::physical_type::INT16:
                    return static_cast<double>(vector.get_value<int16_t>(row));
                case types::physical_type::UINT16:
                    return static_cast<double>(vector.get_value<uint16_t>(row));
                case types::physical_type::INT32:
                    return static_cast<double>(vector.get_value<int32_t>(row));
                case types::physical_type::UINT32:
                    return static_cast<double>(vector.get_value<uint32_t>(row));
                case types::physical_type::INT64:
                    return static_cast<double>(vector.get_value<int64_t>(row));
                case types::physical_type::UINT64:
                    return static_cast<double>(vector.get_value<uint64_t>(row));
                case types::physical_type::FLOAT:
                    return static_cast<double>(vector.get_value<float>(row));
                case types::physical_type::DOUBLE:
                    return vector.get_value<double>(row);
                default:
                    assert(false && "interval scaling requires a numeric factor");
                    return 0.0;
            }
        }

        // Arithmetic where at least one side is an INTERVAL, or where two temporals subtract.
        bool is_temporal_arithmetic(const vector_t& left, const vector_t& right) noexcept {
            const auto lhs = left.type().type();
            const auto rhs = right.type().type();
            return lhs == types::logical_type::INTERVAL || rhs == types::logical_type::INTERVAL ||
                   (is_temporal(lhs) && is_temporal(rhs));
        }

        // Arithmetics on temporal type requires specific combinations
        core::error_t temporal_arithmetic(operator_code code,
                                          const vector_t& left,
                                          const vector_t& right,
                                          vector_t* output,
                                          uint64_t count,
                                          const bool* active) {
            using lt = types::logical_type;
            namespace date = core::date;
            const auto lhs = left.type().type();
            const auto rhs = right.type().type();
            const bool is_add = code == operator_code::add;
            const int sign = is_add ? 1 : -1;

            if (code == operator_code::multiply || code == operator_code::divide) {
                const bool interval_left = lhs == lt::INTERVAL;
                assert((interval_left || rhs == lt::INTERVAL) && "scaling needs an interval operand");
                if (code == operator_code::divide && !interval_left) {
                    return core::error_t(
                        core::error_code_t::internal_error,
                        std::pmr::string{"temporal_arithmetic encountered unsupported type", output->resource()});
                }
                const vector_t& interval = interval_left ? left : right;
                const vector_t& factor = interval_left ? right : left;
                const bool divide = code == operator_code::divide;
                return each_row(left, right, output, count, active, [&](uint64_t row) {
                    const double scale = numeric_at(factor, row);
                    output->set_value(row, interval.get_value<date::interval_t>(row) * (divide ? 1.0 / scale : scale));
                });
            }

            if (!is_add && code != operator_code::subtract) {
                return core::error_t(
                    core::error_code_t::internal_error,
                    std::pmr::string{"temporal_arithmetic encountered unsupported type", output->resource()});
            }

            if ((lhs == lt::DATE && rhs == lt::INTERVAL) || (is_add && lhs == lt::INTERVAL && rhs == lt::DATE)) {
                const vector_t& dates = lhs == lt::DATE ? left : right;
                const vector_t& intervals = lhs == lt::DATE ? right : left;
                const int applied = lhs == lt::DATE ? sign : 1;
                return each_row(left, right, output, count, active, [&](uint64_t row) {
                    output->set_value(row,
                                      date::date_t{add_interval_to_date(dates.get_value<date::date_t>(row).value,
                                                                        intervals.get_value<date::interval_t>(row),
                                                                        applied)});
                });
            }

            const bool timestamp_left = lhs == lt::TIMESTAMP || lhs == lt::TIMESTAMP_TZ;
            const bool timestamp_right = rhs == lt::TIMESTAMP || rhs == lt::TIMESTAMP_TZ;
            if ((timestamp_left && rhs == lt::INTERVAL) || (is_add && lhs == lt::INTERVAL && timestamp_right)) {
                const vector_t& stamps = timestamp_left ? left : right;
                const vector_t& intervals = timestamp_left ? right : left;
                const int applied = timestamp_left ? sign : 1;
                return each_row(left, right, output, count, active, [&](uint64_t row) {
                    output->set_value(
                        row,
                        date::timestamp_t{add_interval_to_timestamp(stamps.get_value<date::timestamp_t>(row).value,
                                                                    intervals.get_value<date::interval_t>(row),
                                                                    applied)});
                });
            }

            if ((lhs == lt::TIME && rhs == lt::INTERVAL) || (is_add && lhs == lt::INTERVAL && rhs == lt::TIME)) {
                const vector_t& times = lhs == lt::TIME ? left : right;
                const vector_t& intervals = lhs == lt::TIME ? right : left;
                const int applied = lhs == lt::TIME ? sign : 1;
                return each_row(left, right, output, count, active, [&](uint64_t row) {
                    const auto shifted = times.get_value<date::time_t>(row).value +
                                         applied * intervals.get_value<date::interval_t>(row).time;
                    output->set_value(row, date::time_t{wrap_time_of_day(shifted)});
                });
            }

            if ((lhs == lt::TIME_TZ && rhs == lt::INTERVAL) || (is_add && lhs == lt::INTERVAL && rhs == lt::TIME_TZ)) {
                const vector_t& times = lhs == lt::TIME_TZ ? left : right;
                const vector_t& intervals = lhs == lt::TIME_TZ ? right : left;
                const int applied = lhs == lt::TIME_TZ ? sign : 1;
                return each_row(left, right, output, count, active, [&](uint64_t row) {
                    const auto zoned = times.get_value<date::timetz_t>(row);
                    const auto shifted = zoned.time + applied * intervals.get_value<date::interval_t>(row).time;
                    output->set_value(row, date::timetz_t{wrap_time_of_day(shifted), zoned.zone});
                });
            }

            if (lhs == lt::INTERVAL && rhs == lt::INTERVAL) {
                return each_row(left, right, output, count, active, [&](uint64_t row) {
                    const auto first = left.get_value<date::interval_t>(row);
                    const auto second = right.get_value<date::interval_t>(row);
                    output->set_value(row,
                                      date::interval_t{first.time + sign * second.time,
                                                       first.day + sign * second.day,
                                                       first.month + sign * second.month});
                });
            }

            if (is_add) {
                return core::error_t(
                    core::error_code_t::internal_error,
                    std::pmr::string{"temporal_arithmetic encountered unsupported type", output->resource()});
            }

            if (lhs == lt::DATE && rhs == lt::DATE) {
                return each_row(left, right, output, count, active, [&](uint64_t row) {
                    output->set_value(row,
                                      date::interval_t{date::microseconds{0},
                                                       left.get_value<date::date_t>(row).value -
                                                           right.get_value<date::date_t>(row).value,
                                                       date::months{0}});
                });
            }
            if (timestamp_left && timestamp_right) {
                return each_row(left, right, output, count, active, [&](uint64_t row) {
                    output->set_value(row,
                                      date::interval_t{left.get_value<date::timestamp_t>(row).value -
                                                           right.get_value<date::timestamp_t>(row).value,
                                                       date::days{0},
                                                       date::months{0}});
                });
            }
            if (lhs == lt::TIME && rhs == lt::TIME) {
                return each_row(left, right, output, count, active, [&](uint64_t row) {
                    output->set_value(row,
                                      date::interval_t{left.get_value<date::time_t>(row).value -
                                                           right.get_value<date::time_t>(row).value,
                                                       date::days{0},
                                                       date::months{0}});
                });
            }
            return core::error_t(
                core::error_code_t::internal_error,
                std::pmr::string{"temporal_arithmetic encountered unsupported type", output->resource()});
        }

        core::error_t struct_compare(operator_code code,
                                     const vector_t& left,
                                     const vector_t& right,
                                     vector_t* output,
                                     uint64_t count,
                                     const bool* active) {
            namespace date = core::date;
            const bool interval = left.type().type() == types::logical_type::INTERVAL;
            assert(left.type().type() == right.type().type() && "comparison operands must share a type");
            assert((interval || left.type().type() == types::logical_type::TIME_TZ) &&
                   "only INTERVAL and TIME_TZ compare as structs");
            return each_row(left, right, output, count, active, [&](uint64_t row) {
                const std::strong_ordering ordering =
                    interval ? left.get_value<date::interval_t>(row) <=> right.get_value<date::interval_t>(row)
                             : left.get_value<date::timetz_t>(row) <=> right.get_value<date::timetz_t>(row);
                switch (code) {
                    case operator_code::equal:
                        write<bool>(output, row, ordering == std::strong_ordering::equal);
                        break;
                    case operator_code::not_equal:
                        write<bool>(output, row, ordering != std::strong_ordering::equal);
                        break;
                    case operator_code::less:
                        write<bool>(output, row, ordering == std::strong_ordering::less);
                        break;
                    case operator_code::less_equal:
                        write<bool>(output, row, ordering != std::strong_ordering::greater);
                        break;
                    case operator_code::greater:
                        write<bool>(output, row, ordering == std::strong_ordering::greater);
                        break;
                    default:
                        write<bool>(output, row, ordering != std::strong_ordering::less);
                        break;
                }
            });
        }

        template<typename...>
        struct element_ordering {
            template<typename T>
            std::partial_ordering
            operator()(const vector_t& left, uint64_t left_index, const vector_t& right, uint64_t right_index) {
                const T lhs = left.get_value<T>(left_index);
                const T rhs = right.get_value<T>(right_index);
                if (equals(lhs, rhs)) {
                    return std::partial_ordering::equivalent;
                }
                return less_than(lhs, rhs) ? std::partial_ordering::less : std::partial_ordering::greater;
            }
        };

        // Lexicographic over the shared prefix, then by length.
        [[nodiscard]] std::partial_ordering compare_list_or_array_rows(const vector_t& left_vector,
                                                                       uint64_t left_row,
                                                                       const vector_t& right_vector,
                                                                       uint64_t right_row) {
            const auto left_sequence = sequence_of(left_vector, left_row);
            const auto right_sequence = sequence_of(right_vector, right_row);
            const uint64_t left_length = left_sequence.length;
            const uint64_t right_length = right_sequence.length;
            const uint64_t shared = std::min(left_length, right_length);
            for (uint64_t offset = 0; offset < shared; offset++) {
                const std::partial_ordering ordering = compare_cells(*left_sequence.child,
                                                                     left_sequence.offset + offset,
                                                                     *right_sequence.child,
                                                                     right_sequence.offset + offset);
                if (ordering != std::partial_ordering::equivalent) {
                    return ordering;
                }
            }
            if (left_length == right_length) {
                return std::partial_ordering::equivalent;
            }
            return left_length < right_length ? std::partial_ordering::less : std::partial_ordering::greater;
        }

        // Field by field, the first unequal field decides.
        [[nodiscard]] std::partial_ordering compare_struct_rows(const vector_t& left_vector,
                                                                uint64_t left_row,
                                                                const vector_t& right_vector,
                                                                uint64_t right_row) {
            const auto [left, left_index] = resolve_cell(left_vector, left_row);
            const auto [right, right_index] = resolve_cell(right_vector, right_row);
            const auto& left_fields = left->entries();
            const auto& right_fields = right->entries();
            const uint64_t shared = std::min(left_fields.size(), right_fields.size());
            for (uint64_t field = 0; field < shared; field++) {
                const std::partial_ordering ordering =
                    compare_cells(*left_fields[field], left_index, *right_fields[field], right_index);
                if (ordering != std::partial_ordering::equivalent) {
                    return ordering;
                }
            }
            if (left_fields.size() == right_fields.size()) {
                return std::partial_ordering::equivalent;
            }
            return left_fields.size() < right_fields.size() ? std::partial_ordering::less
                                                            : std::partial_ordering::greater;
        }

        using row_ordering_fn = std::partial_ordering (*)(const vector_t&, uint64_t, const vector_t&, uint64_t);

        // Whole-value comparison of a LIST, ARRAY or STRUCT: a NULL row is UNKNOWN, the rest is the total order
        // of compare_cells.
        core::error_t ordered_compare(operator_code code,
                                      const vector_t& left,
                                      const vector_t& right,
                                      vector_t* output,
                                      uint64_t count,
                                      const bool* active,
                                      row_ordering_fn order) {
            for (uint64_t row = 0; row < count; row++) {
                if (skip_row(active, row)) {
                    continue;
                }
                if (left.is_null(row) || right.is_null(row)) {
                    output->set_null(row, true);
                    continue;
                }
                const std::partial_ordering ordering = order(left, row, right, row);
                output->set_null(row, false);
                switch (code) {
                    case operator_code::equal:
                        write<bool>(output, row, ordering == std::partial_ordering::equivalent);
                        break;
                    case operator_code::not_equal:
                        write<bool>(output, row, ordering != std::partial_ordering::equivalent);
                        break;
                    case operator_code::less:
                        write<bool>(output, row, ordering == std::partial_ordering::less);
                        break;
                    case operator_code::less_equal:
                        write<bool>(output, row, ordering != std::partial_ordering::greater);
                        break;
                    case operator_code::greater:
                        write<bool>(output, row, ordering == std::partial_ordering::greater);
                        break;
                    case operator_code::greater_equal:
                        write<bool>(output, row, ordering != std::partial_ordering::less);
                        break;
                    default:
                        return core::error_t(core::error_code_t::internal_error,
                                             std::pmr::string{"ordered_compare encountered unsupported operator code",
                                                              output->resource()});
                }
            }
            return core::error_t::no_error();
        }

        template<typename...>
        struct binary_dispatch {
            template<typename T>
            core::error_t operator()(operator_code code,
                                     const vector_t& left,
                                     const vector_t& right,
                                     vector_t* output,
                                     uint64_t count,
                                     const bool* active) {
                if (is_comparison(code)) {
                    return compare_rows<T>(code, left, right, output, count, active);
                }
                if (is_bitwise(code)) {
                    return bitwise_rows<T>(code, left, right, output, count, active);
                }
                if constexpr (is_number<T>) {
                    return arithmetic_rows<T>(code, left, right, output, count, active);
                } else {
                    return core::error_t(
                        core::error_code_t::internal_error,
                        std::pmr::string{"binary operator encountered unsupported operation", output->resource()});
                }
            }
        };

        template<typename...>
        struct negate_dispatch {
            template<typename T>
            core::error_t operator()(const vector_t& operand, vector_t* output, uint64_t count) {
                if constexpr (is_number<T> && !std::is_unsigned_v<T>) {
                    for (uint64_t row = 0; row < count; row++) {
                        if (operand.is_null(row)) {
                            output->set_null(row, true);
                            continue;
                        }
                        write<T>(output, row, static_cast<T>(-operand.get_value<T>(row)));
                    }
                    return core::error_t::no_error();
                } else {
                    return core::error_t(
                        core::error_code_t::internal_error,
                        std::pmr::string{"unary operator encountered unsupported operation", output->resource()});
                }
            }
        };

        template<typename...>
        struct bit_not_dispatch {
            template<typename T>
            core::error_t operator()(const vector_t& operand, vector_t* output, uint64_t count) {
                if constexpr (is_integral_value<T>) {
                    for (uint64_t row = 0; row < count; row++) {
                        if (operand.is_null(row)) {
                            output->set_null(row, true);
                            continue;
                        }
                        write<T>(output, row, static_cast<T>(~operand.get_value<T>(row)));
                    }
                    return core::error_t::no_error();
                } else {
                    return core::error_t(
                        core::error_code_t::internal_error,
                        std::pmr::string{"unary operator encountered unsupported operation", output->resource()});
                }
            }
        };

        core::error_t negate_interval(const vector_t& operand, vector_t* output, uint64_t count) {
            for (uint64_t row = 0; row < count; row++) {
                if (operand.is_null(row)) {
                    output->set_null(row, true);
                    continue;
                }
                output->set_null(row, false);
                const auto interval = operand.get_value<core::date::interval_t>(row);
                output->set_value(row, core::date::interval_t{-interval.time, -interval.day, -interval.month});
            }
            return core::error_t::no_error();
        }
    } // namespace

    std::partial_ordering
    compare_cells(const vector_t& left, uint64_t left_row, const vector_t& right, uint64_t right_row) {
        // A NULL sorts after every value, and two NULLs are equivalent. That is what makes the
        // order total, so `=` and `<` over a list holding a NULL still answer true or false
        // rather than UNKNOWN.
        const bool left_null = left.is_null(left_row);
        const bool right_null = right.is_null(right_row);
        if (left_null || right_null) {
            if (left_null && right_null) {
                return std::partial_ordering::equivalent;
            }
            return left_null ? std::partial_ordering::greater : std::partial_ordering::less;
        }
        const auto physical = left.type().to_physical_type();
        if (physical == types::physical_type::ARRAY || physical == types::physical_type::LIST) {
            return compare_list_or_array_rows(left, left_row, right, right_row);
        }
        if (left.type().type() == types::logical_type::STRUCT) {
            return compare_struct_rows(left, left_row, right, right_row);
        }
        if (left.type().type() == types::logical_type::INTERVAL) {
            return left.get_value<core::date::interval_t>(left_row) <=>
                   right.get_value<core::date::interval_t>(right_row);
        }
        if (left.type().type() == types::logical_type::TIME_TZ) {
            return left.get_value<core::date::timetz_t>(left_row) <=> right.get_value<core::date::timetz_t>(right_row);
        }
        return types::simple_physical_type_switch<element_ordering>(physical, left, left_row, right, right_row);
    }

    bool is_comparison(operator_code code) noexcept {
        switch (code) {
            case operator_code::equal:
            case operator_code::not_equal:
            case operator_code::less:
            case operator_code::less_equal:
            case operator_code::greater:
            case operator_code::greater_equal:
                return true;
            default:
                return false;
        }
    }

    core::error_t apply_binary(operator_code code,
                               const vector_t& left,
                               const vector_t& right,
                               vector_t* output,
                               const graph_execution_context& context,
                               uint64_t count,
                               const bool* active_rows) {
        if (code == operator_code::logical_and || code == operator_code::logical_or) {
            return logical_rows(code, left, right, output, count, active_rows);
        }
        if (code == operator_code::strict_equal) {
            if (auto error = apply_binary(operator_code::equal, left, right, output, context, count, active_rows);
                error.contains_error()) {
                return error;
            }
            for (uint64_t row = 0; row < count; row++) {
                const bool left_null = left.is_null(row);
                const bool right_null = right.is_null(row);
                if (left_null || right_null) {
                    output->set_null(row, false);
                    write<bool>(output, row, left_null && right_null);
                }
            }
            return core::error_t::no_error();
        }
        // Two untyped NULLs have no common type to be cast to, so nothing reads their (absent) values.
        if (left.type().type() == types::logical_type::NA && right.type().type() == types::logical_type::NA) {
            for (uint64_t row = 0; row < count; row++) {
                if (!skip_row(active_rows, row)) {
                    output->set_null(row, true);
                }
            }
            return core::error_t::no_error();
        }
        // Special cases
        if (is_comparison(code)) {
            if (left.type().to_physical_type() == types::physical_type::STRUCT) {
                switch (left.type().type()) {
                    case types::logical_type::INTERVAL:
                    case types::logical_type::TIME_TZ:
                        return struct_compare(code, left, right, output, count, active_rows);
                    case types::logical_type::STRUCT:
                        return ordered_compare(code, left, right, output, count, active_rows, compare_struct_rows);
                    default:
                        return core::error_t(
                            core::error_code_t::internal_error,
                            std::pmr::string{"comparison is not defined for this row-shaped type", output->resource()});
                }
            }
            const auto physical = left.type().to_physical_type();
            if (physical == types::physical_type::ARRAY || physical == types::physical_type::LIST) {
                return ordered_compare(code, left, right, output, count, active_rows, compare_list_or_array_rows);
            }
        } else if (is_temporal_arithmetic(left, right)) {
            return temporal_arithmetic(code, left, right, output, count, active_rows);
        }
        if (is_decimal(left) && code == operator_code::multiply) {
            if (!is_decimal(right) || !is_decimal(*output) ||
                decimal_scale(*output) != uint16_t{decimal_scale(left)} + decimal_scale(right)) {
                return core::error_t(core::error_code_t::internal_error,
                                     std::pmr::string{"decimal multiply result must carry the sum of operand scales",
                                                      output->resource()});
            }
            return decimal_multiply_rows(left, right, output, count, active_rows);
        }
        // If casts were applied correctly, left and right should be the same
        if (left.type().to_physical_type() != right.type().to_physical_type()) {
            return core::error_t(
                core::error_code_t::internal_error,
                std::pmr::string{"operator operands must be pre-cast to a common type", output->resource()});
        }
        if (is_decimal(left) && code == operator_code::divide) {
            if (!is_decimal(right) || !is_decimal(*output) || decimal_scale(left) != decimal_scale(right) ||
                decimal_scale(left) != decimal_scale(*output)) {
                return core::error_t(
                    core::error_code_t::internal_error,
                    std::pmr::string{"decimal operands and result must share a scale", output->resource()});
            }
            return types::simple_physical_type_switch<decimal_dispatch>(left.type().to_physical_type(),
                                                                        left,
                                                                        right,
                                                                        output,
                                                                        decimal_width(*output),
                                                                        decimal_scale(left),
                                                                        count,
                                                                        active_rows);
        }
        return types::simple_physical_type_switch<binary_dispatch>(left.type().to_physical_type(),
                                                                   code,
                                                                   left,
                                                                   right,
                                                                   output,
                                                                   count,
                                                                   active_rows);
    }

    core::error_t apply_unary(operator_code code,
                              const vector_t& operand,
                              vector_t* output,
                              const graph_execution_context&,
                              uint64_t count) {
        if (operand.type().type() == types::logical_type::NA && code != operator_code::is_null &&
            code != operator_code::is_not_null) {
            return core::error_t::no_error();
        }
        switch (code) {
            case operator_code::is_null:
                for (uint64_t row = 0; row < count; row++) {
                    write<bool>(output, row, operand.is_null(row));
                }
                return core::error_t::no_error();
            case operator_code::is_not_null:
                for (uint64_t row = 0; row < count; row++) {
                    write<bool>(output, row, !operand.is_null(row));
                }
                return core::error_t::no_error();
            case operator_code::logical_not:
                if (operand.type().to_physical_type() != types::physical_type::BOOL) {
                    return core::error_t(
                        core::error_code_t::internal_error,
                        std::pmr::string{"unary operator encountered unsupported type", output->resource()});
                }
                for (uint64_t row = 0; row < count; row++) {
                    if (operand.is_null(row)) {
                        output->set_null(row, true);
                        continue;
                    }
                    write<bool>(output, row, !operand.get_value<bool>(row));
                }
                return core::error_t::no_error();
            case operator_code::negate:
                if (operand.type().type() == types::logical_type::INTERVAL) {
                    return negate_interval(operand, output, count);
                }
                return types::simple_physical_type_switch<negate_dispatch>(operand.type().to_physical_type(),
                                                                           operand,
                                                                           output,
                                                                           count);
            case operator_code::bit_not:
                return types::simple_physical_type_switch<bit_not_dispatch>(operand.type().to_physical_type(),
                                                                            operand,
                                                                            output,
                                                                            count);
            default:
                return core::error_t(
                    core::error_code_t::internal_error,
                    std::pmr::string{"unary operator encountered unsupported operation", output->resource()});
        }
    }
} // namespace components::vector::operations