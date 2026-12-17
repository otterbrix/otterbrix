#pragma once

#include <components/casts/cast_function.hpp>
#include <components/casts/kernels/numeric_convert.hpp>
#include <components/types/operations_helper.hpp>

#include <charconv>
#include <cmath>
#include <limits>
#include <optional>
#include <string_view>

namespace components::casts::kernels {
    namespace detail {

        [[nodiscard]] inline types::int128_t map_decimal_special(types::physical_type source,
                                                                 types::physical_type destination,
                                                                 types::int128_t raw) noexcept {
            if (raw >= types::decimal_special::positive_infinity(source)) {
                return types::decimal_special::positive_infinity(destination);
            }
            if (raw == types::decimal_special::negative_infinity(source)) {
                return types::decimal_special::negative_infinity(destination);
            }
            return types::decimal_special::not_a_number(destination);
        }

        template<typename Source>
        [[nodiscard]] inline bool integer_within_decimal_magnitude(Source value,
                                                                   types::int128_t magnitude_exclusive) noexcept {
            if constexpr (std::numeric_limits<Source>::is_signed) {
                types::int128_t widened = static_cast<types::int128_t>(value);
                return widened > -magnitude_exclusive && widened < magnitude_exclusive;
            } else {
                return detail::numeric_convert<types::uint128_t>(value) <
                       detail::numeric_convert<types::uint128_t>(magnitude_exclusive);
            }
        }

        [[nodiscard]] inline std::string_view
        format_decimal(types::int128_t raw, uint8_t scale, char (&buf)[64]) noexcept {
            if (raw == 0) {
                buf[0] = '0';
                return {buf, 1};
            }
            char* dst = buf;
            absl::uint128 mag = static_cast<absl::uint128>(raw);
            if (raw < 0) {
                *dst++ = '-';
                mag = absl::uint128{0} - mag;
            }
            char digits[40];
            size_t count = 0;
            while (mag > 0) {
                digits[count++] = static_cast<char>('0' + static_cast<uint32_t>(mag % 10));
                mag /= 10;
            }
            if (scale == 0) {
                for (size_t i = count; i > 0; --i) {
                    *dst++ = digits[i - 1];
                }
            } else if (count <= scale) {
                *dst++ = '0';
                *dst++ = '.';
                for (size_t i = 0; i < scale - count; ++i) {
                    *dst++ = '0';
                }
                for (size_t i = count; i > 0; --i) {
                    *dst++ = digits[i - 1];
                }
            } else {
                const size_t int_digits = count - scale;
                for (size_t i = 0; i < int_digits; ++i) {
                    *dst++ = digits[count - 1 - i];
                }
                *dst++ = '.';
                for (size_t i = int_digits; i < count; ++i) {
                    *dst++ = digits[count - 1 - i];
                }
            }
            return {buf, static_cast<size_t>(dst - buf)};
        }
    } // namespace detail

    template<typename Target>
    core::error_t decimal_to_floating_cast(const vector::vector_t& source,
                                           vector::vector_t* result,
                                           const graph_execution_context&,
                                           uint64_t count) noexcept {
        types::physical_type physical = source.type().to_physical_type();
        const auto* source_decimal = source.type().extension_as<types::decimal_logical_type_extension>();
        const uint8_t width = source_decimal->width();
        const uint8_t scale = source_decimal->scale();
        // When both the unscaled integer (<= 15 digits) and 10^scale (scale <= 22) are exact in IEEE-754 double,
        // a single division produces the correctly rounded double without formatting.
        const bool exact_double_division = std::is_same_v<Target, double> && width <= 15 && scale <= 22;
        char buf[64];
        for (uint64_t row = 0; row < count; ++row) {
            if (source.is_null(row)) {
                result->set_null(row, true);
                continue;
            }
            types::int128_t raw = vector::get_decimal_raw(source, row);
            Target out;
            if (types::decimal_special::is_special(physical, raw)) {
                if (raw >= types::decimal_special::positive_infinity(physical)) {
                    out = std::numeric_limits<Target>::infinity();
                } else if (raw == types::decimal_special::negative_infinity(physical)) {
                    out = -std::numeric_limits<Target>::infinity();
                } else {
                    out = std::numeric_limits<Target>::quiet_NaN();
                }
            } else if (exact_double_division) {
                out = static_cast<Target>(static_cast<double>(raw) / types::DOUBLE_POWERS_OF_TEN[scale]);
            } else {
                const std::string_view spelled = detail::format_decimal(raw, scale, buf);
                const char* begin = spelled.data();
                const char* end = begin + spelled.size();
                const auto parsed = std::from_chars(begin, end, out);
                if (parsed.ec == std::errc::result_out_of_range) {
                    out = spelled.front() == '-' ? -std::numeric_limits<Target>::infinity()
                                                 : std::numeric_limits<Target>::infinity();
                } else if (parsed.ec != std::errc{} || parsed.ptr != end) {
                    out = static_cast<Target>(0);
                }
            }
            result->set_value(row, out);
        }
        return core::error_t::no_error();
    }

    template<typename Source>
    core::error_t floating_to_decimal_cast(const vector::vector_t& source,
                                           vector::vector_t* result,
                                           const graph_execution_context&,
                                           uint64_t count) noexcept {
        types::physical_type physical = result->type().to_physical_type();
        const auto* extension = result->type().extension_as<types::decimal_logical_type_extension>();
        uint8_t scale = extension->scale();
        uint8_t width = extension->width();
        for (uint64_t row = 0; row < count; ++row) {
            if (source.is_null(row)) {
                result->set_null(row, true);
                continue;
            }
            Source value = source.get_value<Source>(row);
            if (std::isnan(value)) {
                vector::set_decimal_raw(result, row, types::decimal_special::not_a_number(physical));
                continue;
            }
            if (std::isinf(value)) {
                vector::set_decimal_raw(result,
                                          row,
                                          std::signbit(value) ? types::decimal_special::negative_infinity(physical)
                                                              : types::decimal_special::positive_infinity(physical));
                continue;
            }
            double scaled = std::round(static_cast<double>(value) * types::DOUBLE_POWERS_OF_TEN[scale]);
            if (scaled >= types::DOUBLE_POWERS_OF_TEN[width] || scaled <= -types::DOUBLE_POWERS_OF_TEN[width]) {
                return core::error_t{core::error_code_t::numeric_value_out_of_range,
                                     std::pmr::string{"out of range", result->resource()}};
            }
            vector::set_decimal_raw(result, row, static_cast<types::int128_t>(scaled));
        }
        return core::error_t::no_error();
    }

    template<typename Source>
    void floating_to_decimal_try_cast(const vector::vector_t& source,
                                      vector::vector_t* result,
                                      const graph_execution_context&,
                                      uint64_t count) noexcept {
        types::physical_type physical = result->type().to_physical_type();
        const auto* extension = result->type().extension_as<types::decimal_logical_type_extension>();
        uint8_t scale = extension->scale();
        uint8_t width = extension->width();
        for (uint64_t row = 0; row < count; ++row) {
            if (source.is_null(row)) {
                result->set_null(row, true);
                continue;
            }
            Source value = source.get_value<Source>(row);
            if (std::isnan(value)) {
                vector::set_decimal_raw(result, row, types::decimal_special::not_a_number(physical));
                continue;
            }
            if (std::isinf(value)) {
                vector::set_decimal_raw(result,
                                          row,
                                          std::signbit(value) ? types::decimal_special::negative_infinity(physical)
                                                              : types::decimal_special::positive_infinity(physical));
                continue;
            }
            double scaled = std::round(static_cast<double>(value) * types::DOUBLE_POWERS_OF_TEN[scale]);
            if (scaled >= types::DOUBLE_POWERS_OF_TEN[width] || scaled <= -types::DOUBLE_POWERS_OF_TEN[width]) {
                result->set_null(row, true);
                continue;
            }
            vector::set_decimal_raw(result, row, static_cast<types::int128_t>(scaled));
        }
    }

    template<typename Target>
    core::error_t decimal_to_integer_cast(const vector::vector_t& source,
                                          vector::vector_t* result,
                                          const graph_execution_context&,
                                          uint64_t count) noexcept {
        types::physical_type physical = source.type().to_physical_type();
        uint8_t scale = source.type().extension_as<types::decimal_logical_type_extension>()->scale();
        for (uint64_t row = 0; row < count; ++row) {
            if (source.is_null(row)) {
                result->set_null(row, true);
                continue;
            }
            types::int128_t raw = vector::get_decimal_raw(source, row);
            if (types::decimal_special::is_special(physical, raw)) {
                return core::error_t{core::error_code_t::numeric_value_out_of_range,
                                     std::pmr::string{"out of range", result->resource()}};
            }
            std::optional<Target> value = types::decimal_to_numeric<types::int128_t, Target>(raw, scale);
            if (!value.has_value()) {
                return core::error_t{core::error_code_t::numeric_value_out_of_range,
                                     std::pmr::string{"out of range", result->resource()}};
            }
            result->set_value(row, *value);
        }
        return core::error_t::no_error();
    }

    template<typename Target>
    void decimal_to_integer_try_cast(const vector::vector_t& source,
                                     vector::vector_t* result,
                                     const graph_execution_context&,
                                     uint64_t count) noexcept {
        types::physical_type physical = source.type().to_physical_type();
        uint8_t scale = source.type().extension_as<types::decimal_logical_type_extension>()->scale();
        for (uint64_t row = 0; row < count; ++row) {
            if (source.is_null(row)) {
                result->set_null(row, true);
                continue;
            }
            types::int128_t raw = vector::get_decimal_raw(source, row);
            if (types::decimal_special::is_special(physical, raw)) {
                result->set_null(row, true);
                continue;
            }
            std::optional<Target> value = types::decimal_to_numeric<types::int128_t, Target>(raw, scale);
            if (!value.has_value()) {
                result->set_null(row, true);
                continue;
            }
            result->set_value(row, *value);
        }
    }

    // Scale-independent: a decimal is zero iff its raw value is, so nothing is divided out.
    inline core::error_t decimal_to_bool_cast(const vector::vector_t& source,
                                              vector::vector_t* result,
                                              const graph_execution_context&,
                                              uint64_t count) noexcept {
        types::physical_type physical = source.type().to_physical_type();
        for (uint64_t row = 0; row < count; ++row) {
            if (source.is_null(row)) {
                result->set_null(row, true);
                continue;
            }
            types::int128_t raw = vector::get_decimal_raw(source, row);
            if (types::decimal_special::is_special(physical, raw)) {
                return core::error_t{core::error_code_t::numeric_value_out_of_range,
                                     std::pmr::string{"out of range", result->resource()}};
            }
            result->set_value(row, raw != 0);
        }
        return core::error_t::no_error();
    }

    inline void decimal_to_bool_try_cast(const vector::vector_t& source,
                                         vector::vector_t* result,
                                         const graph_execution_context&,
                                         uint64_t count) noexcept {
        types::physical_type physical = source.type().to_physical_type();
        for (uint64_t row = 0; row < count; ++row) {
            if (source.is_null(row)) {
                result->set_null(row, true);
                continue;
            }
            types::int128_t raw = vector::get_decimal_raw(source, row);
            if (types::decimal_special::is_special(physical, raw)) {
                result->set_null(row, true);
                continue;
            }
            result->set_value(row, raw != 0);
        }
    }

    template<typename Source>
    core::error_t integer_to_decimal_cast(const vector::vector_t& source,
                                          vector::vector_t* result,
                                          const graph_execution_context&,
                                          uint64_t count) noexcept {
        const auto* extension = result->type().extension_as<types::decimal_logical_type_extension>();
        uint8_t scale = extension->scale();
        uint8_t width = extension->width();
        types::int128_t magnitude_exclusive = types::POWERS_OF_TEN[width - scale];
        for (uint64_t row = 0; row < count; ++row) {
            if (source.is_null(row)) {
                result->set_null(row, true);
                continue;
            }
            Source value = source.get_value<Source>(row);
            if (!detail::integer_within_decimal_magnitude(value, magnitude_exclusive)) {
                return core::error_t{core::error_code_t::numeric_value_out_of_range,
                                     std::pmr::string{"out of range", result->resource()}};
            }
            vector::set_decimal_raw(result,
                                      row,
                                      detail::numeric_convert<types::int128_t>(value) * types::POWERS_OF_TEN[scale]);
        }
        return core::error_t::no_error();
    }

    template<typename Source>
    void integer_to_decimal_try_cast(const vector::vector_t& source,
                                     vector::vector_t* result,
                                     const graph_execution_context&,
                                     uint64_t count) noexcept {
        const auto* extension = result->type().extension_as<types::decimal_logical_type_extension>();
        uint8_t scale = extension->scale();
        uint8_t width = extension->width();
        types::int128_t magnitude_exclusive = types::POWERS_OF_TEN[width - scale];
        for (uint64_t row = 0; row < count; ++row) {
            if (source.is_null(row)) {
                result->set_null(row, true);
                continue;
            }
            Source value = source.get_value<Source>(row);
            if (!detail::integer_within_decimal_magnitude(value, magnitude_exclusive)) {
                result->set_null(row, true);
                continue;
            }
            vector::set_decimal_raw(result,
                                      row,
                                      detail::numeric_convert<types::int128_t>(value) * types::POWERS_OF_TEN[scale]);
        }
    }

    inline core::error_t decimal_to_decimal_cast(const vector::vector_t& source,
                                                 vector::vector_t* result,
                                                 const graph_execution_context&,
                                                 uint64_t count) noexcept {
        types::physical_type source_physical = source.type().to_physical_type();
        types::physical_type result_physical = result->type().to_physical_type();
        uint8_t source_scale = source.type().extension_as<types::decimal_logical_type_extension>()->scale();
        const auto* result_extension = result->type().extension_as<types::decimal_logical_type_extension>();
        uint8_t result_scale = result_extension->scale();
        uint8_t result_width = result_extension->width();
        for (uint64_t row = 0; row < count; ++row) {
            if (source.is_null(row)) {
                result->set_null(row, true);
                continue;
            }
            types::int128_t raw = vector::get_decimal_raw(source, row);
            if (types::decimal_special::is_special(source_physical, raw)) {
                vector::set_decimal_raw(result,
                                          row,
                                          detail::map_decimal_special(source_physical, result_physical, raw));
                continue;
            }
            auto out = types::rescale_decimal(raw, source_scale, result_scale, result_width);
            if (!out.has_value()) {
                return core::error_t{core::error_code_t::numeric_value_out_of_range,
                                     std::pmr::string{"out of range", result->resource()}};
            }
            vector::set_decimal_raw(result, row, out.value());
        }
        return core::error_t::no_error();
    }

    inline void decimal_to_decimal_try_cast(const vector::vector_t& source,
                                            vector::vector_t* result,
                                            const graph_execution_context&,
                                            uint64_t count) noexcept {
        types::physical_type source_physical = source.type().to_physical_type();
        types::physical_type result_physical = result->type().to_physical_type();
        uint8_t source_scale = source.type().extension_as<types::decimal_logical_type_extension>()->scale();
        const auto* result_extension = result->type().extension_as<types::decimal_logical_type_extension>();
        uint8_t result_scale = result_extension->scale();
        uint8_t result_width = result_extension->width();
        for (uint64_t row = 0; row < count; ++row) {
            if (source.is_null(row)) {
                result->set_null(row, true);
                continue;
            }
            types::int128_t raw = vector::get_decimal_raw(source, row);
            if (types::decimal_special::is_special(source_physical, raw)) {
                vector::set_decimal_raw(result,
                                          row,
                                          detail::map_decimal_special(source_physical, result_physical, raw));
                continue;
            }
            auto out = types::rescale_decimal(raw, source_scale, result_scale, result_width);
            if (!out.has_value()) {
                result->set_null(row, true);
                continue;
            }
            vector::set_decimal_raw(result, row, out.value());
        }
    }
} // namespace components::casts::kernels
