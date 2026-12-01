#include "../function.hpp"

#include <cassert>

#include <components/types/operations_helper.hpp>
#include <components/vector/vector_operations.hpp>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <numbers>
#include <numeric>
#include <random>
#include <string_view>
#include <type_traits>

using namespace components::compute;
using namespace components::types;
using namespace components::vector;

namespace {

    template<typename T>
    void absolute_into(const vector_t& input, vector_t& output, uint64_t count, bool all_valid) {
        const auto* src = input.data<T>();
        auto* dst = output.data<T>();
        for (uint64_t row = 0; row < count; row++) {
            if (!all_valid && input.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            const auto value = src[row];
            dst[row] = value < T{0} ? static_cast<T>(-value) : value;
        }
    }

    core::error_t absolute_decimal_into(const vector_t& input,
                                        vector_t& output,
                                        uint64_t count,
                                        bool all_valid,
                                        exec_context_t& ctx) {
        const auto* extension = input.type().extension_as<decimal_logical_type_extension>();
        switch (extension->stored_as()) {
            case physical_type::INT16:
                absolute_into<int16_t>(input, output, count, all_valid);
                return core::error_t::no_error();
            case physical_type::INT32:
                absolute_into<int32_t>(input, output, count, all_valid);
                return core::error_t::no_error();
            case physical_type::INT64:
                absolute_into<int64_t>(input, output, count, all_valid);
                return core::error_t::no_error();
            case physical_type::INT128:
                absolute_into<int128_t>(input, output, count, all_valid);
                return core::error_t::no_error();
            default:
                return core::error_t(core::error_code_t::internal_error,
                                     std::pmr::string{"abs: unsupported decimal storage width", ctx.resource()});
        }
    }

    core::error_t vector_abs(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto& exec_ctx = ctx.exec_context();
        const auto& input = inputs.data.front();
        const uint64_t count = inputs.size();

        // For NULL input result will be all NULLs
        if (input.type().type() == logical_type::NA) {
            return core::error_t::no_error();
        }
        const bool all_valid = all_inputs_valid(inputs);

        switch (input.type().type()) {
            case logical_type::TINYINT:
                absolute_into<int8_t>(input, output, count, all_valid);
                break;
            case logical_type::SMALLINT:
                absolute_into<int16_t>(input, output, count, all_valid);
                break;
            case logical_type::INTEGER:
                absolute_into<int32_t>(input, output, count, all_valid);
                break;
            case logical_type::BIGINT:
                absolute_into<int64_t>(input, output, count, all_valid);
                break;
            case logical_type::HUGEINT:
                absolute_into<int128_t>(input, output, count, all_valid);
                break;
            case logical_type::FLOAT:
                absolute_into<float>(input, output, count, all_valid);
                break;
            case logical_type::DOUBLE:
                absolute_into<double>(input, output, count, all_valid);
                break;
            case logical_type::DECIMAL:
                return absolute_decimal_into(input, output, count, all_valid, exec_ctx);
            case logical_type::UTINYINT:
            case logical_type::USMALLINT:
            case logical_type::UINTEGER:
            case logical_type::UBIGINT:
            case logical_type::UHUGEINT:
                vector_ops::copy(input, output, count, 0, 0);
                break;
            default:
                return core::error_t(core::error_code_t::internal_error,
                                     std::pmr::string{"abs is not defined for this type", exec_ctx.resource()});
        }
        return core::error_t::no_error();
    }

    // Defined for unsigned types, to prevent unnecessary casts, but is a no-op
    std::pmr::vector<complex_logical_type> absolute_parameters(std::pmr::memory_resource* resource) {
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
                          logical_type::DECIMAL}) {
            types.emplace_back(type);
        }
        return types;
    }

    core::error_t vector_pow(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& base = inputs.data[0];
        const auto& exponent = inputs.data[1];
        const auto* base_data = base.data<double>();
        const auto* exponent_data = exponent.data<double>();
        auto* dst = output.data<double>();
        const bool all_valid = all_inputs_valid(inputs);
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && row_contains_null(inputs, row)) {
                output.set_null(row, true);
                continue;
            }
            dst[row] = std::pow(base_data[row], exponent_data[row]);
        }
        return core::error_t::no_error();
    }

    core::error_t vector_sqrt(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& input = inputs.data.front();
        const auto* src = input.data<double>();
        auto* dst = output.data<double>();
        const bool all_valid = all_inputs_valid(inputs);
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && input.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            dst[row] = std::sqrt(src[row]);
        }
        return core::error_t::no_error();
    }

    core::error_t vector_cbrt(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& input = inputs.data.front();
        const auto* src = input.data<double>();
        auto* dst = output.data<double>();
        const bool all_valid = all_inputs_valid(inputs);
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && input.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            dst[row] = std::cbrt(src[row]);
        }
        return core::error_t::no_error();
    }

    // 20! is the largest factorial representable in int64
    constexpr int64_t max_factorial_argument = 20;

    core::error_t vector_factorial(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto& input = inputs.data.front();
        const auto* src = input.data<int64_t>();
        auto* dst = output.data<int64_t>();
        const bool all_valid = all_inputs_valid(inputs);
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && input.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            const auto argument = src[row];
            if (argument < 0) {
                return core::error_t(core::error_code_t::numeric_value_out_of_range,
                                     std::pmr::string{"factorial of a negative number is undefined", resource});
            }
            if (argument > max_factorial_argument) {
                return core::error_t(core::error_code_t::numeric_value_out_of_range,
                                     std::pmr::string{"factorial argument is too large for bigint", resource});
            }
            int64_t result = 1;
            for (int64_t factor = 2; factor <= argument; factor++) {
                result *= factor;
            }
            dst[row] = result;
        }
        return core::error_t::no_error();
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_fixed_type_func(std::pmr::memory_resource* resource,
                                                                            const std::string& name,
                                                                            const std::string& short_doc,
                                                                            const std::string& full_doc,
                                                                            logical_type type,
                                                                            size_t num_args,
                                                                            vector_exec_fn kernel) {
        function_doc doc{resource, short_doc, full_doc, {"arg"}, false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      name,
                                                                      arity::fixed_num(num_args),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::immutable);

        std::pmr::vector<parameter_type> parameters(resource);
        for (size_t i = 0; i < num_args; i++) {
            parameters.push_back(parameter_type::exact(complex_logical_type{type}));
        }
        kernel_signature_t sig(function_type_t::vector,
                               std::move(parameters),
                               {output_type::fixed(complex_logical_type{type})});
        // Bound, not (void)-cast, which is banned: add_kernel only refuses on a full slot
        // table or an arity mismatch, both compile-time constants at this registration site, so
        // the assert states a file invariant rather than screening runtime input.
        [[maybe_unused]] const auto added = fn->add_kernel(resource, vector_kernel(std::move(sig), kernel));
        assert(!added.contains_error() && "vector kernel must fit the declared slots and arity");

        return fn;
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_abs_func(std::pmr::memory_resource* resource,
                                                                     const std::string& name,
                                                                     const std::string& short_doc,
                                                                     const std::string& full_doc) {
        function_doc doc{resource, short_doc, full_doc, {"arg"}, false};

        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      name,
                                                                      arity::unary(),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::immutable);

        kernel_signature_t sig(function_type_t::vector,
                               {parameter_type::variable(0, absolute_parameters(resource))},
                               {output_type::same_type_at(0)});
        vector_kernel k(std::move(sig), vector_abs);
        [[maybe_unused]] const auto added_k = fn->add_kernel(resource, std::move(k));
        assert(!added_k.contains_error() && "vector kernel must fit the declared slots and arity");

        return fn;
    }

    // Calls `apply` for every row of no NULL argument; the other rows answer NULL.
    template<typename Apply>
    core::error_t for_each_strict(const data_chunk_t& inputs, vector_t& output, Apply&& apply) {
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

    template<typename T>
    inline constexpr bool is_unsigned_integer = std::is_same_v<T, uint128_t> || std::is_unsigned_v<T>;

    template<typename T>
    using wide_integer_t = std::conditional_t<is_unsigned_integer<T>, uint128_t, int128_t>;

    template<typename T>
    wide_integer_t<T> widened(T value) noexcept {
        if constexpr (std::is_same_v<T, wide_integer_t<T>>) {
            return value;
        } else if constexpr (is_unsigned_integer<T>) {
            return uint128_t{static_cast<uint64_t>(value)};
        } else {
            return int128_t{static_cast<int64_t>(value)};
        }
    }

    // To the last bit, unlike core::is_equals.
    template<typename T>
    bool same_number(T left, T right) noexcept {
        return left <= right && left >= right;
    }

    // Calls apply.operator()<T>() with the T an integer column of `type` holds.
    template<typename Apply>
    core::error_t with_integer(std::pmr::memory_resource* resource, logical_type type, Apply&& apply) {
        switch (type) {
            case logical_type::TINYINT:
                return apply.template operator()<int8_t>();
            case logical_type::SMALLINT:
                return apply.template operator()<int16_t>();
            case logical_type::INTEGER:
                return apply.template operator()<int32_t>();
            case logical_type::BIGINT:
                return apply.template operator()<int64_t>();
            case logical_type::HUGEINT:
                return apply.template operator()<int128_t>();
            case logical_type::UTINYINT:
                return apply.template operator()<uint8_t>();
            case logical_type::USMALLINT:
                return apply.template operator()<uint16_t>();
            case logical_type::UINTEGER:
                return apply.template operator()<uint32_t>();
            case logical_type::UBIGINT:
                return apply.template operator()<uint64_t>();
            case logical_type::UHUGEINT:
                return apply.template operator()<uint128_t>();
            default:
                return core::error_t(core::error_code_t::internal_error,
                                     std::pmr::string{"the function is not defined for this type", resource});
        }
    }

    // Calls apply.operator()<T>() with the T a DECIMAL column stores.
    template<typename Apply>
    core::error_t with_decimal_storage(std::pmr::memory_resource* resource, physical_type stored_as, Apply&& apply) {
        switch (stored_as) {
            case physical_type::INT16:
                return apply.template operator()<int16_t>();
            case physical_type::INT32:
                return apply.template operator()<int32_t>();
            case physical_type::INT64:
                return apply.template operator()<int64_t>();
            case physical_type::INT128:
                return apply.template operator()<int128_t>();
            default:
                return core::error_t(core::error_code_t::internal_error,
                                     std::pmr::string{"unsupported decimal storage width", resource});
        }
    }

    // The type of the arguments that are no NULL.
    core::result_wrapper_t<complex_logical_type>
    same_as_arguments(std::pmr::memory_resource*, const std::pmr::vector<complex_logical_type>& inputs) {
        for (const auto& input : inputs) {
            if (input.type() != logical_type::NA) {
                return input;
            }
        }
        return complex_logical_type{logical_type::NA};
    }

    // A DECIMAL(p, s) rounds to a whole number, of one digit more when it can carry; another type keeps itself.
    core::result_wrapper_t<complex_logical_type> rounded_type(std::pmr::memory_resource* resource,
                                                              const std::pmr::vector<complex_logical_type>& inputs) {
        const auto& input = inputs.front();
        if (input.type() != logical_type::DECIMAL) {
            return input;
        }
        const auto* decimal = input.extension_as<decimal_logical_type_extension>();
        if (decimal->scale() == 0) {
            return input;
        }
        return complex_logical_type::create_decimal(resource,
                                                    static_cast<uint8_t>(decimal->width() - decimal->scale() + 1),
                                                    0);
    }

    // A DECIMAL(p, s) keeps its scale and takes one digit more to carry into; another type keeps itself.
    core::result_wrapper_t<complex_logical_type>
    rounded_to_digits_type(std::pmr::memory_resource* resource, const std::pmr::vector<complex_logical_type>& inputs) {
        const auto& input = inputs.front();
        if (input.type() != logical_type::DECIMAL) {
            return input;
        }
        const auto* decimal = input.extension_as<decimal_logical_type_extension>();
        const auto width = std::min<int>(decimal->width() + 1, DECIMAL_MAX_WIDTH);
        return complex_logical_type::create_decimal(resource, static_cast<uint8_t>(width), decimal->scale());
    }

    core::result_wrapper_t<complex_logical_type> sign_type(std::pmr::memory_resource* resource,
                                                           const std::pmr::vector<complex_logical_type>& inputs) {
        if (inputs.front().type() == logical_type::DECIMAL) {
            return complex_logical_type::create_decimal(resource, 1, 0);
        }
        return inputs.front();
    }

    enum class rounding_t
    {
        ceil,
        floor,
        round,
        trunc
    };

    // Halves round away from zero.
    template<rounding_t mode>
    double round_floating(double value) noexcept {
        if constexpr (mode == rounding_t::ceil) {
            return std::ceil(value);
        } else if constexpr (mode == rounding_t::floor) {
            return std::floor(value);
        } else if constexpr (mode == rounding_t::round) {
            return std::round(value);
        } else {
            return std::trunc(value);
        }
    }

    // `value` rounded to a multiple of `power`; false when that is out of the range of Wide.
    template<rounding_t mode, typename Wide>
    bool round_to_multiple(Wide value, Wide power, Wide* rounded) noexcept {
        const Wide remainder = value % power;
        *rounded = value - remainder;
        if (remainder == Wide{0}) {
            return true;
        }
        bool negative = false;
        Wide magnitude = remainder;
        if constexpr (!is_unsigned_integer<Wide>) {
            negative = remainder < Wide{0};
            magnitude = negative ? -remainder : remainder;
        }
        bool away = false;
        if constexpr (mode == rounding_t::round) {
            away = magnitude >= power - magnitude;
        } else if constexpr (mode == rounding_t::ceil) {
            away = !negative;
        } else if constexpr (mode == rounding_t::floor) {
            away = negative;
        }
        if (!away) {
            return true;
        }
        if (negative) {
            if (*rounded < std::numeric_limits<Wide>::min() + power) {
                return false;
            }
            *rounded -= power;
        } else {
            if (*rounded > std::numeric_limits<Wide>::max() - power) {
                return false;
            }
            *rounded += power;
        }
        return true;
    }

    core::error_t out_of_range(std::pmr::memory_resource* resource) {
        return core::error_t(core::error_code_t::numeric_value_out_of_range,
                             std::pmr::string{"value out of range", resource});
    }

    // Reads every DECIMAL as its unscaled value and stores what `convert(raw, row, &converted)` answers; false is a
    // value out of range. An infinity and a NaN stay what they are.
    template<typename Convert>
    core::error_t
    convert_decimals(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output, Convert&& convert) {
        auto* resource = ctx.exec_context().resource();
        const auto& input = inputs.data.front();
        const auto from = input.type().to_physical_type();
        const auto into = output.type().to_physical_type();
        return with_decimal_storage(resource, from, [&]<typename Source>() -> core::error_t {
            return with_decimal_storage(resource, into, [&]<typename Target>() -> core::error_t {
                const auto* source = input.data<Source>();
                auto* destination = output.data<Target>();
                return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
                    const int128_t raw{source[row]};
                    int128_t converted{0};
                    if (raw == decimal_special::positive_infinity(from)) {
                        converted = decimal_special::positive_infinity(into);
                    } else if (raw == decimal_special::negative_infinity(from)) {
                        converted = decimal_special::negative_infinity(into);
                    } else if (raw == decimal_special::not_a_number(from)) {
                        converted = decimal_special::not_a_number(into);
                    } else if (!convert(raw, row, &converted)) {
                        return out_of_range(resource);
                    }
                    destination[row] = static_cast<Target>(converted);
                    return core::error_t::no_error();
                });
            });
        });
    }

    template<rounding_t mode>
    core::error_t vector_round(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto& input = inputs.data.front();
        switch (input.type().type()) {
            case logical_type::NA:
                return core::error_t::no_error();
            case logical_type::FLOAT: {
                const auto* source = input.data<float>();
                auto* destination = output.data<float>();
                return for_each_strict(inputs, output, [&](uint64_t row) {
                    destination[row] = static_cast<float>(round_floating<mode>(static_cast<double>(source[row])));
                });
            }
            case logical_type::DOUBLE: {
                const auto* source = input.data<double>();
                auto* destination = output.data<double>();
                return for_each_strict(inputs, output, [&](uint64_t row) {
                    destination[row] = round_floating<mode>(source[row]);
                });
            }
            case logical_type::DECIMAL: {
                const auto scale = input.type().extension_as<decimal_logical_type_extension>()->scale();
                const int128_t power = POWERS_OF_TEN[scale];
                return convert_decimals(ctx, inputs, output, [power](int128_t raw, uint64_t, int128_t* converted) {
                    const bool fits = round_to_multiple<mode>(raw, power, converted);
                    *converted /= power;
                    return fits;
                });
            }
            default:
                vector_ops::copy(input, output, inputs.size(), 0, 0);
                return core::error_t::no_error();
        }
    }

    // The digits a value is rounded to, kept within what any type can tell apart.
    int64_t bounded_digits(int64_t digits) noexcept { return std::clamp<int64_t>(digits, -1000, 1000); }

    template<rounding_t mode>
    double round_floating_to(double value, int64_t digits) noexcept {
        constexpr int64_t max_exponent = std::numeric_limits<double>::max_exponent10;
        // From here on a double has no fraction.
        constexpr double whole = 9007199254740992.0;
        if (!std::isfinite(value) || digits > max_exponent) {
            return value;
        }
        if (digits < -max_exponent) {
            return 0.0;
        }
        const double power = std::pow(10.0, static_cast<double>(digits < 0 ? -digits : digits));
        if (digits < 0) {
            return round_floating<mode>(value / power) * power;
        }
        const double scaled = value * power;
        return std::abs(scaled) >= whole ? value : round_floating<mode>(scaled) / power;
    }

    template<rounding_t mode>
    core::error_t vector_round_to_digits(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto& input = inputs.data[0];
        const auto* digits = inputs.data[1].data<int64_t>();
        switch (input.type().type()) {
            case logical_type::NA:
                return core::error_t::no_error();
            case logical_type::FLOAT: {
                const auto* source = input.data<float>();
                auto* destination = output.data<float>();
                return for_each_strict(inputs, output, [&](uint64_t row) {
                    destination[row] = static_cast<float>(
                        round_floating_to<mode>(static_cast<double>(source[row]), bounded_digits(digits[row])));
                });
            }
            case logical_type::DOUBLE: {
                const auto* source = input.data<double>();
                auto* destination = output.data<double>();
                return for_each_strict(inputs, output, [&](uint64_t row) {
                    destination[row] = round_floating_to<mode>(source[row], bounded_digits(digits[row]));
                });
            }
            case logical_type::DECIMAL: {
                const int64_t scale = input.type().extension_as<decimal_logical_type_extension>()->scale();
                const auto width = output.type().extension_as<decimal_logical_type_extension>()->width();
                const int128_t limit = POWERS_OF_TEN[width];
                return convert_decimals(ctx, inputs, output, [=](int128_t raw, uint64_t row, int128_t* converted) {
                    const auto dropped = scale - bounded_digits(digits[row]);
                    if (dropped <= 0) {
                        *converted = raw;
                        return true;
                    }
                    if (dropped > DECIMAL_MAX_WIDTH) {
                        *converted = int128_t{0};
                        return true;
                    }
                    return round_to_multiple<mode>(raw, POWERS_OF_TEN[dropped], converted) &&
                           *converted<limit&& * converted> - limit;
                });
            }
            default:
                return with_integer(resource, input.type().type(), [&]<typename T>() -> core::error_t {
                    using wide_t = wide_integer_t<T>;
                    const auto* source = input.data<T>();
                    auto* destination = output.data<T>();
                    return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
                        const auto dropped = -bounded_digits(digits[row]);
                        if (dropped <= 0) {
                            destination[row] = source[row];
                            return core::error_t::no_error();
                        }
                        if (dropped > DECIMAL_MAX_WIDTH) {
                            destination[row] = T{0};
                            return core::error_t::no_error();
                        }
                        wide_t rounded{0};
                        if (!round_to_multiple<mode>(widened(source[row]),
                                                     static_cast<wide_t>(POWERS_OF_TEN[dropped]),
                                                     &rounded) ||
                            rounded > widened(std::numeric_limits<T>::max()) ||
                            rounded < widened(std::numeric_limits<T>::min())) {
                            return out_of_range(resource);
                        }
                        destination[row] = static_cast<T>(rounded);
                        return core::error_t::no_error();
                    });
                });
        }
    }

    template<typename T>
    core::error_t sign_floating(const data_chunk_t& inputs, vector_t& output) {
        const auto* source = inputs.data.front().data<T>();
        auto* destination = output.data<T>();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto value = source[row];
            destination[row] = std::isnan(value) ? value : static_cast<T>((value > T{0}) - (value < T{0}));
        });
    }

    core::error_t vector_sign(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto& input = inputs.data.front();
        switch (input.type().type()) {
            case logical_type::NA:
                return core::error_t::no_error();
            case logical_type::FLOAT:
                return sign_floating<float>(inputs, output);
            case logical_type::DOUBLE:
                return sign_floating<double>(inputs, output);
            case logical_type::DECIMAL: {
                const auto from = input.type().to_physical_type();
                const auto not_a_number = decimal_special::not_a_number(output.type().to_physical_type());
                return with_decimal_storage(resource, from, [&]<typename T>() -> core::error_t {
                    const auto* source = input.data<T>();
                    auto* destination = output.data<int16_t>();
                    return for_each_strict(inputs, output, [&](uint64_t row) {
                        const int128_t raw{source[row]};
                        if (raw == decimal_special::not_a_number(from)) {
                            destination[row] = static_cast<int16_t>(not_a_number);
                        } else {
                            destination[row] = static_cast<int16_t>((raw > 0) - (raw < 0));
                        }
                    });
                });
            }
            default:
                return with_integer(resource, input.type().type(), [&]<typename T>() -> core::error_t {
                    const auto* source = input.data<T>();
                    auto* destination = output.data<T>();
                    return for_each_strict(inputs, output, [&](uint64_t row) {
                        const auto value = source[row];
                        if constexpr (is_unsigned_integer<T>) {
                            destination[row] = value == T{0} ? T{0} : T{1};
                        } else {
                            destination[row] = static_cast<T>((value > T{0}) - (value < T{0}));
                        }
                    });
                });
        }
    }

    enum class division_t
    {
        quotient,
        remainder
    };

    template<division_t part, typename T>
    core::error_t divide_floating(std::pmr::memory_resource* resource, const data_chunk_t& inputs, vector_t& output) {
        const auto* dividends = inputs.data[0].data<T>();
        const auto* divisors = inputs.data[1].data<T>();
        auto* destination = output.data<T>();
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            if (same_number(divisors[row], T{0})) {
                return core::error_t(core::error_code_t::division_by_zero,
                                     std::pmr::string{"division by zero", resource});
            }
            destination[row] = part == division_t::remainder ? std::fmod(dividends[row], divisors[row])
                                                             : std::trunc(dividends[row] / divisors[row]);
            return core::error_t::no_error();
        });
    }

    // div(x, y) truncates toward zero; mod(x, y) has the sign of x.
    template<division_t part>
    core::error_t vector_divide(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto type = output.type().type();
        switch (type) {
            case logical_type::NA:
                return core::error_t::no_error();
            case logical_type::FLOAT:
                return divide_floating<part, float>(resource, inputs, output);
            case logical_type::DOUBLE:
                return divide_floating<part, double>(resource, inputs, output);
            default:
                break;
        }
        return with_integer(resource, type, [&]<typename T>() -> core::error_t {
            const auto* dividends = inputs.data[0].data<T>();
            const auto* divisors = inputs.data[1].data<T>();
            auto* destination = output.data<T>();
            return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
                const auto dividend = dividends[row];
                const auto divisor = divisors[row];
                if (divisor == T{0}) {
                    return core::error_t(core::error_code_t::division_by_zero,
                                         std::pmr::string{"division by zero", resource});
                }
                if constexpr (!is_unsigned_integer<T>) {
                    if (divisor == T{-1}) {
                        if (part == division_t::quotient && dividend == std::numeric_limits<T>::min()) {
                            return out_of_range(resource);
                        }
                        destination[row] = part == division_t::quotient ? static_cast<T>(-dividend) : T{0};
                        return core::error_t::no_error();
                    }
                }
                destination[row] =
                    static_cast<T>(part == division_t::quotient ? dividend / divisor : dividend % divisor);
                return core::error_t::no_error();
            });
        });
    }

    uint64_t magnitude_of(int64_t value) noexcept {
        return value < 0 ? uint64_t{0} - static_cast<uint64_t>(value) : static_cast<uint64_t>(value);
    }

    template<bool least_multiple, typename T>
    core::error_t divisor_into(std::pmr::memory_resource* resource, const data_chunk_t& inputs, vector_t& output) {
        const auto* left = inputs.data[0].data<T>();
        const auto* right = inputs.data[1].data<T>();
        auto* destination = output.data<T>();
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const auto first = magnitude_of(left[row]);
            const auto second = magnitude_of(right[row]);
            uint64_t result = std::gcd(first, second);
            if constexpr (least_multiple) {
                if (result != 0 && __builtin_mul_overflow(first / result, second, &result)) {
                    return out_of_range(resource);
                }
            }
            if (result > static_cast<uint64_t>(std::numeric_limits<T>::max())) {
                return out_of_range(resource);
            }
            destination[row] = static_cast<T>(result);
            return core::error_t::no_error();
        });
    }

    template<bool least_multiple>
    core::error_t vector_divisor(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        switch (output.type().type()) {
            case logical_type::NA:
                return core::error_t::no_error();
            case logical_type::INTEGER:
                return divisor_into<least_multiple, int32_t>(resource, inputs, output);
            default:
                return divisor_into<least_multiple, int64_t>(resource, inputs, output);
        }
    }

    // scale(numeric), the declared one; min_scale(numeric), what the value needs. NULL for an infinity or a NaN.
    template<bool minimal>
    core::error_t vector_scale(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto& input = inputs.data.front();
        if (input.type().type() == logical_type::NA) {
            return for_each_strict(inputs, output, [](uint64_t) {});
        }
        const auto from = input.type().to_physical_type();
        const int32_t declared = input.type().extension_as<decimal_logical_type_extension>()->scale();
        auto* destination = output.data<int32_t>();
        return with_decimal_storage(ctx.exec_context().resource(), from, [&]<typename T>() -> core::error_t {
            const auto* source = input.data<T>();
            return for_each_strict(inputs, output, [&](uint64_t row) {
                int128_t raw{source[row]};
                if (decimal_special::is_special(from, raw)) {
                    output.set_null(row, true);
                    return;
                }
                int32_t scale = declared;
                if constexpr (minimal) {
                    while (scale > 0 && raw % 10 == 0) {
                        raw /= 10;
                        --scale;
                    }
                }
                destination[row] = scale;
            });
        });
    }

    // width_bucket(operand, low, high, count): the bucket `operand` falls in, 0 below the first, count + 1 past the
    // last; low > high counts downwards.
    core::error_t vector_width_bucket(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* operands = inputs.data[0].data<double>();
        const auto* lows = inputs.data[1].data<double>();
        const auto* highs = inputs.data[2].data<double>();
        const auto* counts = inputs.data[3].data<int64_t>();
        auto* destination = output.data<int32_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const double operand = operands[row];
            const double low = lows[row];
            const double high = highs[row];
            const auto count = counts[row];
            if (count <= 0 || count >= std::numeric_limits<int32_t>::max()) {
                return core::error_t(core::error_code_t::invalid_parameter,
                                     std::pmr::string{"count must be a positive integer", resource});
            }
            if (std::isnan(operand) || !std::isfinite(low) || !std::isfinite(high)) {
                return core::error_t(core::error_code_t::invalid_parameter,
                                     std::pmr::string{"operand must not be NaN and bounds must be finite", resource});
            }
            if (same_number(low, high)) {
                return core::error_t(core::error_code_t::invalid_parameter,
                                     std::pmr::string{"lower bound cannot equal upper bound", resource});
            }
            const bool ascending = low < high;
            if (ascending ? operand < low : operand > low) {
                destination[row] = 0;
            } else if (ascending ? operand >= high : operand <= high) {
                destination[row] = static_cast<int32_t>(count + 1);
            } else {
                // Halved, so that the distance of two bounds cannot overflow.
                const double part = (operand / 2 - low / 2) / (high / 2 - low / 2);
                const auto bucket = static_cast<int64_t>(part * static_cast<double>(count));
                destination[row] = static_cast<int32_t>(std::min(bucket, count - 1) + 1);
            }
            return core::error_t::no_error();
        });
    }

    core::error_t vector_pi(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        std::fill_n(output.data<double>(), inputs.size(), std::numbers::pi);
        return core::error_t::no_error();
    }

    std::mt19937_64& random_engine() {
        thread_local std::mt19937_64 engine{(uint64_t{std::random_device{}()} << 32) | std::random_device{}()};
        return engine;
    }

    // In [0, 1).
    core::error_t vector_random(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        auto& engine = random_engine();
        auto* destination = output.data<double>();
        for (uint64_t row = 0; row < inputs.size(); row++) {
            destination[row] = static_cast<double>(engine() >> 11) * 0x1.0p-53;
        }
        return core::error_t::no_error();
    }

    template<typename T>
    core::error_t random_between(std::pmr::memory_resource* resource, const data_chunk_t& inputs, vector_t& output) {
        auto& engine = random_engine();
        const auto* lows = inputs.data[0].data<T>();
        const auto* highs = inputs.data[1].data<T>();
        auto* destination = output.data<T>();
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            if (lows[row] > highs[row]) {
                return core::error_t(
                    core::error_code_t::invalid_parameter,
                    std::pmr::string{"lower bound must be less than or equal to upper bound", resource});
            }
            destination[row] = std::uniform_int_distribution<T>{lows[row], highs[row]}(engine);
            return core::error_t::no_error();
        });
    }

    // random(min, max), both inclusive.
    core::error_t vector_random_between(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        switch (output.type().type()) {
            case logical_type::NA:
                return core::error_t::no_error();
            case logical_type::INTEGER:
                return random_between<int32_t>(resource, inputs, output);
            default:
                return random_between<int64_t>(resource, inputs, output);
        }
    }

    core::error_t vector_random_normal(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        auto& engine = random_engine();
        std::normal_distribution<double> standard;
        const double* means = inputs.column_count() > 0 ? inputs.data[0].data<double>() : nullptr;
        const double* deviations = inputs.column_count() > 1 ? inputs.data[1].data<double>() : nullptr;
        auto* destination = output.data<double>();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const double mean = means != nullptr ? means[row] : 0.0;
            const double deviation = deviations != nullptr ? deviations[row] : 1.0;
            destination[row] = mean + deviation * standard(engine);
        });
    }

    // The trigonometric functions of degrees, exact at the multiples of 30 and 45 degrees as PostgreSQL's are.
    namespace degrees {

        constexpr double per_radian = 180.0 / std::numbers::pi;

        double to_radians(double value) noexcept { return value / per_radian; }

        double sine_to_30(double value) noexcept {
            static const double sine_of_30 = std::sin(to_radians(30.0));
            return std::sin(to_radians(value)) / sine_of_30 / 2.0;
        }

        double cosine_to_60(double value) noexcept {
            static const double one_minus_cosine_of_60 = 1.0 - std::cos(to_radians(60.0));
            return 1.0 - (1.0 - std::cos(to_radians(value))) / one_minus_cosine_of_60 / 2.0;
        }

        double sine_to_90(double value) noexcept {
            return value <= 30.0 ? sine_to_30(value) : cosine_to_60(90.0 - value);
        }

        double cosine_to_90(double value) noexcept {
            return value <= 60.0 ? cosine_to_60(value) : sine_to_30(90.0 - value);
        }

        // Folds an angle into the first quadrant and tells the signs its sine and cosine have.
        struct quadrant_t {
            double angle;
            double sine_sign;
            double cosine_sign;
        };

        quadrant_t quadrant_of(double value) noexcept {
            quadrant_t folded{std::fmod(value, 360.0), 1.0, 1.0};
            if (folded.angle < 0.0) {
                folded.angle = -folded.angle;
                folded.sine_sign = -1.0;
            }
            if (folded.angle > 180.0) {
                folded.angle = 360.0 - folded.angle;
                folded.sine_sign = -folded.sine_sign;
            }
            if (folded.angle > 90.0) {
                folded.angle = 180.0 - folded.angle;
                folded.cosine_sign = -1.0;
            }
            return folded;
        }

        // No negative zero.
        double normalized(double value) noexcept { return same_number(value, 0.0) ? 0.0 : value; }

        double sine(double value) noexcept {
            const auto folded = quadrant_of(value);
            return normalized(folded.sine_sign * sine_to_90(folded.angle));
        }

        double cosine(double value) noexcept {
            const auto folded = quadrant_of(value);
            return normalized(folded.cosine_sign * cosine_to_90(folded.angle));
        }

        double tangent(double value) noexcept {
            static const double tangent_of_45 = sine_to_90(45.0) / cosine_to_90(45.0);
            const auto folded = quadrant_of(value);
            return normalized(folded.sine_sign * folded.cosine_sign *
                              (sine_to_90(folded.angle) / cosine_to_90(folded.angle) / tangent_of_45));
        }

        double cotangent(double value) noexcept {
            static const double cotangent_of_45 = cosine_to_90(45.0) / sine_to_90(45.0);
            const auto folded = quadrant_of(value);
            return normalized(folded.sine_sign * folded.cosine_sign *
                              (cosine_to_90(folded.angle) / sine_to_90(folded.angle) / cotangent_of_45));
        }

        double arcsine_to_1(double value) noexcept {
            static const double arcsine_of_half = std::asin(0.5);
            static const double arccosine_of_half = std::acos(0.5);
            return value <= 0.5 ? std::asin(value) / arcsine_of_half * 30.0
                                : 90.0 - std::acos(value) / arccosine_of_half * 60.0;
        }

        double arcsine(double value) noexcept { return value >= 0.0 ? arcsine_to_1(value) : -arcsine_to_1(-value); }

        double arccosine(double value) noexcept {
            static const double arcsine_of_half = std::asin(0.5);
            static const double arccosine_of_half = std::acos(0.5);
            if (value < 0.0) {
                return 90.0 + arcsine_to_1(-value);
            }
            return value <= 0.5 ? 90.0 - std::asin(value) / arcsine_of_half * 30.0
                                : std::acos(value) / arccosine_of_half * 60.0;
        }

        double arctangent(double value) noexcept {
            static const double arctangent_of_1 = std::atan(1.0);
            return std::atan(value) / arctangent_of_1 * 45.0;
        }

        double arctangent_of(double opposite, double adjacent) noexcept {
            static const double arctangent_of_1 = std::atan(1.0);
            return std::atan2(opposite, adjacent) / arctangent_of_1 * 45.0;
        }

    } // namespace degrees

    // An answer that is no number, of arguments that are, is out of the function's domain; an infinite one, of
    // finite arguments, is an overflow unless the function has poles.
    bool is_answered(double result, bool arguments_are_numbers, bool arguments_are_finite, bool has_poles) noexcept {
        if (std::isnan(result)) {
            return !arguments_are_numbers;
        }
        return !std::isinf(result) || has_poles || !arguments_are_finite;
    }

    template<double (*function)(double), bool has_poles = false>
    core::error_t vector_unary(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* source = inputs.data.front().data<double>();
        auto* destination = output.data<double>();
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const double value = source[row];
            destination[row] = function(value);
            if (!is_answered(destination[row], !std::isnan(value), std::isfinite(value), has_poles)) {
                return out_of_range(resource);
            }
            return core::error_t::no_error();
        });
    }

    template<double (*function)(double, double)>
    core::error_t vector_binary(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* left = inputs.data[0].data<double>();
        const auto* right = inputs.data[1].data<double>();
        auto* destination = output.data<double>();
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const double first = left[row];
            const double second = right[row];
            destination[row] = function(first, second);
            if (!is_answered(destination[row],
                             !std::isnan(first) && !std::isnan(second),
                             std::isfinite(first) && std::isfinite(second),
                             false)) {
                return out_of_range(resource);
            }
            return core::error_t::no_error();
        });
    }

    // log(base, value); base 1 has no logarithm.
    double logarithm_of(double base, double value) noexcept {
        if (same_number(base, 10.0)) {
            return std::log10(value);
        }
        if (same_number(base, 2.0)) {
            return std::log2(value);
        }
        return same_number(base, 1.0) ? std::numeric_limits<double>::quiet_NaN() : std::log(value) / std::log(base);
    }

    double exponential(double value) noexcept { return std::exp(value); }
    double natural_logarithm(double value) noexcept { return std::log(value); }
    double common_logarithm(double value) noexcept { return std::log10(value); }
    double radians_to_degrees(double value) noexcept { return value * degrees::per_radian; }
    double degrees_to_radians(double value) noexcept { return value / degrees::per_radian; }
    double error_function(double value) noexcept { return std::erf(value); }
    double complementary_error_function(double value) noexcept { return std::erfc(value); }
    double gamma_function(double value) noexcept { return std::tgamma(value); }
    double log_gamma_function(double value) noexcept { return std::lgamma(value); }
    double sine(double value) noexcept { return std::sin(value); }
    double cosine(double value) noexcept { return std::cos(value); }
    double tangent(double value) noexcept { return std::tan(value); }
    double cotangent(double value) noexcept { return 1.0 / std::tan(value); }
    double arcsine(double value) noexcept { return std::asin(value); }
    double arccosine(double value) noexcept { return std::acos(value); }
    double arctangent(double value) noexcept { return std::atan(value); }
    double arctangent_of(double opposite, double adjacent) noexcept { return std::atan2(opposite, adjacent); }
    double hyperbolic_sine(double value) noexcept { return std::sinh(value); }
    double hyperbolic_cosine(double value) noexcept { return std::cosh(value); }
    double hyperbolic_tangent(double value) noexcept { return std::tanh(value); }
    double inverse_hyperbolic_sine(double value) noexcept { return std::asinh(value); }
    double inverse_hyperbolic_cosine(double value) noexcept { return std::acosh(value); }
    double inverse_hyperbolic_tangent(double value) noexcept { return std::atanh(value); }

    std::pmr::vector<complex_logical_type> type_list(std::pmr::memory_resource* resource,
                                                     std::initializer_list<logical_type> listed) {
        std::pmr::vector<complex_logical_type> types(resource);
        types.reserve(listed.size());
        for (const auto type : listed) {
            types.emplace_back(type);
        }
        return types;
    }

    core::pmr::polymorphic_unique_ptr<vector_function>
    make_math_func(std::pmr::memory_resource* resource,
                   std::string_view name,
                   arity arguments,
                   size_t kernels,
                   std::string_view short_doc,
                   std::string_view syntax,
                   volatility_t volatility = volatility_t::immutable) {
        function_doc doc{resource, short_doc, syntax, {"arg"}, false};
        return core::pmr::make_polymorphic_unique<vector_function>(resource, name, arguments, doc, kernels, volatility);
    }

    void add_math_kernel(std::pmr::memory_resource* resource,
                         vector_function& fn,
                         std::initializer_list<parameter_type> inputs,
                         output_type result,
                         vector_exec_fn exec) {
        std::pmr::vector<parameter_type> parameters(inputs, resource);
        std::pmr::vector<output_type> outputs({std::move(result)}, resource);
        kernel_signature_t sig(function_type_t::vector, std::move(parameters), std::move(outputs));
        [[maybe_unused]] const auto added = fn.add_kernel(resource, vector_kernel(std::move(sig), exec));
        assert(!added.contains_error() && "vector kernel must fit the declared slots and arity");
    }

} // namespace

namespace components::compute {

    // WARNING: uid and signature must mirror the DEFAULT_FUNCTIONS "abs" entry in function.hpp
    void register_math_functions(function_registry_t& r) {
        r.add_builtin(
            make_abs_func(r.resource(), "abs", "Absolute value", "ABS(x) -> the magnitude of x, in x's own type"));
        r.add_builtin(make_fixed_type_func(r.resource(),
                                           "pow",
                                           "Exponentiation",
                                           "POW(x, y) -> x raised to the power y",
                                           logical_type::DOUBLE,
                                           2,
                                           vector_pow));
        r.add_builtin(make_fixed_type_func(r.resource(),
                                           "sqrt",
                                           "Square root",
                                           "SQRT(x) -> the square root of x",
                                           logical_type::DOUBLE,
                                           1,
                                           vector_sqrt));
        r.add_builtin(make_fixed_type_func(r.resource(),
                                           "cbrt",
                                           "Cube root",
                                           "CBRT(x) -> the cube root of x",
                                           logical_type::DOUBLE,
                                           1,
                                           vector_cbrt));
        r.add_builtin(make_fixed_type_func(r.resource(),
                                           "factorial",
                                           "Factorial",
                                           "FACTORIAL(x) -> the product of the integers 1..x",
                                           logical_type::BIGINT,
                                           1,
                                           vector_factorial));
    }

    // WARNING: uids must mirror the DEFAULT_FUNCTIONS entries power (77) .. atanh (125).
    void register_numeric_functions(function_registry_t& r) {
        auto* resource = r.resource();
        const auto number = parameter_type::exact(logical_type::DOUBLE);
        const auto bigint = parameter_type::exact(logical_type::BIGINT);
        const auto to_number = output_type::fixed(logical_type::DOUBLE);
        const auto to_integer = output_type::fixed(logical_type::INTEGER);
        const auto any_number = [&] { return parameter_type::variable(0, absolute_parameters(resource)); };
        const auto integer_or_bigint = [&] {
            return parameter_type::variable(0, type_list(resource, {logical_type::INTEGER, logical_type::BIGINT}));
        };
        const auto divisible = [&] {
            return parameter_type::variable(0,
                                            type_list(resource,
                                                      {logical_type::TINYINT,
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
                                                       logical_type::DOUBLE}));
        };

        const auto unary =
            [&](std::string_view name, std::string_view short_doc, std::string_view syntax, vector_exec_fn exec) {
                auto fn = make_math_func(resource, name, arity::unary(), 1, short_doc, syntax);
                add_math_kernel(resource, *fn, {number}, to_number, exec);
                r.add_builtin(std::move(fn));
            };
        const auto binary =
            [&](std::string_view name, std::string_view short_doc, std::string_view syntax, vector_exec_fn exec) {
                auto fn = make_math_func(resource, name, arity::binary(), 1, short_doc, syntax);
                add_math_kernel(resource, *fn, {number, number}, to_number, exec);
                r.add_builtin(std::move(fn));
            };
        const auto whole =
            [&](std::string_view name, std::string_view short_doc, std::string_view syntax, vector_exec_fn exec) {
                auto fn = make_math_func(resource, name, arity::unary(), 1, short_doc, syntax);
                add_math_kernel(resource, *fn, {any_number()}, output_type::computed(&rounded_type), exec);
                r.add_builtin(std::move(fn));
            };
        const auto digits = [&](std::string_view name,
                                std::string_view short_doc,
                                std::string_view syntax,
                                vector_exec_fn to_whole,
                                vector_exec_fn to_digits) {
            auto fn = make_math_func(resource, name, arity::var_args(1), 2, short_doc, syntax);
            add_math_kernel(resource, *fn, {any_number()}, output_type::computed(&rounded_type), to_whole);
            add_math_kernel(resource,
                            *fn,
                            {any_number(), bigint},
                            output_type::computed(&rounded_to_digits_type),
                            to_digits);
            r.add_builtin(std::move(fn));
        };
        const auto of_two = [&](std::string_view name,
                                std::string_view short_doc,
                                std::string_view syntax,
                                parameter_type parameter,
                                vector_exec_fn exec) {
            auto fn = make_math_func(resource, name, arity::binary(), 1, short_doc, syntax);
            add_math_kernel(resource, *fn, {parameter, parameter}, output_type::computed(&same_as_arguments), exec);
            r.add_builtin(std::move(fn));
        };
        const auto of_decimal =
            [&](std::string_view name, std::string_view short_doc, std::string_view syntax, vector_exec_fn exec) {
                auto fn = make_math_func(resource, name, arity::unary(), 1, short_doc, syntax);
                add_math_kernel(resource,
                                *fn,
                                {parameter_type::variable(0, type_list(resource, {logical_type::DECIMAL}))},
                                to_integer,
                                exec);
                r.add_builtin(std::move(fn));
            };

        binary("power", "Exponentiation", "power(x, y) -> double precision", vector_pow);
        whole("ceil", "The nearest whole number not below", "ceil(x)", vector_round<rounding_t::ceil>);
        whole("ceiling", "The nearest whole number not below", "ceiling(x)", vector_round<rounding_t::ceil>);
        whole("floor", "The nearest whole number not above", "floor(x)", vector_round<rounding_t::floor>);
        digits("round",
               "Rounds, halves away from zero",
               "round(x [, digits])",
               vector_round<rounding_t::round>,
               vector_round_to_digits<rounding_t::round>);
        digits("trunc",
               "Rounds toward zero",
               "trunc(x [, digits])",
               vector_round<rounding_t::trunc>,
               vector_round_to_digits<rounding_t::trunc>);
        {
            auto fn = make_math_func(resource, "sign", arity::unary(), 1, "-1, 0 or 1", "sign(x)");
            add_math_kernel(resource, *fn, {any_number()}, output_type::computed(&sign_type), vector_sign);
            r.add_builtin(std::move(fn));
        }
        of_two("mod",
               "Remainder, of the sign of the dividend",
               "mod(x, y)",
               divisible(),
               vector_divide<division_t::remainder>);
        of_two("div", "Quotient, truncated", "div(x, y)", divisible(), vector_divide<division_t::quotient>);
        unary("exp", "Exponential", "exp(x) -> double precision", vector_unary<exponential>);
        unary("ln", "Natural logarithm", "ln(x) -> double precision", vector_unary<natural_logarithm>);
        unary("log10", "Base 10 logarithm", "log10(x) -> double precision", vector_unary<common_logarithm>);
        {
            auto fn = make_math_func(resource,
                                     "log",
                                     arity::var_args(1),
                                     2,
                                     "Logarithm, of base 10 unless given",
                                     "log([base,] x) -> double precision");
            add_math_kernel(resource, *fn, {number}, to_number, vector_unary<common_logarithm>);
            add_math_kernel(resource, *fn, {number, number}, to_number, vector_binary<logarithm_of>);
            r.add_builtin(std::move(fn));
        }
        {
            auto fn = make_math_func(resource, "pi", arity::fixed_num(0), 1, "Pi", "pi() -> double precision");
            add_math_kernel(resource, *fn, {}, to_number, vector_pi);
            r.add_builtin(std::move(fn));
        }
        unary("degrees", "Radians to degrees", "degrees(x) -> double precision", vector_unary<radians_to_degrees>);
        unary("radians", "Degrees to radians", "radians(x) -> double precision", vector_unary<degrees_to_radians>);
        of_two("gcd", "Greatest common divisor", "gcd(x, y)", integer_or_bigint(), vector_divisor<false>);
        of_two("lcm", "Least common multiple", "lcm(x, y)", integer_or_bigint(), vector_divisor<true>);
        of_decimal("scale", "Digits of the declared fraction", "scale(numeric) -> integer", vector_scale<false>);
        of_decimal("min_scale", "Digits the fraction needs", "min_scale(numeric) -> integer", vector_scale<true>);
        {
            auto fn = make_math_func(resource,
                                     "width_bucket",
                                     arity::fixed_num(4),
                                     1,
                                     "The bucket of a histogram a value falls in",
                                     "width_bucket(operand, low, high, count) -> integer");
            add_math_kernel(resource, *fn, {number, number, number, bigint}, to_integer, vector_width_bucket);
            r.add_builtin(std::move(fn));
        }
        unary("erf", "Error function", "erf(x) -> double precision", vector_unary<error_function>);
        unary("erfc",
              "Complementary error function",
              "erfc(x) -> double precision",
              vector_unary<complementary_error_function>);
        unary("gamma", "Gamma function", "gamma(x) -> double precision", vector_unary<gamma_function>);
        unary("lgamma",
              "Logarithm of the magnitude of the gamma function",
              "lgamma(x) -> double precision",
              vector_unary<log_gamma_function>);
        {
            auto fn = make_math_func(resource,
                                     "random",
                                     arity::var_args(0),
                                     2,
                                     "A random number",
                                     "random() -> double precision in [0, 1); random(min, max), both inclusive",
                                     volatility_t::volatile_);
            add_math_kernel(resource, *fn, {}, to_number, vector_random);
            add_math_kernel(resource,
                            *fn,
                            {integer_or_bigint(), integer_or_bigint()},
                            output_type::computed(&same_as_arguments),
                            vector_random_between);
            r.add_builtin(std::move(fn));
        }
        {
            auto fn = make_math_func(resource,
                                     "random_normal",
                                     arity::var_args(0),
                                     3,
                                     "A random number of a normal distribution",
                                     "random_normal([mean [, stddev]]) -> double precision",
                                     volatility_t::volatile_);
            add_math_kernel(resource, *fn, {}, to_number, vector_random_normal);
            add_math_kernel(resource, *fn, {number}, to_number, vector_random_normal);
            add_math_kernel(resource, *fn, {number, number}, to_number, vector_random_normal);
            r.add_builtin(std::move(fn));
        }
        unary("sin", "Sine", "sin(radians) -> double precision", vector_unary<sine>);
        unary("cos", "Cosine", "cos(radians) -> double precision", vector_unary<cosine>);
        unary("tan", "Tangent", "tan(radians) -> double precision", vector_unary<tangent>);
        unary("cot", "Cotangent", "cot(radians) -> double precision", vector_unary<cotangent, true>);
        unary("asin", "Inverse sine", "asin(x) -> radians", vector_unary<arcsine>);
        unary("acos", "Inverse cosine", "acos(x) -> radians", vector_unary<arccosine>);
        unary("atan", "Inverse tangent", "atan(x) -> radians", vector_unary<arctangent>);
        binary("atan2", "Inverse tangent of y / x", "atan2(y, x) -> radians", vector_binary<arctangent_of>);
        unary("sind", "Sine", "sind(degrees) -> double precision", vector_unary<degrees::sine>);
        unary("cosd", "Cosine", "cosd(degrees) -> double precision", vector_unary<degrees::cosine>);
        unary("tand", "Tangent", "tand(degrees) -> double precision", vector_unary<degrees::tangent, true>);
        unary("cotd", "Cotangent", "cotd(degrees) -> double precision", vector_unary<degrees::cotangent, true>);
        unary("asind", "Inverse sine", "asind(x) -> degrees", vector_unary<degrees::arcsine>);
        unary("acosd", "Inverse cosine", "acosd(x) -> degrees", vector_unary<degrees::arccosine>);
        unary("atand", "Inverse tangent", "atand(x) -> degrees", vector_unary<degrees::arctangent>);
        binary("atan2d", "Inverse tangent of y / x", "atan2d(y, x) -> degrees", vector_binary<degrees::arctangent_of>);
        unary("sinh", "Hyperbolic sine", "sinh(x) -> double precision", vector_unary<hyperbolic_sine>);
        unary("cosh", "Hyperbolic cosine", "cosh(x) -> double precision", vector_unary<hyperbolic_cosine>);
        unary("tanh", "Hyperbolic tangent", "tanh(x) -> double precision", vector_unary<hyperbolic_tangent>);
        unary("asinh",
              "Inverse hyperbolic sine",
              "asinh(x) -> double precision",
              vector_unary<inverse_hyperbolic_sine>);
        unary("acosh",
              "Inverse hyperbolic cosine",
              "acosh(x) -> double precision",
              vector_unary<inverse_hyperbolic_cosine>);
        unary("atanh",
              "Inverse hyperbolic tangent",
              "atanh(x) -> double precision",
              vector_unary<inverse_hyperbolic_tangent, true>);
    }

} // namespace components::compute
