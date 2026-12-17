#include "resolve_arithmetic.hpp"

#include <core/tracy/tracy.hpp>

#include <algorithm>
#include <optional>

namespace services::dispatcher {
    using components::casts::cast_registry_t;
    using components::operators::operator_code;
    using components::operators::resolve_operator;
    using components::operators::resolved_operator_t;
    using components::types::complex_logical_type;
    using components::types::logical_type;

    inline resolved_arithmetic_t not_defined() {
        return resolved_arithmetic_t{{}, {}, {}, {}, {complex_logical_type{logical_type::INVALID}}};
    }

    namespace {
        // Signed integers (TINYINT..BIGINT) paired with DECIMAL participate as DECIMAL(width, 0).
        std::optional<complex_logical_type> as_decimal(std::pmr::memory_resource* resource,
                                                       const complex_logical_type& type) {
            if (type.type() == logical_type::DECIMAL) {
                return type;
            }
            if (!components::types::is_signed(type.type()) || type.type() == logical_type::HUGEINT) {
                return std::nullopt;
            }
            const uint8_t width = components::types::integer_decimal_width(type.type());
            if (width == 0) {
                return std::nullopt;
            }
            auto decimal = complex_logical_type::create_decimal(resource, width, 0);
            if (decimal.has_error()) {
                return std::nullopt;
            }
            return std::move(decimal.value());
        }

        core::result_wrapper_t<resolved_operator_t> resolve_decimal_multiply(std::pmr::memory_resource* resource,
                                                                             const complex_logical_type& lhs,
                                                                             const complex_logical_type& rhs) {
            const auto* left = lhs.extension_as<components::types::decimal_logical_type_extension>();
            const auto* right = rhs.extension_as<components::types::decimal_logical_type_extension>();
            const uint32_t scale = uint32_t{left->scale()} + right->scale();
            if (scale > components::types::DECIMAL_MAX_WIDTH) {
                return core::error_t(
                    core::error_code_t::numeric_value_out_of_range,
                    std::pmr::string{"multiply needs scale " + std::to_string(scale) +
                                         ", which DECIMAL(38) cannot hold: cast to DOUBLE or a lower scale",
                                     resource});
            }
            const uint32_t width =
                std::min<uint32_t>(components::types::DECIMAL_MAX_WIDTH, uint32_t{left->width()} + right->width());
            VALUE_OR_RETURN(auto type,
                            complex_logical_type::create_decimal(resource,
                                                                 static_cast<uint8_t>(width),
                                                                 static_cast<uint8_t>(scale)));
            return resolved_operator_t{std::move(type)};
        }
    } // namespace

    resolved_arithmetic_t resolve_arithmetic(std::pmr::memory_resource* resource,
                                             const cast_registry_t& registry,
                                             operator_code code,
                                             const complex_logical_type& lhs,
                                             const complex_logical_type& rhs) {
        OTB_ZONE_N("dispatcher::resolve_arithmetic");
        // DECIMAL multiply keeps both operand scales (result scale = s1 + s2) without unifying operands.
        if (code == operator_code::multiply &&
            (lhs.type() == logical_type::DECIMAL || rhs.type() == logical_type::DECIMAL)) {
            const auto left = as_decimal(resource, lhs);
            const auto right = as_decimal(resource, rhs);
            if (left.has_value() && right.has_value()) {
                auto product = resolve_decimal_multiply(resource, *left, *right);
                if (product.has_error()) {
                    resolved_arithmetic_t refused;
                    refused.error = product.error();
                    return refused;
                }
                auto int_cast = [&registry](const complex_logical_type& source,
                                            const complex_logical_type& target) -> components::casts::cast_t {
                    if (source.type() == logical_type::DECIMAL) {
                        return {};
                    }
                    return registry.resolve(source, target, components::casts::cast_type::implicit)
                        .value_or(components::casts::cast_t{});
                };
                resolved_arithmetic_t out;
                out.lhs_cast = int_cast(lhs, *left);
                out.rhs_cast = int_cast(rhs, *right);
                out.lhs_target = *left;
                out.rhs_target = *right;
                out.op = product.value();
                return out;
            }
        }
        if (auto exact = resolve_operator(code, lhs, rhs)) {
            return resolved_arithmetic_t{{}, {}, lhs, rhs, *exact};
        }

        auto common = registry.find_best_common_type(lhs, rhs);
        if (!common.has_value()) {
            return not_defined();
        }

        auto unified = resolve_operator(code, common->type, common->type);
        if (!unified.has_value()) {
            return not_defined();
        }

        return resolved_arithmetic_t{std::move(common->left_cast),
                                     std::move(common->right_cast),
                                     common->type,
                                     common->type,
                                     *unified};
    }

    resolved_arithmetic_t resolve_arithmetic(std::pmr::memory_resource*,
                                             const cast_registry_t&,
                                             operator_code code,
                                             const complex_logical_type& operand) {
        auto exact = resolve_operator(code, operand);
        if (!exact.has_value()) {
            return not_defined();
        }
        return resolved_arithmetic_t{{}, {}, operand, operand, *exact};
    }
} // namespace services::dispatcher
