#pragma once

#include <components/casts/cast_function.hpp>
#include <components/types/types.hpp>

namespace components::casts::kernels {

    namespace detail {

        // An ENUM is stored as its INT32, but is accessable only via label, so we have to decode it here
        [[nodiscard]] inline bool
        enum_value_of(const types::complex_logical_type& enum_type, std::string_view label, int32_t* value) noexcept {
            const auto* extension = static_cast<const types::enum_logical_type_extension*>(enum_type.extension());
            if (extension == nullptr) {
                return false;
            }
            for (const auto& entry : extension->entries()) {
                if (entry.label == label) {
                    *value = entry.value;
                    return true;
                }
            }
            return false;
        }

        [[nodiscard]] inline const std::string* enum_label_of(const types::complex_logical_type& enum_type,
                                                              int32_t value) noexcept {
            const auto* extension = static_cast<const types::enum_logical_type_extension*>(enum_type.extension());
            if (extension == nullptr) {
                return nullptr;
            }
            for (const auto& entry : extension->entries()) {
                if (entry.value == value) {
                    return &entry.label;
                }
            }
            return nullptr;
        }

    } // namespace detail

    // The label of each value, read off the SOURCE vector's own type.
    inline core::error_t enum_to_string_cast(const vector::vector_t& source,
                                             vector::vector_t* result,
                                             const graph_execution_context&,
                                             uint64_t count) noexcept {
        for (uint64_t row = 0; row < count; ++row) {
            if (source.is_null(row)) {
                result->set_null(row, true);
                continue;
            }
            const auto value = source.get_value<int32_t>(row);
            const auto* label = detail::enum_label_of(source.type(), value);
            if (label == nullptr) {
                std::pmr::string message{"invalid internal value for enum: ", result->resource()};
                message += std::to_string(value);
                return core::error_t(core::error_code_t::data_corruption, std::move(message));
            }
            result->set_value(row, std::string_view{*label});
        }
        return core::error_t::no_error();
    }

    inline core::error_t string_to_enum_cast(const vector::vector_t& source,
                                             vector::vector_t* result,
                                             const graph_execution_context&,
                                             uint64_t count) noexcept {
        for (uint64_t row = 0; row < count; ++row) {
            if (source.is_null(row)) {
                result->set_null(row, true);
                continue;
            }
            const auto label = source.get_value<std::string_view>(row);
            int32_t value = 0;
            if (!detail::enum_value_of(result->type(), label, &value)) {
                std::pmr::string message{"invalid input value for enum: '", result->resource()};
                message.append(label.data(), label.size());
                message += "'";
                return core::error_t(core::error_code_t::invalid_text_representation, std::move(message));
            }
            result->set_null(row, false);
            result->set_value(row, value);
        }
        return core::error_t::no_error();
    }

    inline void string_to_enum_try_cast(const vector::vector_t& source,
                                        vector::vector_t* result,
                                        const graph_execution_context&,
                                        uint64_t count) noexcept {
        for (uint64_t row = 0; row < count; ++row) {
            int32_t value = 0;
            if (source.is_null(row) ||
                !detail::enum_value_of(result->type(), source.get_value<std::string_view>(row), &value)) {
                result->set_null(row, true);
                continue;
            }
            result->set_null(row, false);
            result->set_value(row, value);
        }
    }

} // namespace components::casts::kernels