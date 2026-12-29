#include "uuid_cast.hpp"

#include <components/types/uuid.hpp>

#include <string_view>

namespace components::casts::kernels {

    core::error_t string_to_uuid_cast(const vector::vector_t& source,
                                      vector::vector_t* result,
                                      const graph_execution_context&,
                                      uint64_t count) noexcept {
        for (uint64_t row = 0; row < count; ++row) {
            if (source.is_null(row)) {
                result->set_null(row, true);
                continue;
            }
            const auto text = source.get_value<std::string_view>(row);
            types::uint128_t value = 0;
            if (!types::parse_uuid(text, &value)) {
                std::pmr::string message{"invalid input syntax for type uuid: \"", result->resource()};
                message.append(text);
                message += '"';
                return core::error_t{core::error_code_t::invalid_text_representation, std::move(message)};
            }
            result->set_null(row, false);
            result->set_value(row, value);
        }
        return core::error_t::no_error();
    }

    void string_to_uuid_try_cast(const vector::vector_t& source,
                                 vector::vector_t* result,
                                 const graph_execution_context&,
                                 uint64_t count) noexcept {
        for (uint64_t row = 0; row < count; ++row) {
            types::uint128_t value = 0;
            if (source.is_null(row) || !types::parse_uuid(source.get_value<std::string_view>(row), &value)) {
                result->set_null(row, true);
                continue;
            }
            result->set_null(row, false);
            result->set_value(row, value);
        }
    }

    core::error_t uuid_to_string_cast(const vector::vector_t& source,
                                      vector::vector_t* result,
                                      const graph_execution_context&,
                                      uint64_t count) noexcept {
        char text[types::UUID_TEXT_SIZE];
        for (uint64_t row = 0; row < count; ++row) {
            if (source.is_null(row)) {
                result->set_null(row, true);
                continue;
            }
            types::write_uuid(source.get_value<types::uint128_t>(row), text);
            result->set_value(row, std::string_view{text, types::UUID_TEXT_SIZE});
        }
        return core::error_t::no_error();
    }

} // namespace components::casts::kernels
