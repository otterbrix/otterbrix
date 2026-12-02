#include "../function.hpp"
#include "../kernel_utils.hpp"

#include <components/vector/vector_buffer.hpp>

#include <cassert>
#include <cstdint>
#include <vector>

using namespace components::compute;
using namespace components::types;
using namespace components::vector;

// An enum's labels come from the result's type: an argument is read for its value only, and a NULL one stands for
// no bound. The entries are in sort order, numbered from 0.
namespace {

    const std::vector<enum_entry_t>& entries_of(const complex_logical_type& type) {
        return type.extension_as<enum_logical_type_extension>()->entries();
    }

    // enum_first / enum_last(value): the first or last label of the value's enum, whatever the value.
    template<bool First>
    core::error_t vector_enum_end(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& entries = entries_of(output.type());
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (entries.empty()) {
                output.set_null(row, true);
                continue;
            }
            output.data<int32_t>()[row] = First ? entries.front().value : entries.back().value;
            output.set_null(row, false);
        }
        return core::error_t::no_error();
    }

    // enum_range(value) or enum_range(lower, upper): the labels from lower to upper, both included; a NULL bound is
    // the first or the last label.
    core::error_t vector_enum_range(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& entries = entries_of(output.type().child_type());
        const bool bounded = inputs.column_count() > 1;
        auto* buffer = static_cast<list_vector_buffer_t*>(output.auxiliary().get());
        auto& labels = buffer->nested_data();
        const auto bound_at = [&](size_t column, uint64_t row, int32_t open) {
            const auto& bounds = inputs.data[column];
            return bounds.is_null(row) ? open : bounds.data<int32_t>()[row];
        };
        for (uint64_t row = 0; row < inputs.size(); row++) {
            const int32_t lower = bounded ? bound_at(0, row, INT32_MIN) : INT32_MIN;
            const int32_t upper = bounded ? bound_at(1, row, INT32_MAX) : INT32_MAX;
            const uint64_t offset = buffer->size();
            for (const auto& entry : entries) {
                if (entry.value < lower || entry.value > upper) {
                    continue;
                }
                const auto size = buffer->size();
                buffer->reserve(size + 1);
                labels.data<int32_t>()[size] = entry.value;
                labels.set_null(size, false);
                buffer->set_size(size + 1);
            }
            output.data<list_entry_t>()[row] = list_entry_t{offset, buffer->size() - offset};
            output.set_null(row, false);
        }
        return core::error_t::no_error();
    }

    // A list of the enum an argument names; a NULL bound names none.
    core::result_wrapper_t<fixed_t> list_of_enum(std::pmr::memory_resource* resource,
                                                 const std::pmr::vector<fixed_t>& inputs) {
        for (const auto& input : inputs) {
            if (input.type() == logical_type::ENUM) {
                return complex_logical_type::create_list(input);
            }
        }
        return core::error_t(core::error_code_t::internal_error,
                             std::pmr::string{"enum_range takes an enum", resource});
    }

    void add_function(function_registry_t& registry,
                      std::string_view name,
                      std::string_view short_doc,
                      std::string_view syntax,
                      std::initializer_list<std::string_view> arguments,
                      const arity& counts,
                      std::initializer_list<std::initializer_list<parameter_type>> overloads,
                      const output_type& result,
                      vector_exec_fn exec) {
        auto* resource = registry.resource();
        function_doc doc{resource, short_doc, syntax, arguments, false};
        // stable, as PostgreSQL has it: the labels of an enum are catalog data
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      name,
                                                                      counts,
                                                                      doc,
                                                                      overloads.size(),
                                                                      volatility_t::stable);
        for (const auto& parameters : overloads) {
            kernel_signature_t signature(function_type_t::vector,
                                         std::pmr::vector<parameter_type>(parameters, resource),
                                         std::pmr::vector<output_type>({result}, resource));
            [[maybe_unused]] const auto added = fn->add_kernel(resource, vector_kernel{std::move(signature), exec});
            assert(!added.contains_error() && "enum kernel must fit the declared slots and arity");
        }
        registry.add_builtin(std::move(fn));
    }

} // namespace

namespace components::compute {

    // WARNING: uids must mirror the DEFAULT_FUNCTIONS entries enum_first (207) .. enum_range (209).
    void register_enum_functions(function_registry_t& r) {
        // A bare ENUM stands for every enum; it takes the argument's own.
        const auto any_enum = parameter_type::exact(complex_logical_type{logical_type::ENUM});
        const auto same_enum = parameter_type::variable(
            0,
            std::pmr::vector<complex_logical_type>({complex_logical_type{logical_type::ENUM}}, r.resource()));
        add_function(r,
                     "enum_first",
                     "The first label of an enum",
                     "enum_first(anyenum) -> anyenum; the argument only names the enum",
                     {"value"},
                     arity::unary(),
                     {{any_enum}},
                     output_type::same_type_at(0),
                     vector_enum_end<true>);
        add_function(r,
                     "enum_last",
                     "The last label of an enum",
                     "enum_last(anyenum) -> anyenum; the argument only names the enum",
                     {"value"},
                     arity::unary(),
                     {{any_enum}},
                     output_type::same_type_at(0),
                     vector_enum_end<false>);
        add_function(r,
                     "enum_range",
                     "The labels of an enum, or those between two of them",
                     "enum_range(anyenum [, anyenum]) -> anyenum[]; a NULL bound is the first or the last label",
                     {"lower", "upper"},
                     arity::var_args(1),
                     {{any_enum}, {same_enum, same_enum}},
                     output_type::computed(&list_of_enum),
                     vector_enum_range);
    }

} // namespace components::compute
