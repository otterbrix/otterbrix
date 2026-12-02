#include "../function.hpp"
#include "../kernel_utils.hpp"

#include <components/vector/cell_equal.hpp>
#include <components/vector/operations/apply_operator.hpp>
#include <components/vector/vector_buffer.hpp>
#include <components/vector/vector_operations.hpp>

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <string>
#include <string_view>

using namespace components::compute;
using namespace components::types;
using namespace components::vector;

// An OtterBrix array is a LIST of one dimension and lower bound 1: a nested list is an array of arrays.
namespace {

    // The elements of one list cell.
    struct list_cell_t {
        const vector_t* elements;
        uint64_t offset;
        uint64_t length;
    };

    list_cell_t list_at(const vector_t& list, uint64_t row) {
        const auto entry = list.data<list_entry_t>()[row];
        return list_cell_t{&list.entry(), entry.offset, entry.length};
    }

    int64_t bigint_at(const vector_t& column, uint64_t row) { return column.data<int64_t>()[row]; }

    // PostgreSQL's MaxArraySize: the most elements an array may be made with.
    constexpr int64_t max_array_size = 134217727;

    // The elements of one result list.
    class list_builder_t {
    public:
        list_builder_t(vector_t* output, uint64_t row)
            : output_(output)
            , row_(row)
            , buffer_(static_cast<list_vector_buffer_t*>(output->auxiliary().get()))
            , offset_(buffer_->size()) {}

        void append(const vector_t& source, uint64_t index) {
            if (source.is_null(index)) {
                append_null();
                return;
            }
            buffer_->append(source, index + 1, index);
        }

        void append_null() {
            const auto size = buffer_->size();
            buffer_->reserve(size + 1);
            buffer_->nested_data().set_null(size, true);
            buffer_->set_size(size + 1);
        }

        void append_range(const list_cell_t& cell, uint64_t from, uint64_t count) {
            if (count > 0) {
                buffer_->append(*cell.elements, cell.offset + from + count, cell.offset + from);
            }
        }

        void append_selected(const vector_t& source, const indexing_vector_t& rows, uint64_t count) {
            if (count > 0) {
                buffer_->append(source, rows, count, 0);
            }
        }

        void finish() {
            output_->data<list_entry_t>()[row_] = list_entry_t{offset_, buffer_->size() - offset_};
            output_->set_null(row_, false);
        }

    private:
        vector_t* output_;
        uint64_t row_;
        list_vector_buffer_t* buffer_;
        uint64_t offset_;
    };

    core::error_t out_of_range(std::pmr::memory_resource* resource, std::string_view what, uint64_t length) {
        std::pmr::string message{what, resource};
        message.append(" must be between 0 and ");
        message.append(std::to_string(length));
        return core::error_t(core::error_code_t::invalid_parameter, std::move(message));
    }

    // ---- shape ------------------------------------------------------------------------------

    // array_ndims(array): NULL for an empty one.
    core::error_t vector_array_ndims(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const bool empty = list_at(inputs.data[0], row).length == 0;
            output.set_null(row, empty);
            output.data<int32_t>()[row] = empty ? 0 : 1;
        });
    }

    // array_dims(array): "[1:length]", NULL for an empty one.
    core::error_t vector_array_dims(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        std::pmr::string text{resource};
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto length = list_at(inputs.data[0], row).length;
            if (length == 0) {
                output.set_null(row, true);
                return;
            }
            text.assign("[1:");
            text.append(std::to_string(length));
            text.push_back(']');
            output.set_value(row, std::string_view{text});
        });
    }

    enum class bound_t : uint8_t
    {
        length,
        lower,
        upper
    };

    // array_length / array_lower / array_upper(array, dimension): NULL for a dimension the array lacks.
    template<bound_t Bound>
    core::error_t vector_array_bound(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto length = list_at(inputs.data[0], row).length;
            if (length == 0 || bigint_at(inputs.data[1], row) != 1) {
                output.set_null(row, true);
                return;
            }
            output.data<int32_t>()[row] = Bound == bound_t::lower ? 1 : static_cast<int32_t>(length);
        });
    }

    // cardinality(array): the number of elements, 0 for an empty one.
    core::error_t vector_cardinality(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        return for_each_strict(inputs, output, [&](uint64_t row) {
            output.data<int32_t>()[row] = static_cast<int32_t>(list_at(inputs.data[0], row).length);
        });
    }

    // ---- building ---------------------------------------------------------------------------

    // array_append(array, element): a NULL array is an empty one.
    core::error_t vector_array_append(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& arrays = inputs.data[0];
        for (uint64_t row = 0; row < inputs.size(); row++) {
            list_builder_t builder(&output, row);
            if (!arrays.is_null(row)) {
                const auto cell = list_at(arrays, row);
                builder.append_range(cell, 0, cell.length);
            }
            builder.append(inputs.data[1], row);
            builder.finish();
        }
        return core::error_t::no_error();
    }

    // array_prepend(element, array): a NULL array is an empty one.
    core::error_t vector_array_prepend(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& arrays = inputs.data[1];
        for (uint64_t row = 0; row < inputs.size(); row++) {
            list_builder_t builder(&output, row);
            builder.append(inputs.data[0], row);
            if (!arrays.is_null(row)) {
                const auto cell = list_at(arrays, row);
                builder.append_range(cell, 0, cell.length);
            }
            builder.finish();
        }
        return core::error_t::no_error();
    }

    // array_cat(array, array): a NULL one is left out; NULL when both are.
    core::error_t vector_array_cat(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& left = inputs.data[0];
        const auto& right = inputs.data[1];
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (left.is_null(row) && right.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            list_builder_t builder(&output, row);
            for (const auto* side : {&left, &right}) {
                if (!side->is_null(row)) {
                    const auto cell = list_at(*side, row);
                    builder.append_range(cell, 0, cell.length);
                }
            }
            builder.finish();
        }
        return core::error_t::no_error();
    }

    // ARRAY[element, ...] of elements computed per row: an element per argument, a NULL one kept.
    core::error_t vector_array_construct(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        for (uint64_t row = 0; row < inputs.size(); row++) {
            list_builder_t builder(&output, row);
            for (const auto& element : inputs.data) {
                builder.append(element, row);
            }
            builder.finish();
        }
        return core::error_t::no_error();
    }

    // array_fill(value, dimensions [, lower_bounds]): one dimension, lower bound 1.
    core::error_t vector_array_fill(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto& values = inputs.data[0];
        const bool has_bounds = inputs.column_count() > 2;
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (inputs.data[1].is_null(row) || (has_bounds && inputs.data[2].is_null(row))) {
                return core::error_t(core::error_code_t::null_value_not_allowed,
                                     std::pmr::string{"dimension array or low bound array cannot be null", resource});
            }
            const auto dimensions = list_at(inputs.data[1], row);
            if (dimensions.length != 1) {
                return core::error_t(core::error_code_t::unimplemented_yet,
                                     std::pmr::string{"array_fill: an array has one dimension", resource});
            }
            if (dimensions.elements->is_null(dimensions.offset)) {
                return core::error_t(core::error_code_t::null_value_not_allowed,
                                     std::pmr::string{"dimension values cannot be null", resource});
            }
            if (has_bounds) {
                const auto bounds = list_at(inputs.data[2], row);
                if (bounds.length != 1) {
                    return core::error_t(
                        core::error_code_t::invalid_parameter,
                        std::pmr::string{"wrong number of array subscripts: the bounds do not match the dimensions",
                                         resource});
                }
                if (bounds.elements->is_null(bounds.offset) || bounds.elements->data<int64_t>()[bounds.offset] != 1) {
                    return core::error_t(core::error_code_t::unimplemented_yet,
                                         std::pmr::string{"array_fill: an array has lower bound 1", resource});
                }
            }
            const auto length = dimensions.elements->data<int64_t>()[dimensions.offset];
            if (length < 0) {
                return core::error_t(core::error_code_t::invalid_parameter,
                                     std::pmr::string{"array_fill: a dimension cannot be negative", resource});
            }
            if (length > max_array_size) {
                std::pmr::string message{"array size exceeds the maximum allowed (", resource};
                message.append(std::to_string(max_array_size));
                message.push_back(')');
                return core::error_t(core::error_code_t::program_limit_exceeded, std::move(message));
            }
            list_builder_t builder(&output, row);
            for (int64_t element = 0; element < length; element++) {
                builder.append(values, row);
            }
            builder.finish();
        }
        return core::error_t::no_error();
    }

    // trim_array(array, n): without its last n elements.
    core::error_t vector_trim_array(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const auto cell = list_at(inputs.data[0], row);
            const auto trimmed = bigint_at(inputs.data[1], row);
            if (trimmed < 0 || static_cast<uint64_t>(trimmed) > cell.length) {
                return out_of_range(resource, "number of elements to trim", cell.length);
            }
            list_builder_t builder(&output, row);
            builder.append_range(cell, 0, cell.length - static_cast<uint64_t>(trimmed));
            builder.finish();
            return core::error_t::no_error();
        });
    }

    // ---- elements ---------------------------------------------------------------------------

    // The subscript of the first element not distinct from `wanted`, from `start` on; 0 when there is none.
    uint64_t find_from(const list_cell_t& cell, const vector_t& wanted, uint64_t row, uint64_t start) {
        for (uint64_t element = start; element < cell.length; element++) {
            if (cells_equal(*cell.elements, cell.offset + element, wanted, row)) {
                return element + 1;
            }
        }
        return 0;
    }

    // array_position(array, element [, start]): NULL is found like any value.
    core::error_t vector_array_position(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto& arrays = inputs.data[0];
        const bool has_start = inputs.column_count() > 2;
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (arrays.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            int64_t start = 1;
            if (has_start) {
                if (inputs.data[2].is_null(row)) {
                    return core::error_t(core::error_code_t::null_value_not_allowed,
                                         std::pmr::string{"initial position must not be null", resource});
                }
                start = std::max<int64_t>(bigint_at(inputs.data[2], row), 1);
            }
            const auto found = find_from(list_at(arrays, row), inputs.data[1], row, static_cast<uint64_t>(start - 1));
            output.set_null(row, found == 0);
            output.data<int32_t>()[row] = static_cast<int32_t>(found);
        }
        return core::error_t::no_error();
    }

    // array_positions(array, element): every subscript, in order.
    core::error_t vector_array_positions(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& arrays = inputs.data[0];
        auto& subscripts = static_cast<list_vector_buffer_t*>(output.auxiliary().get())->nested_data();
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (arrays.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            const auto cell = list_at(arrays, row);
            list_builder_t builder(&output, row);
            auto* buffer = static_cast<list_vector_buffer_t*>(output.auxiliary().get());
            for (uint64_t element = 0; element < cell.length; element++) {
                if (!cells_equal(*cell.elements, cell.offset + element, inputs.data[1], row)) {
                    continue;
                }
                const auto size = buffer->size();
                buffer->reserve(size + 1);
                subscripts.set_null(size, false);
                subscripts.set_value(size, static_cast<int32_t>(element + 1));
                buffer->set_size(size + 1);
            }
            builder.finish();
        }
        return core::error_t::no_error();
    }

    // array_remove(array, element): without every element not distinct from it.
    core::error_t vector_array_remove(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto& arrays = inputs.data[0];
        // one buffer for the call, grown only by a longer array
        std::pmr::vector<uint64_t> kept(resource);
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (arrays.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            const auto cell = list_at(arrays, row);
            kept.clear();
            for (uint64_t element = 0; element < cell.length; element++) {
                if (!cells_equal(*cell.elements, cell.offset + element, inputs.data[1], row)) {
                    kept.push_back(cell.offset + element);
                }
            }
            list_builder_t builder(&output, row);
            builder.append_selected(*cell.elements, indexing_vector_t(resource, kept.data()), kept.size());
            builder.finish();
        }
        return core::error_t::no_error();
    }

    // array_replace(array, from, to): every element not distinct from `from` becomes `to`.
    core::error_t vector_array_replace(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& arrays = inputs.data[0];
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (arrays.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            const auto cell = list_at(arrays, row);
            list_builder_t builder(&output, row);
            for (uint64_t element = 0; element < cell.length; element++) {
                if (cells_equal(*cell.elements, cell.offset + element, inputs.data[1], row)) {
                    builder.append(inputs.data[2], row);
                } else {
                    builder.append(*cell.elements, cell.offset + element);
                }
            }
            builder.finish();
        }
        return core::error_t::no_error();
    }

    // ---- order ------------------------------------------------------------------------------

    // The subscripts of a cell's elements, rearranged by `arrange` and written to the row's result; the first `kept`
    // of them are kept. `order` is the caller's buffer for the whole call, grown only by a longer array.
    template<typename Arrange>
    void rearrange(std::pmr::vector<uint64_t>& order,
                   const list_cell_t& cell,
                   vector_t& output,
                   uint64_t row,
                   uint64_t kept,
                   Arrange&& arrange) {
        order.clear();
        for (uint64_t element = 0; element < cell.length; element++) {
            order.push_back(cell.offset + element);
        }
        arrange(order);
        list_builder_t builder(&output, row);
        builder.append_selected(*cell.elements,
                                indexing_vector_t(order.get_allocator().resource(), order.data()),
                                kept);
        builder.finish();
    }

    // array_reverse(array)
    core::error_t vector_array_reverse(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        std::pmr::vector<uint64_t> order(ctx.exec_context().resource());
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto cell = list_at(inputs.data[0], row);
            rearrange(order, cell, output, row, cell.length, [](std::pmr::vector<uint64_t>& elements) {
                std::reverse(elements.begin(), elements.end());
            });
        });
    }

    // array_shuffle(array)
    core::error_t vector_array_shuffle(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        std::pmr::vector<uint64_t> order(ctx.exec_context().resource());
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto cell = list_at(inputs.data[0], row);
            rearrange(order, cell, output, row, cell.length, [](std::pmr::vector<uint64_t>& elements) {
                std::shuffle(elements.begin(), elements.end(), random_engine());
            });
        });
    }

    // array_sample(array, n): n elements chosen at random, in a random order.
    core::error_t vector_array_sample(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        std::pmr::vector<uint64_t> order(resource);
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const auto cell = list_at(inputs.data[0], row);
            const auto wanted = bigint_at(inputs.data[1], row);
            if (wanted < 0 || static_cast<uint64_t>(wanted) > cell.length) {
                return out_of_range(resource, "sample size", cell.length);
            }
            rearrange(order,
                      cell,
                      output,
                      row,
                      static_cast<uint64_t>(wanted),
                      [](std::pmr::vector<uint64_t>& elements) {
                          std::shuffle(elements.begin(), elements.end(), random_engine());
                      });
            return core::error_t::no_error();
        });
    }

    // array_sort(array [, descending [, nulls_first]]): NULLs go first exactly when the order is descending, unless
    // nulls_first says otherwise.
    core::error_t vector_array_sort(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        std::pmr::vector<uint64_t> order(ctx.exec_context().resource());
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto cell = list_at(inputs.data[0], row);
            const bool descending = inputs.column_count() > 1 && inputs.data[1].data<bool>()[row];
            const bool nulls_first = inputs.column_count() > 2 ? inputs.data[2].data<bool>()[row] : descending;
            const auto& elements = *cell.elements;
            rearrange(order, cell, output, row, cell.length, [&](std::pmr::vector<uint64_t>& positions) {
                std::stable_sort(positions.begin(), positions.end(), [&](uint64_t left, uint64_t right) {
                    const bool left_null = elements.is_null(left);
                    const bool right_null = elements.is_null(right);
                    if (left_null || right_null) {
                        return left_null != right_null && (left_null == nulls_first);
                    }
                    const auto ordering = operations::compare_cells(elements, left, elements, right);
                    return descending ? ordering == std::partial_ordering::greater
                                      : ordering == std::partial_ordering::less;
                });
            });
        });
    }

    // ---- text -------------------------------------------------------------------------------

    // array_to_string(text[], delimiter [, null_string]): a NULL element is left out unless null_string names it.
    core::error_t vector_array_to_string(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto& arrays = inputs.data[0];
        const auto& delimiters = inputs.data[1];
        const bool has_null_string = inputs.column_count() > 2;
        std::pmr::string text{resource};
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (arrays.is_null(row) || delimiters.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            const auto* null_string = has_null_string && !inputs.data[2].is_null(row)
                                          ? inputs.data[2].data<std::string_view>() + row
                                          : nullptr;
            const auto delimiter = delimiters.data<std::string_view>()[row];
            const auto cell = list_at(arrays, row);
            text.clear();
            bool first = true;
            for (uint64_t element = 0; element < cell.length; element++) {
                const auto index = cell.offset + element;
                const bool is_null = cell.elements->is_null(index);
                if (is_null && null_string == nullptr) {
                    continue;
                }
                if (!first) {
                    text.append(delimiter);
                }
                first = false;
                text.append(is_null ? *null_string : cell.elements->data<std::string_view>()[index]);
            }
            output.set_value(row, std::string_view{text});
        }
        return core::error_t::no_error();
    }

    // ---- set-returning ----------------------------------------------------------------------

    // unnest(array): a row per element.
    core::error_t
    expand_unnest(kernel_context& ctx, const data_chunk_t& inputs, std::pmr::vector<data_chunk_t>& outputs) {
        auto* resource = ctx.exec_context().resource();
        assert(inputs.size() == 1 && "expand kernel is invoked per input row");
        const auto& arrays = inputs.data[0];
        if (arrays.is_null(0)) {
            return core::error_t::no_error();
        }
        const auto cell = list_at(arrays, 0);
        std::pmr::vector<complex_logical_type> types(resource);
        types.push_back(cell.elements->type());
        for (uint64_t from = 0; from < cell.length; from += DEFAULT_VECTOR_CAPACITY) {
            const auto count = std::min<uint64_t>(DEFAULT_VECTOR_CAPACITY, cell.length - from);
            data_chunk_t chunk(resource, types, count);
            vector_ops::copy(*cell.elements, chunk.data[0], cell.offset + from + count, cell.offset + from, 0);
            chunk.set_cardinality(count);
            outputs.emplace_back(std::move(chunk));
        }
        return core::error_t::no_error();
    }

    // ---- registration -----------------------------------------------------------------------

    core::result_wrapper_t<fixed_t> element_of_first(std::pmr::memory_resource* resource,
                                                     const std::pmr::vector<fixed_t>& inputs) {
        if (inputs.empty() || inputs.front().type() != logical_type::LIST) {
            return core::error_t(core::error_code_t::internal_error, std::pmr::string{"unnest takes a list", resource});
        }
        return inputs.front().child_type();
    }

    core::result_wrapper_t<fixed_t> list_of_first(std::pmr::memory_resource* resource,
                                                  const std::pmr::vector<fixed_t>& inputs) {
        if (inputs.empty()) {
            return core::error_t(core::error_code_t::internal_error,
                                 std::pmr::string{"array_fill takes a value", resource});
        }
        return complex_logical_type::create_list(inputs.front());
    }

    // A list of the elements' type; an untyped NULL element gives none.
    core::result_wrapper_t<fixed_t> list_of_elements(std::pmr::memory_resource* resource,
                                                     const std::pmr::vector<fixed_t>& inputs) {
        for (const auto& input : inputs) {
            if (input.type() != logical_type::NA) {
                return complex_logical_type::create_list(input);
            }
        }
        return core::error_t(core::error_code_t::internal_error,
                             std::pmr::string{"ARRAY[...] needs an element of a known type", resource});
    }

    struct array_function_t {
        std::string_view name;
        std::string_view short_doc;
        std::string_view syntax;
        std::initializer_list<std::string_view> arguments;
        volatility_t volatility;
    };

    class array_registrar_t {
    public:
        explicit array_registrar_t(function_registry_t& registry)
            : registry_(registry)
            , resource_(registry.resource()) {}

        // One kernel per entry of `overloads`, all with the same result and kernel.
        void add(const array_function_t& function,
                 std::initializer_list<std::initializer_list<parameter_type>> overloads,
                 const output_type& result,
                 vector_exec_fn exec) const {
            size_t minimum = SIZE_MAX;
            size_t maximum = 0;
            for (const auto& overload : overloads) {
                minimum = std::min(minimum, overload.size());
                maximum = std::max(maximum, overload.size());
            }
            function_doc doc{resource_, function.short_doc, function.syntax, function.arguments, false};
            auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource_,
                                                                          function.name,
                                                                          minimum == maximum ? arity::fixed_num(minimum)
                                                                                             : arity::var_args(minimum),
                                                                          doc,
                                                                          overloads.size(),
                                                                          function.volatility);
            for (const auto& overload : overloads) {
                kernel_signature_t signature(function_type_t::vector,
                                             std::pmr::vector<parameter_type>(overload, resource_),
                                             std::pmr::vector<output_type>({result}, resource_));
                [[maybe_unused]] const auto added =
                    fn->add_kernel(resource_, vector_kernel{std::move(signature), exec});
                assert(!added.contains_error() && "array kernel must fit the declared slots and arity");
            }
            registry_.add_builtin(std::move(fn));
        }

    private:
        function_registry_t& registry_;
        std::pmr::memory_resource* resource_;
    };

} // namespace

namespace components::compute {

    // WARNING: uids must mirror the DEFAULT_FUNCTIONS entries array_append (183) .. unnest (203).
    void register_array_functions(function_registry_t& r) {
        auto* resource = r.resource();
        const array_registrar_t registrar{r};
        const auto array = parameter_type::array_of(0);
        const auto element = parameter_type::variable(0);
        const auto bigint = parameter_type::exact(logical_type::BIGINT);
        const auto boolean = parameter_type::exact(logical_type::BOOLEAN);
        const auto text = parameter_type::exact(logical_type::TEXT);
        const auto bigints = parameter_type::exact(complex_logical_type::create_list(logical_type::BIGINT));
        const auto texts = parameter_type::converted(complex_logical_type::create_list(logical_type::TEXT));
        const auto integer = output_type::fixed(logical_type::INTEGER);
        const auto immutable = volatility_t::immutable;

        registrar.add({"array_append",
                       "An array with an element added at its end",
                       "array_append(array, element) -> array",
                       {"array", "element"},
                       immutable},
                      {{array, element}},
                      output_type::same_type_at(0),
                      vector_array_append);
        registrar.add(
            {"array_cat", "Two arrays joined", "array_cat(array, array) -> array", {"array", "array"}, immutable},
            {{array, array}},
            output_type::same_type_at(0),
            vector_array_cat);
        registrar.add({"array_dims",
                       "The dimensions of an array as text, NULL for an empty one",
                       "array_dims(array) -> text; [1:length]",
                       {"array"},
                       immutable},
                      {{array}},
                      output_type::fixed(logical_type::TEXT),
                      vector_array_dims);
        registrar.add({"array_fill",
                       "An array of a value repeated",
                       "array_fill(value, dimensions [, lower_bounds]) -> array; one dimension, lower bound 1",
                       {"value", "dimensions", "lower_bounds"},
                       immutable},
                      {{element, bigints}, {element, bigints, bigints}},
                      output_type::computed(&list_of_first),
                      vector_array_fill);
        registrar.add({"array_length",
                       "The length of a dimension of an array",
                       "array_length(array, dimension) -> integer",
                       {"array", "dimension"},
                       immutable},
                      {{array, bigint}},
                      integer,
                      vector_array_bound<bound_t::length>);
        registrar.add({"array_lower",
                       "The lower bound of a dimension of an array",
                       "array_lower(array, dimension) -> integer; always 1",
                       {"array", "dimension"},
                       immutable},
                      {{array, bigint}},
                      integer,
                      vector_array_bound<bound_t::lower>);
        registrar.add({"array_ndims",
                       "The number of dimensions of an array, NULL for an empty one",
                       "array_ndims(array) -> integer; always 1",
                       {"array"},
                       immutable},
                      {{array}},
                      integer,
                      vector_array_ndims);
        registrar.add({"array_position",
                       "The subscript of the first element equal to a value, NULL when there is none",
                       "array_position(array, element [, start]) -> integer",
                       {"array", "element", "start"},
                       immutable},
                      {{array, element}, {array, element, bigint}},
                      integer,
                      vector_array_position);
        registrar.add({"array_positions",
                       "The subscripts of every element equal to a value",
                       "array_positions(array, element) -> integer[]",
                       {"array", "element"},
                       immutable},
                      {{array, element}},
                      output_type::fixed(complex_logical_type::create_list(logical_type::INTEGER)),
                      vector_array_positions);
        registrar.add({"array_prepend",
                       "An array with an element added at its start",
                       "array_prepend(element, array) -> array",
                       {"element", "array"},
                       immutable},
                      {{element, array}},
                      output_type::same_type_at(1),
                      vector_array_prepend);
        registrar.add({"array_remove",
                       "An array without the elements equal to a value",
                       "array_remove(array, element) -> array",
                       {"array", "element"},
                       immutable},
                      {{array, element}},
                      output_type::same_type_at(0),
                      vector_array_remove);
        registrar.add({"array_replace",
                       "An array with the elements equal to a value replaced",
                       "array_replace(array, from, to) -> array",
                       {"array", "from", "to"},
                       immutable},
                      {{array, element, element}},
                      output_type::same_type_at(0),
                      vector_array_replace);
        registrar.add(
            {"array_reverse", "An array in reverse order", "array_reverse(array) -> array", {"array"}, immutable},
            {{array}},
            output_type::same_type_at(0),
            vector_array_reverse);
        registrar.add({"array_sample",
                       "Some elements of an array, chosen at random",
                       "array_sample(array, n) -> array",
                       {"array", "n"},
                       volatility_t::volatile_},
                      {{array, bigint}},
                      output_type::same_type_at(0),
                      vector_array_sample);
        registrar.add({"array_shuffle",
                       "An array in a random order",
                       "array_shuffle(array) -> array",
                       {"array"},
                       volatility_t::volatile_},
                      {{array}},
                      output_type::same_type_at(0),
                      vector_array_shuffle);
        registrar.add({"array_sort",
                       "An array sorted",
                       "array_sort(array [, descending [, nulls_first]]) -> array",
                       {"array", "descending", "nulls_first"},
                       immutable},
                      {{array}, {array, boolean}, {array, boolean, boolean}},
                      output_type::same_type_at(0),
                      vector_array_sort);
        registrar.add({"array_to_string",
                       "The elements of an array as text, joined by a delimiter",
                       "array_to_string(array, delimiter [, null_string]) -> text",
                       {"array", "delimiter", "null_string"},
                       // stable: the text form of an element follows the session's settings
                       volatility_t::stable},
                      {{texts, text}, {texts, text, text}},
                      output_type::fixed(logical_type::TEXT),
                      vector_array_to_string);
        registrar.add({"array_upper",
                       "The upper bound of a dimension of an array",
                       "array_upper(array, dimension) -> integer",
                       {"array", "dimension"},
                       immutable},
                      {{array, bigint}},
                      integer,
                      vector_array_bound<bound_t::upper>);
        registrar.add({"cardinality",
                       "The number of elements of an array",
                       "cardinality(array) -> integer",
                       {"array"},
                       immutable},
                      {{array}},
                      integer,
                      vector_cardinality);
        registrar.add({"trim_array",
                       "An array without its last elements",
                       "trim_array(array, n) -> array",
                       {"array", "n"},
                       immutable},
                      {{array, bigint}},
                      output_type::same_type_at(0),
                      vector_trim_array);
        {
            function_doc doc{resource,
                             "A row per element of an array",
                             "unnest(array) -> setof element",
                             {"array"},
                             false};
            auto fn = core::pmr::make_polymorphic_unique<expand_function>(resource,
                                                                          "unnest",
                                                                          arity::unary(),
                                                                          doc,
                                                                          /*available_kernel_slots=*/size_t{1},
                                                                          immutable);
            kernel_signature_t signature(
                function_type_t::expand,
                std::pmr::vector<parameter_type>({array}, resource),
                std::pmr::vector<output_type>({output_type::computed(&element_of_first)}, resource));
            [[maybe_unused]] const auto added =
                fn->add_kernel(resource, expand_kernel{std::move(signature), expand_unnest});
            assert(!added.contains_error() && "unnest kernel must fit the declared slots and arity");
            r.add_builtin(std::move(fn));
        }
    }

    // WARNING: the uid must mirror the DEFAULT_FUNCTIONS entry array_construct (210). Internal: the transformer pins
    // it for an ARRAY[...] with an element computed per row; the elements meet at one type, as PostgreSQL's do.
    void register_array_construct(function_registry_t& r) {
        auto* resource = r.resource();
        function_doc doc{resource, "An array of its arguments", "ARRAY[element, ...] -> array", {"element"}, false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      array_construct_name,
                                                                      arity::var_args(1),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::immutable);
        kernel_signature_t signature(
            function_type_t::vector,
            std::pmr::vector<parameter_type>({parameter_type::variable(0)}, resource),
            std::pmr::vector<output_type>({output_type::computed(&list_of_elements)}, resource),
            /*variadic=*/true);
        [[maybe_unused]] const auto added =
            fn->add_kernel(resource, vector_kernel{std::move(signature), vector_array_construct});
        assert(!added.contains_error() && "array_construct kernel must fit its slot and arity");
        r.add_builtin(std::move(fn));
    }

} // namespace components::compute
