#include "../function.hpp"
#include "../kernel_utils.hpp"

#include <components/vector/cell_equal.hpp>

#include <cassert>
#include <cstdint>

using namespace components::compute;
using namespace components::types;
using namespace components::vector;

namespace {

    // num_nulls / num_nonnulls(value [, ...]): never NULL.
    template<bool CountNulls>
    core::error_t vector_count_nulls(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        auto* counts = output.data<int32_t>();
        for (uint64_t row = 0; row < inputs.size(); row++) {
            int32_t count = 0;
            for (const auto& column : inputs.data) {
                if (column.is_null(row) == CountNulls) {
                    ++count;
                }
            }
            counts[row] = count;
            output.set_null(row, false);
        }
        return core::error_t::no_error();
    }

    // left IS DISTINCT FROM right: a NULL is equal to a NULL and to nothing else; never NULL.
    core::error_t vector_is_distinct_from(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        auto* answers = output.data<bool>();
        for (uint64_t row = 0; row < inputs.size(); row++) {
            answers[row] = !cells_equal(inputs.data[0], row, inputs.data[1], row);
            output.set_null(row, false);
        }
        return core::error_t::no_error();
    }

    void add_function(function_registry_t& registry,
                      std::string_view name,
                      std::string_view short_doc,
                      std::string_view syntax,
                      std::initializer_list<std::string_view> arguments,
                      const arity& counts,
                      std::initializer_list<parameter_type> parameters,
                      logical_type result,
                      bool variadic,
                      vector_exec_fn exec) {
        auto* resource = registry.resource();
        function_doc doc{resource, short_doc, syntax, arguments, false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      name,
                                                                      counts,
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::immutable);
        kernel_signature_t signature(function_type_t::vector,
                                     std::pmr::vector<parameter_type>(parameters, resource),
                                     std::pmr::vector<output_type>({output_type::fixed(result)}, resource),
                                     variadic);
        [[maybe_unused]] const auto added = fn->add_kernel(resource, vector_kernel{std::move(signature), exec});
        assert(!added.contains_error() && "comparison kernel must fit the declared slots and arity");
        registry.add_builtin(std::move(fn));
    }

} // namespace

namespace components::compute {

    // WARNING: uids must mirror the DEFAULT_FUNCTIONS entries num_nonnulls (204) .. is_distinct_from (206).
    void register_comparison_functions(function_registry_t& r) {
        const auto any = parameter_type::exact(logical_type::ANY);
        add_function(r,
                     "num_nonnulls",
                     "The number of arguments that are not NULL",
                     "num_nonnulls(value [, ...]) -> integer",
                     {"value"},
                     arity::var_args(1),
                     {any},
                     logical_type::INTEGER,
                     /*variadic=*/true,
                     vector_count_nulls<false>);
        add_function(r,
                     "num_nulls",
                     "The number of arguments that are NULL",
                     "num_nulls(value [, ...]) -> integer",
                     {"value"},
                     arity::var_args(1),
                     {any},
                     logical_type::INTEGER,
                     /*variadic=*/true,
                     vector_count_nulls<true>);
        add_function(r,
                     is_distinct_from_name,
                     "Whether two values differ, a NULL being equal to a NULL",
                     "is_distinct_from(left, right) -> boolean; what IS [NOT] DISTINCT FROM lowers to",
                     {"left", "right"},
                     arity::binary(),
                     {parameter_type::variable(0), parameter_type::variable(0)},
                     logical_type::BOOLEAN,
                     /*variadic=*/false,
                     vector_is_distinct_from);
    }

} // namespace components::compute
