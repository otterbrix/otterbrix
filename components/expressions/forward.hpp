#pragma once

#include <components/operators/operator_code.hpp>
#include <core/parameter_id.hpp>

namespace components::expressions {

    using hash_t = std::size_t;

    enum class expression_group : uint8_t
    {
        invalid,
        compare,
        aggregate,
        scalar,
        sort,
        function,
        cast
    };

    // How many values an expression yields per group of input rows
    enum class cardinality_t : uint8_t
    {
        unknown,
        constant,
        row,
        group
    };

    enum class compare_type : uint8_t
    {
        invalid,
        eq,
        ne,
        gt,
        lt,
        gte,
        lte,
        regex,
        any,
        all,
        union_and,
        union_or,
        union_not,
        all_true,
        all_false,
        all_unknown,
        is_null,
        is_not_null
    };

    enum class scalar_type : uint8_t
    {
        invalid,
        constant,
        get_field,
        group_field,
        add,
        subtract,
        multiply,
        divide,
        mod,
        case_expr,
        coalesce,
        case_when,
        unary_minus,
        bit_and,
        bit_or,
        bit_xor,
        bit_not,
        shift_left,
        shift_right,
        star_expand,
        // JSONB table-valued operators on computing tables. Both carry a path
        // prefix in the expression key; validate_logical_plan expands them into
        // get_field columns against the resolved schema:
        //   jsonb_expand — '->' / '#>' : columns under the prefix, rerooted
        //   jsonb_delete — '-'  / '#-' : all columns EXCEPT those under the prefix
        jsonb_expand,
        jsonb_delete,
        // An aggregate's FILTER (WHERE p): the last argument of the call, its one param the predicate. The
        // aggregate folds only the rows where p is true; the function never sees it as an argument.
        aggregate_filter,

        // used only by old python integration, but are not processed, because all of them are functions
        round,
        ceil,
        floor,
        abs,
        pow,
        sqrt,
    };

    enum class sort_order : std::int8_t
    {
        desc = -1,
        asc = 1
    };

    // `default` -> placement was not specified and must be resolved from the
    // sort direction per the SQL standard: ASC -> nulls last, DESC -> nulls first.
    enum class sort_null_order : std::int8_t
    {
        nulls_default = 0,
        nulls_first = 1,
        nulls_last = 2
    };

    // data source id, used internally instead of strings
    using source_element_id_t = uint32_t;
    inline constexpr source_element_id_t NO_SOURCE_ELEMENT = 0;

    std::string to_string(compare_type type);

    std::string to_string(scalar_type type);

    operators::operator_code to_operator_code(scalar_type type) noexcept;
    operators::operator_code to_operator_code(compare_type type) noexcept;

    template<class OStream>
    OStream& operator<<(OStream& stream, const compare_type& type) {
        if (type == compare_type::union_and) {
            stream << "$and";
        } else if (type == compare_type::union_or) {
            stream << "$or";
        } else if (type == compare_type::union_not) {
            stream << "$not";
        } else {
            stream << "$" << to_string(type);
        }
        return stream;
    }

} // namespace components::expressions
