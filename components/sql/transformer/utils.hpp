#pragma once

#include <core/result_wrapper.hpp>

#include <components/base/collection_full_name.hpp>
#include <components/catalog/results/ddl_result.hpp>
#include <components/expressions/forward.hpp>
#include <components/expressions/key.hpp>
#include <components/logical_plan/node_aggregate.hpp>
#include <components/logical_plan/node_alter_table.hpp>
#include <components/logical_plan/node_catalog_resolve.hpp>
#include <components/logical_plan/node_drop.hpp>
#include <components/logical_plan/node_join.hpp>
#include <components/sql/parser/nodes/parsenodes.h>
#include <components/sql/parser/pg_functions.h>
#include <components/table/column_definition.hpp>
#include <components/table/constraint.hpp>
#include <components/types/types.hpp>
#include <components/vector/vector.hpp>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace components::sql::transform {
    inline constexpr size_t MAX_COLUMN_REF_SEGMENTS = 5;

#ifdef DEV_MODE
    void note_promoted_rows(uint64_t rows) noexcept;
    uint64_t insert_promote_rows() noexcept;
    void reset_insert_promote_rows() noexcept;
#endif
    template<class T>
    static T& pg_cast(Node& node) {
        return reinterpret_cast<T&>(node);
    }

    template<class T>
    static T* pg_ptr_cast(void* ptr) {
        return reinterpret_cast<T*>(ptr);
    }

    template<class T>
    static T* pg_ptr_assert_cast(void* ptr, [[maybe_unused]] NodeTag tag) {
        assert(nodeTag(ptr) == tag);
        return pg_ptr_cast<T>(ptr);
    }

    inline Node& pg_cell_to_node_cast(void* node) { return pg_cast<Node&>(*reinterpret_cast<Node*>(node)); }

    // A list the grammar left out (null), wrote empty (the NIL sentinel) or filled with nothing.
    inline bool is_empty_list(const List* list) { return list == nullptr || list == NIL || list->lst.empty(); }

    // A string literal written without a cast: PostgreSQL 18 types it unknown.
    inline bool is_quoted_literal(Node* node) {
        return nodeTag(node) == T_A_Const && pg_ptr_cast<A_Const>(node)->val.type == T_String;
    }

    // Calls `visit` on each operand of the expression `node` (a null one too), in the order PostgreSQL 18 transforms
    // them; false for a node whose operands it does not know. A column, a constant, a $n and a sub-query have none
    // here: their readers handle them.
    template<typename Visit>
    bool for_each_operand(Node* node, Visit&& visit) {
        const auto list = [&visit](const List* items) {
            if (!is_empty_list(items)) {
                for (const auto& item : items->lst) {
                    visit(pg_ptr_cast<Node>(item.data));
                }
            }
        };
        switch (nodeTag(node)) {
            case T_A_Expr:
                visit(pg_ptr_cast<A_Expr>(node)->lexpr);
                visit(pg_ptr_cast<A_Expr>(node)->rexpr);
                return true;
            case T_FuncCall:
                list(pg_ptr_cast<FuncCall>(node)->args);
                visit(pg_ptr_cast<FuncCall>(node)->agg_filter);
                return true;
            case T_TypeCast:
                visit(pg_ptr_cast<TypeCast>(node)->arg);
                return true;
            case T_NullTest:
                visit(pg_ptr_cast<Node>(pg_ptr_cast<NullTest>(node)->arg));
                return true;
            case T_BooleanTest:
                visit(pg_ptr_cast<Node>(pg_ptr_cast<BooleanTest>(node)->arg));
                return true;
            case T_CoalesceExpr:
                list(pg_ptr_cast<CoalesceExpr>(node)->args);
                return true;
            case T_MinMaxExpr:
                list(pg_ptr_cast<MinMaxExpr>(node)->args);
                return true;
            case T_A_ArrayExpr:
                list(pg_ptr_cast<A_ArrayExpr>(node)->elements);
                return true;
            case T_A_Indirection:
                visit(pg_ptr_cast<A_Indirection>(node)->arg);
                return true;
            case T_CaseExpr: {
                auto* expr = pg_ptr_cast<CaseExpr>(node);
                visit(pg_ptr_cast<Node>(expr->arg));
                if (!is_empty_list(expr->args)) {
                    for (const auto& item : expr->args->lst) {
                        auto* when = pg_ptr_cast<CaseWhen>(item.data);
                        visit(pg_ptr_cast<Node>(when->expr));
                        visit(pg_ptr_cast<Node>(when->result));
                    }
                }
                visit(pg_ptr_cast<Node>(expr->defresult));
                return true;
            }
            case T_List:
                list(pg_ptr_cast<List>(node));
                return true;
            default:
                return false;
        }
    }

    bool string_to_double(const char* buf, size_t len, double& result /*, char decimal_separator*/);

    inline std::string construct(const char* ptr) { return ptr ? ptr : std::string(); }

    inline std::string construct_alias(Alias* alias) { return alias ? construct(alias->aliasname) : std::string(); }

    core::result_wrapper_t<std::pmr::string> indices_to_str(std::pmr::memory_resource* resource, A_Indices* indices);

    // Refuses FuncCall decorations nothing downstream reads: OVER, VARIADIC, aggregate ORDER BY/WITHIN GROUP.
    core::error_t refuse_dropped_call_decorations(std::pmr::memory_resource* resource, const FuncCall& call);

    inline qualified_name_t rangevar_to_qualified_name(RangeVar* table) {
        return qualified_name_t{core::connection_name_t{construct(table->uid)},
                                core::dbname_t{construct(table->catalogname)},
                                core::schema_t{construct(table->schemaname)},
                                core::relname_t{construct(table->relname)}};
    }

    // Every REFERENCES target among `table_elts`, with the table that owns the key.
    void register_referenced_tables(logical_plan::catalog_resolves_t* resolves,
                                    const qualified_name_t& owner,
                                    PGList& table_elts);

    enum table_name
    {
        table = 1,
        schema_table = 2,
        database_schema_table = 3,
        connection_database_schema_table = 4
    };

    inline core::result_wrapper_t<qualified_name_t> qualified_name_of(std::pmr::memory_resource* resource,
                                                                      const List& parts) {
        std::vector<std::string> segments;
        for (const auto& cell : parts.lst) {
            segments.emplace_back(strVal(cell.data));
        }
        switch (static_cast<table_name>(segments.size())) {
            case table:
                return qualified_name_t{core::relname_t{segments[0]}};
            case schema_table:
                return qualified_name_t{core::schema_t{segments[0]}, core::relname_t{segments[1]}};
            case database_schema_table:
                return qualified_name_t{core::dbname_t{segments[0]},
                                        core::schema_t{segments[1]},
                                        core::relname_t{segments[2]}};
            case connection_database_schema_table:
                return qualified_name_t{core::connection_name_t{segments[0]},
                                        core::dbname_t{segments[1]},
                                        core::schema_t{segments[2]},
                                        core::relname_t{segments[3]}};
        }
        std::pmr::string msg{"name has ", resource};
        msg += std::to_string(segments.size());
        msg += " parts; write it as [connection.][database.][schema.]name";
        return core::error_t{core::error_code_t::sql_parse_error, std::move(msg)};
    }

    // What a node keeps of the name it was written with.
    enum class target_slots
    {
        schema,
        relation
    };

    inline const std::string& visible_name(const qualified_name_t& name, const std::string& alias) noexcept {
        return alias.empty() ? name.collection.t : alias;
    }

    struct from_element_t {
        qualified_name_t name;
        std::string alias;
        expressions::source_element_id_t source_element = expressions::NO_SOURCE_ELEMENT;

        const std::string& visible_name() const noexcept { return transform::visible_name(name, alias); }
        // Whether `table`, the qualification of a column, can name this element.
        bool may_be(const qualified_name_t& table) const;
    };

    struct column_ref_t;

    struct name_collection_t {
        qualified_name_t left_name;
        std::string left_alias;
        // The left input's id: a FROM element, or a nested join that has no name.
        expressions::source_element_id_t left_element = expressions::NO_SOURCE_ELEMENT;
        qualified_name_t right_name;
        std::string right_alias;
        expressions::source_element_id_t right_element = expressions::NO_SOURCE_ELEMENT;
        std::vector<from_element_t> extra_left; // FROM elements that belong to left but came in through a nested join

        struct using_column_t {
            std::string name;
            logical_plan::join_type join;
            // The input whose copy the bare name stands for.
            expressions::source_element_id_t source_element;
        };
        std::vector<using_column_t> using_columns;
        const using_column_t* using_column(std::string_view name) const;
        // The CTEs among the elements: they are in no schema.
        std::vector<std::string> cte_names;

        bool is_left_table(const std::string& name) const;
        bool is_right_table(const std::string& name) const;
        // Whether `table`, the qualification of a column, can name one of the elements.
        bool may_hold(const qualified_name_t& table) const;

        // The element `ref` names. One written with fewer parts than `ref` may be it: that is left to `resolves`, to be
        // confirmed once the table is found.
        core::result_wrapper_t<expressions::source_element_id_t>
        resolve(std::pmr::memory_resource* resource,
                const column_ref_t& ref,
                logical_plan::catalog_resolves_t* resolves) const;
        // The id of the FROM element visible as `name`; NO_SOURCE_ELEMENT when none is.
        expressions::source_element_id_t element_named(const std::string& name) const;

        core::error_t refuse_indistinguishable_elements(std::pmr::memory_resource* resource) const;
    };

    struct column_ref_t {
        // The relation the column is qualified with, as written; empty for a bare column.
        qualified_name_t table;
        expressions::key_t field;

        explicit column_ref_t(std::pmr::memory_resource* resource)
            : field(resource) {}
        explicit column_ref_t(expressions::key_t field)
            : field(std::move(field)) {}

        bool is_qualified() const noexcept { return !table.collection.t.empty(); }
    };

    // The relation a column is qualified with, as written; empty for a bare column or one of too many parts.
    qualified_name_t qualification_of(const ColumnRef* ref);
    core::result_wrapper_t<column_ref_t> columnref_to_field(std::pmr::memory_resource* resource,
                                                            ColumnRef* ref,
                                                            const name_collection_t& names,
                                                            logical_plan::catalog_resolves_t* resolves);
    core::result_wrapper_t<column_ref_t> indirection_to_field(std::pmr::memory_resource* resource,
                                                              A_Indirection* indirection,
                                                              const name_collection_t& names,
                                                              logical_plan::catalog_resolves_t* resolves);
    core::result_wrapper_t<column_ref_t> node_to_field(std::pmr::memory_resource* resource,
                                                       Node* node,
                                                       const name_collection_t& names,
                                                       logical_plan::catalog_resolves_t* resolves);

    inline logical_plan::join_type jointype_to_ql(JoinExpr* join) {
        switch (join->jointype) {
            case JOIN_FULL:
                return logical_plan::join_type::full;
            case JOIN_INNER:
                return (join->quals || (join->usingClause && !join->usingClause->lst.empty()))
                           ? logical_plan::join_type::inner
                           : logical_plan::join_type::cross;
            case JOIN_LEFT:
                return logical_plan::join_type::left;
            case JOIN_RIGHT:
                return logical_plan::join_type::right;
            // Only the pull-up of a sub-link writes these: SQL has no syntax for them.
            case JOIN_SEMI:
                return logical_plan::join_type::semi;
            case JOIN_ANTI:
                return logical_plan::join_type::anti;
            default:
                return logical_plan::join_type::invalid;
        }
    }

    inline expressions::compare_type get_compare_type(std::string_view str) {
        static const std::unordered_map<std::string_view, expressions::compare_type> lookup = {
            {"==", expressions::compare_type::eq},
            {"=", expressions::compare_type::eq},
            {"!=", expressions::compare_type::ne},
            {"<>", expressions::compare_type::ne},
            {"<", expressions::compare_type::lt},
            {"<=", expressions::compare_type::lte},
            {">", expressions::compare_type::gt},
            {">=", expressions::compare_type::gte},
            {"regexp", expressions::compare_type::regex},
            {"~~", expressions::compare_type::regex}};

        if (auto it = lookup.find(str); it != lookup.end()) {
            return it->second;
        }

        return expressions::compare_type::invalid;
    }

    types::complex_logical_type sub_query_placeholder(SubLinkType kind);

    inline types::logical_type get_logical_type(std::string_view str) {
        static const std::unordered_map<std::string_view, types::logical_type> lookup = {
            {"int2", types::logical_type::SMALLINT},
            {"int4", types::logical_type::INTEGER},
            {"int8_t", types::logical_type::BIGINT},
            {"bool", types::logical_type::BOOLEAN},
            {"float4", types::logical_type::FLOAT},
            {"float8", types::logical_type::DOUBLE},
            {"bit", types::logical_type::BIT},
            {"numeric", types::logical_type::DECIMAL},

            {"double", types::logical_type::DOUBLE},
            {"tinyint", types::logical_type::TINYINT},
            {"hugeint", types::logical_type::HUGEINT},
            {"date", types::logical_type::DATE},
            {"time", types::logical_type::TIME},
            {"timetz", types::logical_type::TIME_TZ},
            {"timestamp", types::logical_type::TIMESTAMP},
            {"timestamptz", types::logical_type::TIMESTAMP_TZ},
            {"interval", types::logical_type::INTERVAL},
            {"blob", types::logical_type::BLOB},
            {"utinyint", types::logical_type::UTINYINT},
            {"usmallint", types::logical_type::USMALLINT},
            {"uinteger", types::logical_type::UINTEGER},
            {"uint", types::logical_type::UINTEGER},
            {"ubigint", types::logical_type::UBIGINT},
            {"uhugeint", types::logical_type::UHUGEINT},
            {"pointer", types::logical_type::POINTER},
            {"uuid", types::logical_type::UUID},
            {"string", types::logical_type::TEXT},
            {"varchar", types::logical_type::TEXT},
            {"text", types::logical_type::TEXT},
            {"bpchar", types::logical_type::TEXT},
        };

        if (auto it = lookup.find(str); it != lookup.end()) {
            return it->second;
        }

        return types::logical_type::UNKNOWN;
    }

    inline bool is_arithmetic_operator(std::string_view op) {
        return op == "+" || op == "-" || op == "*" || op == "/" || op == "%" || op == "&" || op == "|" || op == "#" ||
               op == "~" || op == "<<" || op == ">>";
    }

    // [NOT] [I]LIKE (~~ ~~* !~~ !~~*) and the regular expression matches ~ ~* !~ !~*
    bool is_match_operator(std::string_view op);
    // A match: any match operator but a prefix `~`, the bitwise NOT
    bool is_match_expression(const A_Expr* node, std::string_view op);

    // Peels every `+`-layer off an expression; returns nullptr for a malformed `+` with no operand.
    inline Node* strip_unary_plus(Node* node) {
        while (node && nodeTag(node) == T_A_Expr) {
            auto* plus = pg_ptr_cast<A_Expr>(node);
            if (plus->lexpr != nullptr || !plus->name || plus->name->lst.empty() ||
                std::string_view(strVal(plus->name->lst.front().data)) != "+") {
                break;
            }
            node = plus->rexpr;
        }
        return node;
    }

    inline expressions::scalar_type get_arithmetic_scalar_type(std::string_view op) {
        if (op == "+")
            return expressions::scalar_type::add;
        if (op == "-")
            return expressions::scalar_type::subtract;
        if (op == "*")
            return expressions::scalar_type::multiply;
        if (op == "/")
            return expressions::scalar_type::divide;
        if (op == "%")
            return expressions::scalar_type::mod;
        if (op == "&")
            return expressions::scalar_type::bit_and;
        if (op == "|")
            return expressions::scalar_type::bit_or;
        if (op == "#")
            return expressions::scalar_type::bit_xor;
        if (op == "~")
            return expressions::scalar_type::bit_not;
        if (op == "<<")
            return expressions::scalar_type::shift_left;
        if (op == ">>")
            return expressions::scalar_type::shift_right;
        return expressions::scalar_type::invalid;
    }

    enum class operator_fixity_t
    {
        infix,
        prefix,
        postfix
    };

    struct operator_function_t {
        std::string_view name;
        operator_fixity_t fixity;
    };

    operator_function_t operator_function(std::string_view op);

    // On a computing table (relkind='g'), nested fields flatten into one column named by the '/'-joined path.
    bool is_jsonb_nav_operator(std::string_view op);

    bool jsonb_nav_returns_scalar(std::string_view op);

    // True for operators whose right operand is a whole path, not a single key.
    bool jsonb_op_takes_path(std::string_view op);

    std::string node_tag_to_string(NodeTag type);
    std::string expr_kind_to_string(A_Expr_Kind type);

    // Slices the CHECK expression out of the raw SQL text rather than rebuilding it, so the round trip is exact.
    core::result_wrapper_t<std::string>
    slice_check_expression(std::pmr::memory_resource* resource, const char* raw_sql, int check_location);

    core::result_wrapper_t<types::complex_logical_type> get_type(std::pmr::memory_resource* resource, TypeName* type);
    core::result_wrapper_t<std::pmr::vector<types::complex_logical_type>> get_types(std::pmr::memory_resource* resource,
                                                                                    PGList& list);

    // A literal wider than the scanner's 32-bit `ival` arrives as T_Float digits, since atof would round it.
    enum class integer_text_t
    {
        not_an_integer, // a fraction or an exponent — a real float, atof is correct for it
        out_of_range,   // plain digits, but more magnitude than the widest integer we store
        exact           // the out-parameter holds it, digit for digit
    };

    // Sign + decimal digits only; int128 ceiling matches DECIMAL_MAX_WIDTH == 38.
    integer_text_t parse_exact_integer(std::string_view text, types::int128_t& out);

    // Unreachable by the signed reader (UHUGEINT's top half); a '-' sign reports out_of_range, not wrapping.
    integer_text_t parse_exact_unsigned_integer(std::string_view text, types::uint128_t& out);

    // value * 10^scale, rounding half-away-from-zero past `scale`; too many integer-part digits is a refusal.
    core::result_wrapper_t<types::int128_t>
    parse_exact_decimal(std::pmr::memory_resource* resource, std::string_view text, uint8_t width, uint8_t scale);

    struct numeric_literal_t {
        types::logical_type type{types::logical_type::BIGINT};
        int64_t as_int64{0};
        types::int128_t as_int128{0};
        types::uint128_t as_uint128{0};
        double as_double{0.0};
        // Width and scale when type == DECIMAL; unscaled value is stored in as_int128.
        uint8_t decimal_width{0};
        uint8_t decimal_scale{0};
    };

    // BIGINT/HUGEINT/UHUGEINT by magnitude, an ordinary fractional literal is an exact DECIMAL typed by its
    // writing (exponent notation stays DOUBLE); out-of-range is refused, not rounded.
    core::result_wrapper_t<numeric_literal_t> parse_numeric_literal(std::pmr::memory_resource* resource, Value* value);

    core::result_wrapper_t<vector::vector_t> numeric_literal_value(std::pmr::memory_resource* resource, Value* value);

    // The digits of a fractional numeric literal; a DECIMAL-typed caller re-reads them with parse_exact_decimal.
    std::string_view fractional_literal_text(Node* node);

    // A one-row CONSTANT vector. A cast that needs the catalog or the session's zone leaves its literal as written, of
    // another type than the cast names; a TRY_CAST that fails gives a NULL of its type.
    core::result_wrapper_t<vector::vector_t> get_value(std::pmr::memory_resource* resource, Node* node);
    core::result_wrapper_t<vector::vector_t> get_array(std::pmr::memory_resource* resource, PGList* list);

    core::result_wrapper_t<vector::vector_t> evaluate_const_a_expr(std::pmr::memory_resource* resource, A_Expr* node);

    // gram.y maps empty and RESTRICT both to DROP_RESTRICT -> restrict_ (PostgreSQL parity, #638).
    components::catalog::drop_behavior_t drop_behavior_of(DropBehavior written) noexcept;

    core::result_wrapper_t<std::vector<table::column_definition_t>>
    get_column_definitions(std::pmr::memory_resource* resource, PGList& table_elts);
    // Both append to `check_expressions` one entry per constraint returned: a CHECK's parsed expression, nullptr for
    // any other kind.
    core::result_wrapper_t<std::vector<table::table_constraint_t>>
    extract_table_constraints(std::pmr::memory_resource* resource,
                              PGList& table_elts,
                              const char* raw_sql,
                              std::vector<Node*>* check_expressions);

    core::result_wrapper_t<std::vector<table::table_constraint_t>>
    extract_column_constraints(std::pmr::memory_resource* resource,
                               PGList& table_elts,
                               const char* raw_sql,
                               std::vector<Node*>* check_expressions);

    // catalog_resolves lives OUTSIDE the plan trees; entries dedupe across sub-queries naming the same table.
    enum class constraint_resolve_kind
    {
        none,
        outgoing,
        // No enforcement decode: DROP CONSTRAINT must not refuse on the catalog state it exists to repair.
        names_only
    };

    // Names a hand-built plan node's catalog target — what transform_* does for SQL-built plans.
    logical_plan::node_ptr
    name_catalog_target(const core::schema_t& schema, const core::relname_t& relname, logical_plan::node_ptr node);

    // An unqualified REFERENCES target of the table `owner`: looked up in the schema the owner is found in, after
    // the owner.
    void register_catalog_resolve_table_in_owner_schema(std::pmr::memory_resource* resource,
                                                        logical_plan::catalog_resolves_t* resolves,
                                                        const qualified_name_t& owner,
                                                        const std::string& relname,
                                                        constraint_resolve_kind with_constraints);

    // A relation as written, every slot included.
    void register_catalog_resolve_table(std::pmr::memory_resource* resource,
                                        logical_plan::catalog_resolves_t* resolves,
                                        const qualified_name_t& name,
                                        constraint_resolve_kind with_constraints = constraint_resolve_kind::none);

    // A user type as written: its name with the database and schema it was qualified with (collection holds the
    // type name).
    qualified_name_t type_reference_of(const types::complex_logical_type& type);

    void register_catalog_resolve_types(std::pmr::memory_resource* resource,
                                        logical_plan::catalog_resolves_t* resolves,
                                        std::span<const qualified_name_t> type_names);

    core::result_wrapper_t<function_qualified_name_t> called_function(std::pmr::memory_resource* resource,
                                                                      const List* funcname);

    // A database by its connection (empty: a local database) and name; the empty name is the current database and
    // needs no lookup.
    void register_catalog_resolve_database(std::pmr::memory_resource* resource,
                                           logical_plan::catalog_resolves_t* resolves,
                                           const std::string& connection,
                                           const std::string& database);

    // The schema of `name` (its database and schema slots); nothing for a name without a schema.
    void register_catalog_resolve_namespace(std::pmr::memory_resource* resource,
                                            logical_plan::catalog_resolves_t* resolves,
                                            const qualified_name_t& name);

    void register_catalog_resolve_tables(std::pmr::memory_resource* resource,
                                         logical_plan::catalog_resolves_t* resolves,
                                         std::span<const qualified_name_t> names);
} // namespace components::sql::transform