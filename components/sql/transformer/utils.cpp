#include "utils.hpp"

#include <components/base/identifier_types.hpp>
#include <components/casts/default_casts.hpp>
#include <components/catalog/system_table_schemas.hpp>
#include <components/catalog/type_display.hpp>
#include <components/execution_context/graph_execution_context.hpp>
#include <components/logical_plan/node_catalog_resolve.hpp>
#include <components/logical_plan/node_create_collection.hpp>
#include <components/logical_plan/node_create_index.hpp>
#include <components/logical_plan/node_delete.hpp>
#include <components/logical_plan/node_drop.hpp>
#include <components/logical_plan/node_insert.hpp>
#include <components/logical_plan/node_sequence.hpp>
#include <components/logical_plan/node_update.hpp>
#include <components/operators/operator_code.hpp>
#include <components/vector/operations/apply_operator.hpp>
#include <components/vector/vector_builders.hpp>
#include <components/vector/vector_operations.hpp>
#include <core/date/date_parse.hpp>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cassert>
#include <cctype>
#include <charconv>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <optional>
#include <string_view>

#include <absl/numeric/int128.h>

namespace components::sql::transform {
    namespace {
        struct element_view_t {
            const qualified_name_t* name;
            const std::string* alias;
            expressions::source_element_id_t source_element;

            bool exists() const noexcept { return !name->collection.t.empty() || !alias->empty(); }
            const std::string& visible_name() const noexcept { return transform::visible_name(*name, *alias); }
        };

        std::vector<element_view_t> elements_of(const name_collection_t& names) {
            std::vector<element_view_t> elements;
            elements.reserve(names.extra_left.size() + 2);
            elements.push_back({&names.left_name, &names.left_alias, names.left_element});
            for (const auto& element : names.extra_left) {
                elements.push_back({&element.name, &element.alias, element.source_element});
            }
            elements.push_back({&names.right_name, &names.right_alias, names.right_element});
            return elements;
        }

        bool answers(const element_view_t& element, const qualified_name_t& table) {
            auto slot_answers = [](const std::string& reference, const std::string& element) {
                return reference.empty() || reference == element;
            };

            if (!element.alias->empty()) {
                return table == qualified_name_t{core::relname_t{*element.alias}};
            }
            return slot_answers(table.connection.t, element.name->connection.t) &&
                   slot_answers(table.database.t, element.name->database.t) &&
                   slot_answers(table.schema.t, element.name->schema.t) &&
                   slot_answers(table.collection.t, element.name->collection.t);
        }

        // Whether `table`, of more parts than `element` is written with, can still name it. The first of three parts is
        // a local database or a connection, so it may stand for either of the other name's.
        bool may_answer(const element_view_t& element, const qualified_name_t& table) {
            const auto& name = *element.name;
            if (!element.alias->empty() || name.collection != table.collection) {
                return false;
            }
            if (!name.schema.t.empty() && name.schema != table.schema) {
                return false;
            }
            if (name.database.t.empty() || table.database.t.empty()) {
                return true;
            }
            if (name.connection.t.empty() == table.connection.t.empty()) {
                return name.connection == table.connection && name.database == table.database;
            }
            return name.connection.t.empty() ? name.database.t == table.connection.t
                                             : name.connection.t == table.database.t;
        }

        bool is_cte(const name_collection_t& names, const element_view_t& element) {
            return element.name->schema.t.empty() &&
                   std::find(names.cte_names.begin(), names.cte_names.end(), element.name->collection.t) !=
                       names.cte_names.end();
        }

        std::string spell(const element_view_t& element) {
            return element.alias->empty() ? element.name->to_string() : *element.alias;
        }

        std::string spell(const column_ref_t& ref) {
            const std::string qualification = ref.table.to_string();
            const std::string column = ref.field.as_string();
            return qualification.empty() ? column : qualification + "." + column;
        }

        enum class refusal_reason
        {
            ambiguous,
            no_such_name,
            qualification_differs,
            hidden_by_alias,
            alias_is_not_qualifiable,
        };

        core::error_t refusal(std::pmr::memory_resource* resource,
                              const column_ref_t& ref,
                              refusal_reason reason,
                              const std::string& detail) {
            const std::string reference = spell(ref);
            const std::string column = ref.field.as_string();
            std::string message;
            switch (reason) {
                case refusal_reason::ambiguous:
                    message = "column reference \"" + reference + "\" is ambiguous: " + detail + " all answer to it";
                    return core::error_t{core::error_code_t::ambiguous_alias, std::pmr::string{message, resource}};
                case refusal_reason::hidden_by_alias:
                    message = "invalid reference to FROM-clause entry for \"" + reference +
                              "\": the table is there under the alias \"" + detail + "\" — write \"" + detail + "." +
                              column + "\"";
                    break;
                case refusal_reason::alias_is_not_qualifiable:
                    message = "invalid reference to FROM-clause entry for \"" + reference + "\": \"" + detail +
                              "\" is an alias and takes no qualification — write \"" + detail + "." + column + "\"";
                    break;
                case refusal_reason::qualification_differs:
                    message = "invalid reference to FROM-clause entry for \"" + reference +
                              "\": no element of FROM is written that way, the nearest is \"" + detail + "\"";
                    break;
                default:
                    message = "invalid reference to FROM-clause entry for \"" + reference +
                              "\": no element of FROM carries that name";
                    break;
            }
            return core::error_t{core::error_code_t::table_not_exists, std::pmr::string{message, resource}};
        }
    } // namespace

    bool string_to_double(const char* buf, size_t len, double& result /*, char decimal_separator = '.'*/) {
        while (len > 0 && std::isspace(*buf)) {
            buf++;
            len--;
        }
        if (len == 0) {
            return false;
        }
        if (*buf == '+') {
            buf++;
            len--;
        }

        std::string str(buf, len);
        const char* start = str.c_str();
        char* endptr = nullptr;

        result = std::strtod(start, &endptr);

        if (start == endptr) {
            return false;
        }
        while (*endptr != '\0' && std::isspace(*endptr)) {
            endptr++;
        }

        return *endptr == '\0';
    }

    core::result_wrapper_t<std::pmr::string> indices_to_str(std::pmr::memory_resource* resource, A_Indices* indices) {
        if (indices->lidx) {
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{"an array slice subscript is not supported here", resource});
        }
        if (!indices->uidx || nodeTag(indices->uidx) != T_A_Const) {
            return core::error_t(
                core::error_code_t::sql_parse_error,
                std::pmr::string{"an array subscript must be an integer literal, not a computed expression", resource});
        }
        Value* val = &pg_ptr_cast<A_Const>(indices->uidx)->val;
        // `ival`/`str` share a union slot; reading `ival` when the tag is T_Float renders a pointer's bits.
        switch (nodeTag(val)) {
            case T_Integer:
                return core::pmr::to_pmr_string(resource, intVal(val));
            case T_Float: {
                const std::string_view text{strVal(val)};
                const bool digits_only =
                    !text.empty() && text.find_first_not_of("0123456789") == std::string_view::npos;
                if (digits_only) {
                    return std::pmr::string{text, resource};
                }
                std::pmr::string msg{"an array subscript must be an integer literal, got: ", resource};
                msg += text;
                return core::error_t(core::error_code_t::sql_parse_error, std::move(msg));
            }
            default: {
                std::pmr::string msg{"an array subscript must be an integer literal, got ", resource};
                msg += node_tag_to_string(nodeTag(val));
                return core::error_t(core::error_code_t::sql_parse_error, std::move(msg));
            }
        }
    }

    bool name_collection_t::is_left_table(const std::string& name) const {
        if (name.empty()) {
            return false;
        }
        if (name == visible_name(left_name, left_alias)) {
            return true;
        }
        return std::any_of(extra_left.begin(), extra_left.end(), [&name](const from_element_t& element) {
            return element.visible_name() == name;
        });
    }

    bool name_collection_t::is_right_table(const std::string& name) const {
        return !name.empty() && name == visible_name(right_name, right_alias);
    }

    expressions::source_element_id_t name_collection_t::element_named(const std::string& name) const {
        for (const auto& element : elements_of(*this)) {
            if (element.exists() && element.visible_name() == name) {
                return element.source_element;
            }
        }
        return expressions::NO_SOURCE_ELEMENT;
    }

    bool name_collection_t::may_hold(const qualified_name_t& table) const {
        const auto elements = elements_of(*this);
        return std::any_of(elements.begin(), elements.end(), [&](const element_view_t& element) {
            return element.exists() &&
                   (answers(element, table) || (!is_cte(*this, element) && may_answer(element, table)));
        });
    }

    bool from_element_t::may_be(const qualified_name_t& table) const {
        const element_view_t element{&name, &alias, source_element};
        return answers(element, table) || may_answer(element, table);
    }

    core::result_wrapper_t<expressions::source_element_id_t>
    name_collection_t::resolve(std::pmr::memory_resource* resource,
                               const column_ref_t& ref,
                               logical_plan::catalog_resolves_t* resolves) const {
        const auto elements = elements_of(*this);

        const element_view_t* answered = nullptr;
        std::string answering;
        size_t count = 0;
        for (const auto& element : elements) {
            if (!element.exists() || !answers(element, ref.table)) {
                continue;
            }
            ++count;
            answered = &element;
            if (!answering.empty()) {
                answering += ", ";
            }
            answering += spell(element);
        }
        if (count == 1) {
            return answered->source_element;
        }
        if (count > 1) {
            return refusal(resource, ref, refusal_reason::ambiguous, answering);
        }

        // Of `t` and `s.t`, `d.s.t` is `s.t`: the place completes both, so `t` is it only when they are one table.
        const element_view_t* nearest = nullptr;
        for (const auto& element : elements) {
            if (!is_cte(*this, element) && may_answer(element, ref.table) &&
                (nearest == nullptr || (nearest->name->schema.t.empty() && !element.name->schema.t.empty()))) {
                nearest = &element;
            }
        }
        if (nearest != nullptr) {
            logical_plan::qualified_reference_t reference{ref.table, *nearest->name};
            auto& references = resolves->qualified_references;
            if (std::find(references.begin(), references.end(), reference) == references.end()) {
                register_catalog_resolve_table(resource, resolves, reference.element);
                references.push_back(std::move(reference));
            }
            return nearest->source_element;
        }

        for (const auto& element : elements) {
            if (element.exists() && !element.alias->empty() && *element.alias == ref.table.collection.t) {
                return refusal(resource, ref, refusal_reason::alias_is_not_qualifiable, *element.alias);
            }
        }
        for (const auto& element : elements) {
            if (!element.exists() || element.name->collection != ref.table.collection) {
                continue;
            }
            if (!element.alias->empty()) {
                return refusal(resource, ref, refusal_reason::hidden_by_alias, *element.alias);
            }
            return refusal(resource, ref, refusal_reason::qualification_differs, element.name->to_string());
        }
        return refusal(resource, ref, refusal_reason::no_such_name, {});
    }

    core::error_t name_collection_t::refuse_indistinguishable_elements(std::pmr::memory_resource* resource) const {
        const auto elements = elements_of(*this);
        for (auto outer = elements.begin(); outer != elements.end(); ++outer) {
            if (!outer->exists()) {
                continue;
            }
            for (auto inner = std::next(outer); inner != elements.end(); ++inner) {
                if (!inner->exists() || inner->visible_name() != outer->visible_name()) {
                    continue;
                }
                const bool same_qualification = outer->name->connection == inner->name->connection &&
                                                outer->name->database == inner->name->database &&
                                                outer->name->schema == inner->name->schema;
                if (!outer->alias->empty() || !inner->alias->empty() || same_qualification) {
                    return core::error_t{core::error_code_t::duplicate_alias,
                                         std::pmr::string{"table name \"" + outer->visible_name() +
                                                              "\" specified more than once — give one of them an alias",
                                                          resource}};
                }
            }
        }
        return core::error_t::no_error();
    }

    const name_collection_t::using_column_t* name_collection_t::using_column(std::string_view name) const {
        const auto found = std::find_if(using_columns.begin(), using_columns.end(), [name](const auto& column) {
            return column.name == name;
        });
        return found == using_columns.end() ? nullptr : &*found;
    }

    qualified_name_t qualification_of(const ColumnRef* ref) {
        qualified_name_t table;
        const auto& segments = ref->fields->lst;
        if (segments.size() > MAX_COLUMN_REF_SEGMENTS) {
            return table;
        }
        auto it = segments.begin();
        auto take = [&](auto& slot) {
            slot = std::string{strVal(it->data)};
            ++it;
        };
        switch (segments.size()) {
            case 5:
                take(table.connection);
                [[fallthrough]];
            case 4:
                take(table.database);
                [[fallthrough]];
            case 3:
                take(table.schema);
                [[fallthrough]];
            case 2:
                take(table.collection);
                break;
            default:
                break;
        }
        return table;
    }

    core::result_wrapper_t<column_ref_t> columnref_to_field(std::pmr::memory_resource* resource,
                                                            ColumnRef* ref,
                                                            const name_collection_t& names,
                                                            logical_plan::catalog_resolves_t* resolves) {
        const auto& segments = ref->fields->lst;
        if (segments.empty()) {
            return column_ref_t(resource);
        }
        if (segments.size() > MAX_COLUMN_REF_SEGMENTS) {
            return core::error_t{core::error_code_t::sql_parse_error,
                                 std::pmr::string{"improper column reference (too many dotted names)", resource}};
        }

        column_ref_t out(resource);
        out.table = qualification_of(ref);

        std::pmr::vector<std::pmr::string> field_path(resource);
        auto* column = segments.back().data;
        field_path.emplace_back(nodeTag(column) == T_A_Star ? std::pmr::string{"*", resource}
                                                            : pmrStrVal(column, resource));
        out.field = expressions::key_t{std::move(field_path)};

        if (!out.is_qualified()) {
            if (segments.size() == 1) {
                if (const auto* column = names.using_column(out.field.storage().front())) {
                    if (column->join == logical_plan::join_type::full) {
                        return core::error_t{
                            core::error_code_t::unimplemented_yet,
                            std::pmr::string{"column \'" + std::string(out.field.storage().front()) +
                                                 "\' is merged by FULL JOIN ... USING, where its value is COALESCE of "
                                                 "both sides — write that COALESCE explicitly",
                                             resource}};
                    }
                    out.field.set_source_element(column->source_element);
                }
            }
            return out;
        }
        out.field.set_qualifier(out.table.collection.t);
        VALUE_OR_RETURN(auto element, names.resolve(resource, out, resolves));
        out.field.set_source_element(element);
        return out;
    }

    core::result_wrapper_t<column_ref_t> indirection_to_field(std::pmr::memory_resource* resource,
                                                              A_Indirection* indirection,
                                                              const name_collection_t& names,
                                                              logical_plan::catalog_resolves_t* resolves) {
        column_ref_t ref(resource);
        if (nodeTag(indirection->arg) == T_ColumnRef) {
            VALUE_OR_RETURN(ref,
                            columnref_to_field(resource, pg_ptr_cast<ColumnRef>(indirection->arg), names, resolves));
        } else if (nodeTag(indirection->arg) == T_A_Indirection) {
            VALUE_OR_RETURN(
                ref,
                indirection_to_field(resource, pg_ptr_cast<A_Indirection>(indirection->arg), names, resolves));
        } else {
            return core::error_t{core::error_code_t::sql_parse_error,
                                 std::pmr::string{"field selection is supported only on a column reference", resource}};
        }
        for (const auto& step : indirection->indirection->lst) {
            if (nodeTag(step.data) == T_A_Indices) {
                VALUE_OR_RETURN(auto segment, indices_to_str(resource, pg_ptr_cast<A_Indices>(step.data)));
                ref.field.storage().emplace_back(std::move(segment));
            } else if (nodeTag(step.data) == T_A_Star) {
                ref.field.storage().emplace_back(std::pmr::string{"*", resource});
            } else {
                ref.field.storage().emplace_back(pmrStrVal(step.data, resource));
            }
        }
        return ref;
    }

    core::result_wrapper_t<column_ref_t> node_to_field(std::pmr::memory_resource* resource,
                                                       Node* node,
                                                       const name_collection_t& names,
                                                       logical_plan::catalog_resolves_t* resolves) {
        if (nodeTag(node) == T_ColumnRef) {
            return columnref_to_field(resource, pg_ptr_cast<ColumnRef>(node), names, resolves);
        }
        if (nodeTag(node) == T_A_Indirection) {
            return indirection_to_field(resource, pg_ptr_cast<A_Indirection>(node), names, resolves);
        }
        return core::error_t{core::error_code_t::sql_parse_error,
                             std::pmr::string{"expected a column reference", resource}};
    }

    bool is_jsonb_nav_operator(std::string_view op) { return op == "->" || op == "->>" || op == "#>" || op == "#>>"; }

    bool jsonb_nav_returns_scalar(std::string_view op) { return op == "->>" || op == "#>>"; }

    bool jsonb_op_takes_path(std::string_view op) { return op == "#>" || op == "#>>" || op == "#-"; }

    bool is_match_operator(std::string_view op) {
        return op == "~~" || op == "~~*" || op == "!~~" || op == "!~~*" || op == "~" || op == "~*" || op == "!~" ||
               op == "!~*";
    }

    bool is_match_expression(const A_Expr* node, std::string_view op) {
        return is_match_operator(op) && (node->lexpr != nullptr || op != "~");
    }

    operator_function_t operator_function(std::string_view op) {
        if (op == "^") {
            return {"pow", operator_fixity_t::infix};
        }
        if (op == "|/") {
            return {"sqrt", operator_fixity_t::prefix};
        }
        if (op == "||/") {
            return {"cbrt", operator_fixity_t::prefix};
        }
        if (op == "!") {
            return {"factorial", operator_fixity_t::postfix};
        }
        if (op == "!!") {
            return {"factorial", operator_fixity_t::prefix};
        }
        if (op == "@") {
            return {"abs", operator_fixity_t::prefix};
        }
        if (op == "||") {
            return {"textcat", operator_fixity_t::infix};
        }
        return {};
    }

    std::string node_tag_to_string(NodeTag type) {
        switch (type) {
            case T_A_Expr:
                return "T_A_Expr";
            case T_ColumnRef:
                return "T_ColumnRef";
            case T_ParamRef:
                return "T_ParamRef";
            case T_A_Const:
                return "T_A_Const";
            case T_FuncCall:
                return "T_FuncCall";
            case T_A_Star:
                return "T_A_Star";
            case T_A_Indices:
                return "T_A_Indices";
            case T_A_Indirection:
                return "T_A_Indirection";
            case T_A_ArrayExpr:
                return "T_A_ArrayExpr";
            case T_ResTarget:
                return "T_ResTarget";
            case T_TypeCast:
                return "T_TypeCast";
            case T_CollateClause:
                return "T_CollateClause";
            case T_SortBy:
                return "T_SortBy";
            case T_WindowDef:
                return "T_WindowDef";
            case T_RangeSubselect:
                return "T_RangeSubselect";
            case T_RangeFunction:
                return "T_RangeFunction";
            case T_TypeName:
                return "T_TypeName";
            case T_ColumnDef:
                return "T_ColumnDef";
            case T_IndexElem:
                return "T_IndexElem";
            case T_Constraint:
                return "T_Constraint";
            case T_DefElem:
                return "T_DefElem";
            case T_RangeTblEntry:
                return "T_RangeTblEntry";
            case T_RangeTblFunction:
                return "T_RangeTblFunction";
            case T_WithCheckOption:
                return "T_WithCheckOption";
            case T_GroupingClause:
                return "T_GroupingClause";
            case T_GroupingFunc:
                return "T_GroupingFunc";
            case T_SortGroupClause:
                return "T_SortGroupClause";
            case T_WindowClause:
                return "T_WindowClause";
            case T_PrivGrantee:
                return "T_PrivGrantee";
            case T_FuncWithArgs:
                return "T_FuncWithArgs";
            case T_AccessPriv:
                return "T_AccessPriv";
            case T_CreateOpClassItem:
                return "T_CreateOpClassItem";
            case T_TableLikeClause:
                return "T_TableLikeClause";
            case T_FunctionParameter:
                return "T_FunctionParameter";
            case T_LockingClause:
                return "T_LockingClause";
            case T_RowMarkClause:
                return "T_RowMarkClause";
            case T_XmlSerialize:
                return "T_XmlSerialize";
            case T_WithClause:
                return "T_WithClause";
            case T_InferClause:
                return "T_InferClause";
            case T_OnConflictClause:
                return "T_OnConflictClause";
            case T_CommonTableExpr:
                return "T_CommonTableExpr";
            case T_ColumnReferenceStorageDirective:
                return "T_ColumnReferenceStorageDirective";
            case T_SubLink:
                return "T_SubLink";
            default:
                return "NodeTag(" + std::to_string(static_cast<int>(type)) + ")";
        }
    }

    std::string expr_kind_to_string(A_Expr_Kind type) {
        switch (type) {
            case AEXPR_OP:
                return "AEXPR_OP";
            case AEXPR_AND:
                return "AEXPR_AND";
            case AEXPR_OR:
                return "AEXPR_OR";
            case AEXPR_NOT:
                return "AEXPR_NOT";
            case AEXPR_OP_ANY:
                return "AEXPR_OP_ANY";
            case AEXPR_OP_ALL:
                return "AEXPR_OP_ALL";
            case AEXPR_DISTINCT:
                return "AEXPR_DISTINCT";
            case AEXPR_NULLIF:
                return "AEXPR_NULLIF";
            case AEXPR_OF:
                return "AEXPR_OF";
            case AEXPR_IN:
                return "AEXPR_IN";
            default:
                return "unknown";
        }
    }

    core::error_t refuse_dropped_call_decorations(std::pmr::memory_resource* resource, const FuncCall& call) {
        if (call.over) {
            std::string name = "?";
            if (call.funcname && !call.funcname->lst.empty() && nodeTag(call.funcname->lst.back().data) == T_String) {
                name = strVal(call.funcname->lst.back().data);
            }
            return core::error_t(core::error_code_t::unimplemented_yet,
                                 std::pmr::string{"window function OVER is not supported yet: " + name +
                                                      "(...) would have been computed as a plain aggregate",
                                                  resource});
        }
        if (call.func_variadic) {
            return core::error_t(
                core::error_code_t::unimplemented_yet,
                std::pmr::string{"VARIADIC is not supported yet: the argument would have been passed unexpanded",
                                 resource});
        }
        if (call.agg_within_group) {
            return core::error_t(
                core::error_code_t::unimplemented_yet,
                std::pmr::string{"WITHIN GROUP is not supported yet: the ordering would have been dropped", resource});
        }
        return core::error_t::no_error();
    }

    core::result_wrapper_t<types::complex_logical_type> get_type(std::pmr::memory_resource* resource, TypeName* type) {
        types::complex_logical_type column;
        if (!type || !type->names || list_length(type->names) == 0) {
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{"cannot determine a type: the TypeName is absent", resource});
        }
        // [database.][schema.]name, as a relation name; a type of pg_catalog is a built-in.
        const auto parts = static_cast<int>(list_length(type->names));
        const char* linint_name = strVal(linitial(type->names));
        if (parts > 3) {
            std::string written;
            for (const auto& part : type->names->lst) {
                if (!written.empty()) {
                    written += '.';
                }
                written += strVal(part.data);
            }
            return core::error_t(
                core::error_code_t::sql_parse_error,
                std::pmr::string{"improper qualified name (too many dotted names): " + written, resource});
        }
        const char* schema_name = parts >= 2 ? strVal(list_nth(type->names, parts - 2)) : "";
        const bool builtin_schema = parts >= 2 && std::strcmp(schema_name, "pg_catalog") == 0;
        if (parts >= 2 && !builtin_schema) {
            // A user type written as [database.]schema.name: resolved as a relation name is.
            column = types::complex_logical_type{
                types::logical_type::UNKNOWN,
                std::make_unique<types::unknown_logical_type_extension>(strVal(list_nth(type->names, parts - 1)),
                                                                        parts == 3 ? linint_name : "",
                                                                        schema_name)};
        } else if (parts >= 2) {
            const char* builtin_name = strVal(list_nth(type->names, parts - 1));
            auto col = get_logical_type(builtin_name);
            // pg_catalog.int8: a built-in by its catalog name.
            if (col == types::logical_type::UNKNOWN) {
                col = catalog::pg_name_to_logical_type(builtin_name);
            }
            if (col == types::logical_type::UNKNOWN) {
                return core::error_t(core::error_code_t::sql_parse_error,
                                     std::pmr::string{"type '", resource} + builtin_name + "' is not supported");
            } else if (col == types::logical_type::TEXT && list_length(type->typmods) > 0) {
                return core::error_t(core::error_code_t::sql_parse_error,
                                     std::pmr::string{"string length modifier is not supported", resource});
            } else if (col != types::logical_type::DECIMAL) {
                column = col;
            } else {
                if (list_length(type->typmods) != 2) {
                    return core::error_t(
                        core::error_code_t::sql_parse_error,
                        std::pmr::string{"Incorrect modifiers for DECIMAL, width and scale required", resource});
                } else if (nodeTag(linitial(type->typmods)) != T_A_Const ||
                           nodeTag(lsecond(type->typmods)) != T_A_Const) {
                    return core::error_t(
                        core::error_code_t::sql_parse_error,
                        std::pmr::string{"Incorrect width or scale for DECIMAL, must be integer", resource});
                }

                auto width = pg_ptr_cast<A_Const>(linitial(type->typmods));
                auto scale = pg_ptr_cast<A_Const>(lsecond(type->typmods));

                if (width->val.type != scale->val.type || width->val.type != T_Integer) {
                    return core::error_t(
                        core::error_code_t::sql_parse_error,
                        std::pmr::string{"Incorrect width or scale for DECIMAL, must be integer", resource});
                }
                // Range-check before narrowing: a bare static_cast<uint8_t> wraps NUMERIC(256,0) into a
                // DECIMAL(0,0) the codec writes but can't read back.
                const auto raw_width = intVal(&width->val);
                const auto raw_scale = intVal(&scale->val);
                if (raw_width < 0 || raw_scale < 0 || raw_width > types::DECIMAL_MAX_WIDTH ||
                    raw_scale > types::DECIMAL_MAX_WIDTH) {
                    return core::error_t(
                        core::error_code_t::invalid_parameter,
                        std::pmr::string{"DECIMAL width must be between 1 and " +
                                             std::to_string(static_cast<unsigned>(types::DECIMAL_MAX_WIDTH)) +
                                             " and scale must not exceed width",
                                         resource});
                }
                VALUE_OR_RETURN(column,
                                types::complex_logical_type::create_decimal(resource,
                                                                            static_cast<uint8_t>(raw_width),
                                                                            static_cast<uint8_t>(raw_scale)));
            }
        } else {
            // A bare name looks in pg_catalog first, as PostgreSQL's search_path does: a built-in is known here, at
            // any depth (an array's element too), and only another name waits for the catalog.
            types::logical_type t = get_logical_type(linint_name);
            if (t == types::logical_type::UNKNOWN) {
                t = catalog::pg_name_to_logical_type(linint_name);
            }
            if (t == types::logical_type::UNKNOWN) {
                column = types::complex_logical_type::create_unknown(linint_name);
            } else {
                column = t;
            }
        }

        // One level per bound, the last one innermost: int4[3][4] is three arrays of four.
        const auto bounds = static_cast<int>(list_length(type->arrayBounds));
        for (int bound = bounds - 1; bound >= 0; --bound) {
            auto size = pg_ptr_assert_cast<Value>(list_nth(type->arrayBounds, bound), T_Integer);
            if (intVal(size) < 0) {
                column = types::complex_logical_type::create_list(column);
            } else {
                column = types::complex_logical_type::create_array(column, static_cast<size_t>(intVal(size)));
            }
        }

        return column;
    }

    core::result_wrapper_t<std::pmr::vector<types::complex_logical_type>> get_types(std::pmr::memory_resource* resource,
                                                                                    PGList& list) {
        std::pmr::vector<types::complex_logical_type> types(resource);
        types.reserve(list.lst.size());
        for (auto data : list.lst) {
            if (nodeTag(data.data) != T_ColumnDef) {
                continue;
            }
            auto coldef = pg_ptr_cast<ColumnDef>(data.data);
            if (auto type_res = get_type(resource, coldef->typeName); type_res.has_error()) {
                return type_res.convert_error<std::pmr::vector<types::complex_logical_type>>();
            } else {
                type_res.value().set_alias(coldef->colname);
                types.emplace_back(std::move(type_res.value()));
            }
        }
        return types;
    }

    namespace {
        // Refuses at `limit` instead of wrapping past it — the wrap is the defect this file exists to remove.
        integer_text_t accumulate_decimal(std::string_view digits, types::uint128_t limit, types::uint128_t& out) {
            if (digits.empty()) {
                return integer_text_t::not_an_integer;
            }
            const types::uint128_t limit_div10 = limit / 10;
            const types::uint128_t limit_mod10 = limit % 10;
            types::uint128_t acc{0};
            for (const char c : digits) {
                if (c < '0' || c > '9') {
                    return integer_text_t::not_an_integer;
                }
                const types::uint128_t digit{static_cast<uint64_t>(c - '0')};
                if (acc > limit_div10 || (acc == limit_div10 && digit > limit_mod10)) {
                    return integer_text_t::out_of_range;
                }
                acc = acc * 10 + digit;
            }
            out = acc;
            return integer_text_t::exact;
        }
    } // namespace

    integer_text_t parse_exact_integer(std::string_view text, types::int128_t& out) {
        bool negative = false;
        if (!text.empty() && (text[0] == '+' || text[0] == '-')) {
            negative = (text[0] == '-');
            text.remove_prefix(1);
        }
        const types::uint128_t limit =
            negative ? (types::uint128_t{1} << 127) : ((types::uint128_t{1} << 127) - types::uint128_t{1});
        types::uint128_t acc{0};
        if (const auto read = accumulate_decimal(text, limit, acc); read != integer_text_t::exact) {
            return read;
        }
        out = static_cast<types::int128_t>(negative ? (~acc + types::uint128_t{1}) : acc);
        return integer_text_t::exact;
    }

    integer_text_t parse_exact_unsigned_integer(std::string_view text, types::uint128_t& out) {
        if (!text.empty() && text[0] == '+') {
            text.remove_prefix(1);
        }
        if (!text.empty() && text[0] == '-') {
            return integer_text_t::out_of_range;
        }
        return accumulate_decimal(text, ~types::uint128_t{0}, out);
    }

    core::result_wrapper_t<types::int128_t>
    parse_exact_decimal(std::pmr::memory_resource* resource, std::string_view text, uint8_t width, uint8_t scale) {
        auto malformed = [&]() {
            std::pmr::string msg{"not a decimal number: ", resource};
            msg.append(text.data(), text.size());
            return core::error_t(core::error_code_t::sql_parse_error, std::move(msg));
        };
        auto overflow = [&]() {
            std::pmr::string msg{"numeric field overflow: ", resource};
            msg.append(text.data(), text.size());
            msg += " does not fit NUMERIC(";
            msg += std::to_string(static_cast<unsigned>(width));
            msg += ", ";
            msg += std::to_string(static_cast<unsigned>(scale));
            msg += ")";
            return core::error_t(core::error_code_t::numeric_value_out_of_range, std::move(msg));
        };
        // PostgreSQL trims whitespace and reads an exponent; a stray character is a refusal, never a partial read.
        size_t begin = 0;
        size_t end = text.size();
        while (begin < end && std::isspace(static_cast<unsigned char>(text[begin]))) {
            ++begin;
        }
        while (end > begin && std::isspace(static_cast<unsigned char>(text[end - 1]))) {
            --end;
        }
        if (begin == end) {
            return malformed();
        }
        bool negative = false;
        if (text[begin] == '+' || text[begin] == '-') {
            negative = (text[begin] == '-');
            ++begin;
        }
        std::string_view digits = text.substr(begin, end - begin);
        int64_t exponent = 0;
        if (const size_t marker = digits.find_first_of("eE"); marker != std::string_view::npos) {
            std::string_view exp_text = digits.substr(marker + 1);
            digits = digits.substr(0, marker);
            bool exp_negative = false;
            if (!exp_text.empty() && (exp_text[0] == '+' || exp_text[0] == '-')) {
                exp_negative = (exp_text[0] == '-');
                exp_text.remove_prefix(1);
            }
            if (exp_text.empty() || exp_text.find_first_not_of("0123456789") != std::string_view::npos) {
                return malformed();
            }
            constexpr int64_t exponent_saturate = int64_t{1} << 30;
            int64_t magnitude = 0;
            for (char c : exp_text) {
                magnitude = magnitude * 10 + (c - '0');
                if (magnitude >= exponent_saturate) {
                    magnitude = exponent_saturate;
                    break;
                }
            }
            exponent = exp_negative ? -magnitude : magnitude;
        }
        const size_t dot = digits.find('.');
        std::string_view int_part = (dot == std::string_view::npos) ? digits : digits.substr(0, dot);
        std::string_view frac_part = (dot == std::string_view::npos) ? std::string_view{} : digits.substr(dot + 1);
        if (int_part.empty() && frac_part.empty()) {
            return malformed();
        }
        auto all_digits = [](std::string_view s) {
            return s.find_first_not_of("0123456789") == std::string_view::npos;
        };
        if (!all_digits(int_part) || !all_digits(frac_part)) {
            return malformed();
        }
        // `shifted` must outlive int_part/frac_part below — they become views borrowing from it.
        std::pmr::string shifted{resource};
        if (exponent != 0) {
            const int64_t int_len = static_cast<int64_t>(int_part.size());
            const int64_t frac_len = static_cast<int64_t>(frac_part.size());
            const int64_t lo = -(static_cast<int64_t>(scale) + 1 + int_len);
            const int64_t hi = static_cast<int64_t>(types::DECIMAL_MAX_WIDTH) + 1 + frac_len;
            if (exponent < lo) {
                exponent = lo;
            } else if (exponent > hi) {
                exponent = hi;
            }
            shifted.append(int_part.data(), int_part.size());
            shifted.append(frac_part.data(), frac_part.size());
            const int64_t point = int_len + exponent;
            if (point <= 0) {
                shifted.insert(size_t{0}, static_cast<size_t>(-point), '0');
                int_part = std::string_view{};
                frac_part = std::string_view{shifted};
            } else if (static_cast<size_t>(point) >= shifted.size()) {
                shifted.append(static_cast<size_t>(point) - shifted.size(), '0');
                int_part = std::string_view{shifted};
                frac_part = std::string_view{};
            } else {
                int_part = std::string_view{shifted}.substr(0, static_cast<size_t>(point));
                frac_part = std::string_view{shifted}.substr(static_cast<size_t>(point));
            }
        }
        types::uint128_t ceiling{1};
        for (int i = 0; i < types::DECIMAL_MAX_WIDTH; ++i) {
            ceiling *= 10;
        }
        types::uint128_t acc{0};
        auto push_digit = [&](char c) -> bool {
            const types::uint128_t digit{static_cast<uint64_t>(c - '0')};
            if (acc > (ceiling - digit) / 10) {
                return false;
            }
            acc = acc * 10 + digit;
            return true;
        };
        for (char c : int_part) {
            if (!push_digit(c)) {
                return overflow();
            }
        }
        // Half away from zero (PostgreSQL's rule); rounding may carry, so width is checked after.
        for (size_t i = 0; i < scale; ++i) {
            const char c = i < frac_part.size() ? frac_part[i] : '0';
            if (!push_digit(c)) {
                return overflow();
            }
        }
        if (frac_part.size() > scale && frac_part[scale] >= '5') {
            acc += 1;
        }
        types::uint128_t limit{1};
        for (uint8_t i = 0; i < width; ++i) {
            limit *= 10;
        }
        if (acc >= limit) {
            return overflow();
        }
        return static_cast<types::int128_t>(negative ? (~acc + types::uint128_t{1}) : acc);
    }

    core::result_wrapper_t<numeric_literal_t> parse_numeric_literal(std::pmr::memory_resource* resource, Value* value) {
        numeric_literal_t literal;
        if (nodeTag(value) == T_Integer) {
            literal.type = types::logical_type::BIGINT;
            literal.as_int64 = static_cast<int64_t>(intVal(value));
            return literal;
        }
        if (nodeTag(value) != T_Float) {
            return core::error_t(
                core::error_code_t::sql_parse_error,
                std::pmr::string{"not a numeric literal: " + node_tag_to_string(nodeTag(value)), resource});
        }
        const char* text = strVal(value);
        types::int128_t exact{0};
        switch (parse_exact_integer(text, exact)) {
            case integer_text_t::exact:
                if (exact >= types::int128_t{std::numeric_limits<int64_t>::min()} &&
                    exact <= types::int128_t{std::numeric_limits<int64_t>::max()}) {
                    literal.type = types::logical_type::BIGINT;
                    literal.as_int64 = static_cast<int64_t>(exact);
                    return literal;
                }
                literal.type = types::logical_type::HUGEINT;
                literal.as_int128 = exact;
                return literal;
            case integer_text_t::out_of_range: {
                types::uint128_t unsigned_exact{0};
                if (parse_exact_unsigned_integer(text, unsigned_exact) == integer_text_t::exact) {
                    literal.type = types::logical_type::UHUGEINT;
                    literal.as_uint128 = unsigned_exact;
                    return literal;
                }
                // PostgreSQL would widen to arbitrary-precision numeric; refuse instead of rounding to double.
                return core::error_t(core::error_code_t::sql_parse_error,
                                     std::pmr::string{"integer literal out of range: " + std::string(text), resource});
            }
            case integer_text_t::not_an_integer:
                break;
        }
        // Plain fractional literals parse as exact DECIMAL(width, scale); exponent notation stays DOUBLE.
        if (std::memchr(text, 'e', std::strlen(text)) == nullptr &&
            std::memchr(text, 'E', std::strlen(text)) == nullptr) {
            uint32_t digit_count = 0;
            uint32_t scale = 0;
            bool after_point = false;
            bool any = false;
            const bool negative = text[0] == '-';
            types::int128_t scaled{0};
            for (const char* p = text; *p != '\0'; ++p) {
                if (p == text && (*p == '-' || *p == '+')) {
                    continue;
                }
                if (*p == '.') {
                    if (after_point) {
                        break;
                    }
                    after_point = true;
                    continue;
                }
                if (*p < '0' || *p > '9') {
                    any = false;
                    break;
                }
                any = true;
                ++digit_count;
                if (after_point) {
                    ++scale;
                }
                if (digit_count <= types::DECIMAL_MAX_WIDTH) {
                    scaled = scaled * 10 + (*p - '0');
                }
            }
            if (any) {
                if (digit_count > types::DECIMAL_MAX_WIDTH) {
                    return core::error_t(core::error_code_t::numeric_value_out_of_range,
                                         std::pmr::string{"decimal literal out of range: " + std::string(text) +
                                                              " needs " + std::to_string(digit_count) + " digits",
                                                          resource});
                }
                literal.type = types::logical_type::DECIMAL;
                literal.as_int128 = negative ? -scaled : scaled;
                literal.decimal_width = static_cast<uint8_t>(digit_count);
                literal.decimal_scale = static_cast<uint8_t>(scale);
                return literal;
            }
        }
        // atof answers ±inf without reporting failure; string_to_double reports failure instead.
        double parsed = 0.0;
        const std::string_view digits{text};
        if (!string_to_double(text, digits.size(), parsed)) {
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{"not a numeric literal: " + std::string(text), resource});
        }
        if (!std::isfinite(parsed)) {
            return core::error_t(
                core::error_code_t::sql_parse_error,
                std::pmr::string{"numeric literal out of range: " + std::string(text) + " does not fit a double",
                                 resource});
        }
        literal.type = types::logical_type::DOUBLE;
        literal.as_double = parsed;
        return literal;
    }

    core::result_wrapper_t<vector::vector_t> numeric_literal_value(std::pmr::memory_resource* resource, Value* value) {
        VALUE_OR_RETURN(auto literal, parse_numeric_literal(resource, value));
        switch (literal.type) {
            case types::logical_type::BIGINT:
                return vector::make_scalar(resource, literal.as_int64);
            case types::logical_type::HUGEINT:
                return vector::make_scalar(resource, literal.as_int128);
            case types::logical_type::UHUGEINT:
                return vector::make_scalar(resource, literal.as_uint128);
            case types::logical_type::DOUBLE:
                return vector::make_scalar(resource, literal.as_double);
            case types::logical_type::DECIMAL:
                return vector::make_decimal(resource, literal.as_int128, literal.decimal_width, literal.decimal_scale);
            default:
                assert(false);
                return vector::make_scalar(resource, literal.as_double);
        }
    }

    std::string_view fractional_literal_text(Node* node) {
        if (!node || nodeTag(node) != T_A_Const) {
            return {};
        }
        Value* value = &pg_ptr_cast<A_Const>(node)->val;
        if (nodeTag(value) != T_Float) {
            return {};
        }
        std::string_view text{strVal(value)};
        types::int128_t ignored{0};
        if (parse_exact_integer(text, ignored) != integer_text_t::not_an_integer) {
            return {};
        }
        return text;
    }

    namespace {
        std::string cast_target_name(types::logical_type t) {
            using LT = types::logical_type;
            switch (t) {
                case LT::TINYINT:
                    return "TINYINT";
                case LT::SMALLINT:
                    return "SMALLINT";
                case LT::INTEGER:
                    return "INTEGER";
                case LT::BIGINT:
                    return "BIGINT";
                case LT::HUGEINT:
                    return "HUGEINT";
                case LT::UTINYINT:
                    return "UTINYINT";
                case LT::USMALLINT:
                    return "USMALLINT";
                case LT::UINTEGER:
                    return "UINTEGER";
                case LT::UBIGINT:
                    return "UBIGINT";
                case LT::UHUGEINT:
                    return "UHUGEINT";
                case LT::OID:
                    return "OID";
                case LT::REGCLASS:
                    return "REGCLASS";
                case LT::REGTYPE:
                    return "REGTYPE";
                case LT::REGNAMESPACE:
                    return "REGNAMESPACE";
                case LT::REGROLE:
                    return "REGROLE";
                case LT::REGPROC:
                    return "REGPROC";
                case LT::REGPROCEDURE:
                    return "REGPROCEDURE";
                case LT::FLOAT:
                    return "REAL";
                case LT::DOUBLE:
                    return "DOUBLE PRECISION";
                case LT::DECIMAL:
                    return "NUMERIC";
                case LT::BOOLEAN:
                    return "BOOLEAN";
                case LT::UUID:
                    return "UUID";
                case LT::BLOB:
                    return "BLOB";
                case LT::BIT:
                    return "BIT";
                case LT::POINTER:
                    return "POINTER";
                case LT::DATE:
                    return "DATE";
                case LT::TIME:
                    return "TIME";
                case LT::TIME_TZ:
                    return "TIMETZ";
                case LT::TIMESTAMP:
                    return "TIMESTAMP";
                case LT::TIMESTAMP_TZ:
                    return "TIMESTAMPTZ";
                case LT::INTERVAL:
                    return "INTERVAL";
                case LT::TEXT:
                    return "TEXT";
                default:
                    return "type#" + std::to_string(static_cast<int>(t));
            }
        }

        core::error_t
        invalid_cast_input(std::pmr::memory_resource* resource, types::logical_type target, const std::string& text) {
            return core::error_t(
                core::error_code_t::sql_parse_error,
                std::pmr::string{"invalid input for a cast to " + cast_target_name(target) + ": " + text, resource});
        }

        core::error_t
        cast_out_of_range(std::pmr::memory_resource* resource, types::logical_type target, const std::string& text) {
            return core::error_t(
                core::error_code_t::sql_parse_error,
                std::pmr::string{"value out of range for a cast to " + cast_target_name(target) + ": " + text,
                                 resource});
        }

        bool integer_target_bounds(types::logical_type t, types::int128_t& lo, types::int128_t& hi) {
            using LT = types::logical_type;
            switch (t) {
                case LT::TINYINT:
                    lo = std::numeric_limits<int8_t>::min();
                    hi = std::numeric_limits<int8_t>::max();
                    return true;
                case LT::SMALLINT:
                    lo = std::numeric_limits<int16_t>::min();
                    hi = std::numeric_limits<int16_t>::max();
                    return true;
                case LT::INTEGER:
                    lo = std::numeric_limits<int32_t>::min();
                    hi = std::numeric_limits<int32_t>::max();
                    return true;
                case LT::BIGINT:
                    lo = std::numeric_limits<int64_t>::min();
                    hi = std::numeric_limits<int64_t>::max();
                    return true;
                case LT::HUGEINT: {
                    const types::uint128_t max_u = (types::uint128_t{1} << 127) - types::uint128_t{1};
                    hi = static_cast<types::int128_t>(max_u);
                    lo = static_cast<types::int128_t>(~max_u);
                    return true;
                }
                case LT::UTINYINT:
                    lo = 0;
                    hi = static_cast<uint32_t>(std::numeric_limits<uint8_t>::max());
                    return true;
                case LT::USMALLINT:
                    lo = 0;
                    hi = static_cast<uint32_t>(std::numeric_limits<uint16_t>::max());
                    return true;
                case LT::UINTEGER:
                    lo = 0;
                    hi = std::numeric_limits<uint32_t>::max();
                    return true;
                case LT::UBIGINT:
                    lo = 0;
                    hi = static_cast<types::int128_t>(std::numeric_limits<uint64_t>::max());
                    return true;
                default:
                    return false;
            }
        }

        vector::vector_t
        make_integer_value(std::pmr::memory_resource* resource, types::logical_type t, types::int128_t v) {
            using LT = types::logical_type;
            switch (t) {
                case LT::TINYINT:
                    return vector::make_scalar(resource, static_cast<int8_t>(v));
                case LT::SMALLINT:
                    return vector::make_scalar(resource, static_cast<int16_t>(v));
                case LT::INTEGER:
                    return vector::make_scalar(resource, static_cast<int32_t>(v));
                case LT::BIGINT:
                    return vector::make_scalar(resource, static_cast<int64_t>(v));
                case LT::UTINYINT:
                    return vector::make_scalar(resource, static_cast<uint8_t>(v));
                case LT::USMALLINT:
                    return vector::make_scalar(resource, static_cast<uint16_t>(v));
                case LT::UINTEGER:
                    return vector::make_scalar(resource, static_cast<uint32_t>(v));
                case LT::UBIGINT:
                    return vector::make_scalar(resource, static_cast<uint64_t>(v));
                case LT::HUGEINT:
                default:
                    return vector::make_scalar(resource, v);
            }
        }

        std::string numeric_literal_text(Value* value) {
            if (nodeTag(value) == T_Integer) {
                return std::to_string(intVal(value));
            }
            return std::string{strVal(value)};
        }

        // `is_string_literal` distinguishes '1.5'::int (PostgreSQL refuses) from 1.5::int (rounds).
        core::result_wrapper_t<vector::vector_t> cast_literal_text(std::pmr::memory_resource* resource,
                                                                   const types::complex_logical_type& target,
                                                                   const std::string& text,
                                                                   bool is_string_literal) {
            using LT = types::logical_type;
            const LT t = target.type();
            types::int128_t lo{0};
            types::int128_t hi{0};
            if (integer_target_bounds(t, lo, hi)) {
                types::int128_t exact{0};
                switch (parse_exact_integer(text, exact)) {
                    case integer_text_t::exact:
                        break;
                    case integer_text_t::out_of_range:
                        return cast_out_of_range(resource, t, text);
                    case integer_text_t::not_an_integer: {
                        if (is_string_literal) {
                            return invalid_cast_input(resource, t, "'" + text + "'");
                        }
                        auto rounded = parse_exact_decimal(resource, text, types::DECIMAL_MAX_WIDTH, 0);
                        if (rounded.has_error()) {
                            return invalid_cast_input(resource, t, text);
                        }
                        exact = rounded.value();
                        break;
                    }
                }
                if (exact < lo || exact > hi) {
                    return cast_out_of_range(resource, t, text);
                }
                return make_integer_value(resource, t, exact);
            }
            switch (t) {
                case LT::UHUGEINT: {
                    types::int128_t exact{0};
                    switch (parse_exact_integer(text, exact)) {
                        case integer_text_t::exact:
                            break;
                        case integer_text_t::out_of_range: {
                            types::uint128_t upper_half{0};
                            if (parse_exact_unsigned_integer(text, upper_half) != integer_text_t::exact) {
                                return cast_out_of_range(resource, t, text);
                            }
                            return vector::make_scalar(resource, upper_half);
                        }
                        case integer_text_t::not_an_integer: {
                            if (is_string_literal) {
                                return invalid_cast_input(resource, t, "'" + text + "'");
                            }
                            auto rounded = parse_exact_decimal(resource, text, types::DECIMAL_MAX_WIDTH, 0);
                            if (rounded.has_error()) {
                                return invalid_cast_input(resource, t, text);
                            }
                            exact = rounded.value();
                            break;
                        }
                    }
                    if (exact < types::int128_t{0}) {
                        return cast_out_of_range(resource, t, text);
                    }
                    return vector::make_scalar(resource, static_cast<types::uint128_t>(exact));
                }
                case LT::DOUBLE:
                case LT::FLOAT: {
                    double parsed = 0.0;
                    if (!string_to_double(text.c_str(), text.size(), parsed)) {
                        return invalid_cast_input(resource, t, is_string_literal ? "'" + text + "'" : text);
                    }
                    if (t == LT::DOUBLE) {
                        return vector::make_scalar(resource, parsed);
                    }
                    return vector::make_scalar(resource, static_cast<float>(parsed));
                }
                case LT::DECIMAL: {
                    const auto* ext = static_cast<const types::decimal_logical_type_extension*>(target.extension());
                    VALUE_OR_RETURN(auto scaled, parse_exact_decimal(resource, text, ext->width(), ext->scale()));
                    return vector::make_decimal(resource, target, scaled);
                }
                case LT::BOOLEAN: {
                    if (is_string_literal) {
                        // PostgreSQL's boolean literal words; 't' is what the grammar emits for TRUE.
                        std::string lowered(text);
                        std::transform(lowered.begin(), lowered.end(), lowered.begin(), [](unsigned char c) {
                            return static_cast<char>(std::tolower(c));
                        });
                        if (lowered == "t" || lowered == "true" || lowered == "y" || lowered == "yes" ||
                            lowered == "on" || lowered == "1") {
                            return vector::make_scalar(resource, true);
                        }
                        if (lowered == "f" || lowered == "false" || lowered == "n" || lowered == "no" ||
                            lowered == "off" || lowered == "0") {
                            return vector::make_scalar(resource, false);
                        }
                        return invalid_cast_input(resource, t, "'" + text + "'");
                    }
                    // PostgreSQL's int -> bool rule; a fractional literal has no boolean cast at all.
                    types::int128_t exact{0};
                    switch (parse_exact_integer(text, exact)) {
                        case integer_text_t::exact:
                            return vector::make_scalar(resource, exact != types::int128_t{0});
                        case integer_text_t::out_of_range:
                            return vector::make_scalar(resource, true);
                        case integer_text_t::not_an_integer:
                            return invalid_cast_input(resource, t, text);
                    }
                    return invalid_cast_input(resource, t, text);
                }
                case LT::TEXT:
                    return vector::make_scalar(resource, std::string_view{text});
                default:
                    return core::error_t(
                        core::error_code_t::unimplemented_yet,
                        std::pmr::string{"a literal cast to " + cast_target_name(t) + " is not supported yet",
                                         resource});
            }
        }
    } // namespace

    namespace {
        // A target the literal stays unconverted for, the cast over it doing the work: a type the catalog resolves
        // later, oid and uuid, whose casts (PostgreSQL's oidin range included) are the registry's, and a reg* type,
        // whose input reads the catalog.
        bool leaves_literal_to_cast(const types::complex_logical_type& target_type) noexcept {
            return target_type.type() == types::logical_type::UNKNOWN ||
                   target_type.type() == types::logical_type::OID || target_type.type() == types::logical_type::UUID ||
                   types::is_reg_type(target_type.type());
        }

        using core::date::interval_out_of_range;

        // |value| > bound without llabs (which is UB on INT64_MIN).
        bool exceeds(int64_t value, int64_t bound) { return value > bound || value < -bound; }

        // Truncate fields finer than the leading mask unit (PostgreSQL semantics).
        core::result_wrapper_t<core::date::interval_t> interval_truncate_to_mask(std::pmr::memory_resource* resource,
                                                                                 std::string_view str,
                                                                                 const core::date::interval_t& v,
                                                                                 int32_t mask) {
            using core::date::days;
            using core::date::interval_t;
            using core::date::microseconds;
            using core::date::months;
            switch (mask) {
                case INTERVAL_MASK(YEAR):
                    return interval_t{microseconds{0}, days{0}, months{(v.month / 12) * 12}};
                case INTERVAL_MASK(MONTH):
                    return interval_t{microseconds{0}, days{0}, v.month};
                case INTERVAL_MASK(DAY):
                    return interval_t{microseconds{0}, v.day, months{0}};
                default: {
                    const auto unit = mask == INTERVAL_MASK(HOUR)     ? 3600ll * 1'000'000
                                      : mask == INTERVAL_MASK(MINUTE) ? 60ll * 1'000'000
                                                                      : 1ll;
                    // Accumulate in 128-bit to avoid int64 overflow when converting int32 days to microseconds.
                    const auto total =
                        (absl::int128{v.time.count()} + absl::int128{v.day.count()} * 86'400'000'000) / unit * unit;
                    if (total > std::numeric_limits<int64_t>::max() || total < std::numeric_limits<int64_t>::min()) {
                        return interval_out_of_range(resource, str);
                    }
                    return interval_t{microseconds{static_cast<int64_t>(total)}, days{0}, months{0}};
                }
            }
        }

        // The unit a mask of one field names, as parse_interval spells it.
        std::string_view mask_unit(int32_t mask) {
            switch (mask) {
                case INTERVAL_MASK(YEAR):
                    return "year";
                case INTERVAL_MASK(MONTH):
                    return "month";
                case INTERVAL_MASK(DAY):
                    return "day";
                case INTERVAL_MASK(HOUR):
                    return "hour";
                case INTERVAL_MASK(MINUTE):
                    return "minute";
                default:
                    return "second";
            }
        }

        // Standard SQL `INTERVAL '<str>' unit`: bare signed number, or full interval truncated to mask.
        core::result_wrapper_t<core::date::interval_t>
        parse_masked_interval(std::pmr::memory_resource* resource, std::string_view str, int32_t mask) {
            std::string_view digits = str;
            bool bare_candidate = true;
            if (!digits.empty() && digits.front() == '+') {
                digits.remove_prefix(1);
                bare_candidate = digits.empty() || digits.front() != '-';
            }
            int64_t value = 0;
            const auto [ptr, ec] = std::from_chars(digits.data(), digits.data() + digits.size(), value);
            const bool whole = bare_candidate && ptr == digits.data() + digits.size();
            if (whole && ec == std::errc::result_out_of_range) {
                return interval_out_of_range(resource, str);
            }
            if (!whole || ec != std::errc{}) {
                std::pmr::string text{str, resource};
                if (str.find('.') != std::string_view::npos &&
                    str.find_first_not_of("+-.0123456789") == std::string_view::npos) {
                    text += mask_unit(mask);
                }
                VALUE_OR_RETURN(auto parsed, core::date::parse_interval(resource, text));
                return interval_truncate_to_mask(resource, str, parsed, mask);
            }
            using core::date::days;
            using core::date::interval_t;
            using core::date::microseconds;
            using core::date::months;
            if (mask == INTERVAL_MASK(YEAR)) {
                if (exceeds(value, std::numeric_limits<int32_t>::max() / 12)) {
                    return interval_out_of_range(resource, str);
                }
                return interval_t{microseconds{0}, days{0}, months{static_cast<int32_t>(value * 12)}};
            }
            if (mask == INTERVAL_MASK(MONTH) || mask == INTERVAL_MASK(DAY)) {
                if (exceeds(value, std::numeric_limits<int32_t>::max())) {
                    return interval_out_of_range(resource, str);
                }
                return mask == INTERVAL_MASK(MONTH)
                           ? interval_t{microseconds{0}, days{0}, months{static_cast<int32_t>(value)}}
                           : interval_t{microseconds{0}, days{static_cast<int32_t>(value)}, months{0}};
            }
            const int64_t unit_us = mask == INTERVAL_MASK(HOUR)     ? 3600ll * 1'000'000
                                    : mask == INTERVAL_MASK(MINUTE) ? 60ll * 1'000'000
                                                                    : 1ll * 1'000'000;
            if (exceeds(value, std::numeric_limits<std::int64_t>::max() / unit_us)) {
                return interval_out_of_range(resource, str);
            }
            return interval_t{microseconds{value * unit_us}, days{0}, months{0}};
        }

        core::result_wrapper_t<vector::vector_t>
        cast_string_literal(std::pmr::memory_resource* resource,
                            const types::complex_logical_type& target_type,
                            std::string_view str,
                            std::optional<int32_t> interval_mask = std::nullopt) {
            if (types::is_duration(target_type.type())) {
                switch (target_type.type()) {
                    case types::logical_type::DATE:
                        if (auto parsed = core::date::parse_date(str)) {
                            return vector::make_scalar(resource,
                                                       types::complex_logical_type{types::logical_type::DATE},
                                                       *parsed);
                        }
                        return core::error_t(core::error_code_t::sql_parse_error,
                                             std::pmr::string{"invalid DATE literal: " + std::string(str), resource});
                    case types::logical_type::TIME:
                        if (auto parsed = core::date::parse_time(str)) {
                            return vector::make_scalar(resource,
                                                       types::complex_logical_type{types::logical_type::TIME},
                                                       *parsed);
                        }
                        return core::error_t(core::error_code_t::sql_parse_error,
                                             std::pmr::string{"invalid TIME literal: " + std::string(str), resource});
                    // Text that names its offset reads the same in every zone; text that names none reads in the
                    // session's zone, which only the cast over the literal knows, so it stays text.
                    case types::logical_type::TIME_TZ:
                        if (auto parsed = core::date::parse_timetz(str)) {
                            if (!core::date::timetz_names_offset(str)) {
                                return vector::make_string_literal(resource, str);
                            }
                            return vector::make_scalar(resource,
                                                       types::complex_logical_type{types::logical_type::TIME_TZ},
                                                       *parsed);
                        }
                        return core::error_t(core::error_code_t::sql_parse_error,
                                             std::pmr::string{"invalid TIMETZ literal: " + std::string(str), resource});
                    case types::logical_type::TIMESTAMP:
                        if (auto parsed = core::date::parse_timestamp(str)) {
                            return vector::make_scalar(resource,
                                                       types::complex_logical_type{types::logical_type::TIMESTAMP},
                                                       *parsed);
                        }
                        return core::error_t(
                            core::error_code_t::sql_parse_error,
                            std::pmr::string{"invalid TIMESTAMP literal: " + std::string(str), resource});
                    case types::logical_type::TIMESTAMP_TZ:
                        if (auto parsed = core::date::parse_timestamptz(str)) {
                            if (!core::date::timestamptz_names_offset(str)) {
                                return vector::make_string_literal(resource, str);
                            }
                            return vector::make_scalar(resource,
                                                       types::complex_logical_type{types::logical_type::TIMESTAMP_TZ},
                                                       *parsed);
                        }
                        return core::error_t(
                            core::error_code_t::sql_parse_error,
                            std::pmr::string{"invalid TIMESTAMPTZ literal: " + std::string(str), resource});
                    case types::logical_type::INTERVAL: {
                        if (interval_mask && *interval_mask != INTERVAL_FULL_RANGE) {
                            VALUE_OR_RETURN(auto parsed, parse_masked_interval(resource, str, *interval_mask));
                            return vector::make_scalar(resource,
                                                       types::complex_logical_type{types::logical_type::INTERVAL},
                                                       parsed);
                        }
                        VALUE_OR_RETURN(auto parsed, core::date::parse_interval(resource, str));
                        return vector::make_scalar(resource,
                                                   types::complex_logical_type{types::logical_type::INTERVAL},
                                                   parsed);
                    }
                    default:
                        return core::error_t(core::error_code_t::sql_parse_error,
                                             std::pmr::string{"unsupported duration cast target", resource});
                }
            }
            if (leaves_literal_to_cast(target_type)) {
                return vector::make_string_literal(resource, str);
            }
            return cast_literal_text(resource, target_type, std::string(str), /*is_string_literal=*/true);
        }

        // Inside an array or a struct a value is stored data, so an untyped literal there is text
        // (PostgreSQL: ARRAY['a'] is text[]).
        vector::vector_t literal_as_text(std::pmr::memory_resource* resource, vector::vector_t value) {
            if (value.type().type() != types::logical_type::STRING_LITERAL) {
                return value;
            }
            return vector::make_scalar(resource, value.get_value<std::string_view>(0));
        }

        // Built on the first use, only read after it.
        const casts::cast_registry_t& builtin_casts() {
            static const auto registry = [] {
                casts::cast_registry_t built(std::pmr::new_delete_resource());
                casts::register_default_casts(built);
                return built;
            }();
            return registry;
        }

        // TRY_CAST by the built-in cast a column goes through.
        core::result_wrapper_t<vector::vector_t> try_cast_constant(std::pmr::memory_resource* resource,
                                                                   A_Const* constant,
                                                                   const types::complex_logical_type& target_type) {
            VALUE_OR_RETURN(auto literal, get_value(resource, pg_ptr_cast<Node>(constant)));
            const auto target = target_type.type();
            // Only the catalog converts to these.
            if (target == types::logical_type::UNKNOWN || types::is_reg_type(target)) {
                return literal;
            }
            auto cast = builtin_casts().resolve(literal.type(), target_type, casts::cast_type::explicit_only);
            if (!cast.has_value()) {
                return core::error_t(core::error_code_t::cannot_coerce,
                                     std::pmr::string{"no cast from " + catalog::format_type_be(literal.type(), false) +
                                                          " to " + catalog::format_type_be(target_type, false),
                                                      resource});
            }
            vector::vector_t converted(resource, target_type, 1);
            RETURN_IF_ERROR((*cast)(casts::cast_kind::try_cast,
                                    vector::make_flat_copy(resource, literal, 1),
                                    &converted,
                                    graph_execution_context{},
                                    1));
            // As in cast_string_literal: text without an offset reads in the session's zone, so it stays text.
            if (constant->val.type == T_String && !converted.is_null(0) &&
                ((target == types::logical_type::TIME_TZ && !core::date::timetz_names_offset(strVal(&constant->val))) ||
                 (target == types::logical_type::TIMESTAMP_TZ &&
                  !core::date::timestamptz_names_offset(strVal(&constant->val))))) {
                return literal;
            }
            return vector::make_constant_copy(resource, converted);
        }

        // False for a numeric literal to a numeric type or text, whose digits are read exactly, and for an INTERVAL
        // with fields, which the registry does not know.
        bool registry_converts(const TypeCast& cast,
                               const A_Const& constant,
                               const types::complex_logical_type& target_type) {
            const auto target = target_type.type();
            if (constant.val.type == T_Integer || constant.val.type == T_Float) {
                return !types::is_arithmetic_numeric(target) && target != types::logical_type::DECIMAL &&
                       target != types::logical_type::TEXT;
            }
            return target != types::logical_type::INTERVAL || cast.typeName->typmods == NIL;
        }
    } // namespace

    core::result_wrapper_t<vector::vector_t> get_value(std::pmr::memory_resource* resource, Node* node) {
        switch (nodeTag(node)) {
            case T_TypeCast: {
                auto cast = pg_ptr_cast<TypeCast>(node);
                if (!cast->arg || nodeTag(cast->arg) != T_A_Const) {
                    // Non-literal operands must be LOWERED (transform_expression), not folded here.
                    return core::error_t(
                        core::error_code_t::sql_parse_error,
                        std::pmr::string{"a cast over a non-constant operand is not a constant value", resource});
                }
                auto constant = pg_ptr_cast<A_Const>(cast->arg);
                if (constant->val.type == T_Null) {
                    return vector::make_null(resource, types::complex_logical_type{types::logical_type::NA});
                }
                VALUE_OR_RETURN(auto target_type, get_type(resource, cast->typeName));
                if (cast->try_cast && registry_converts(*cast, *constant, target_type)) {
                    return try_cast_constant(resource, constant, target_type);
                }
                if (constant->val.type != T_String) {
                    if (constant->val.type != T_Integer && constant->val.type != T_Float) {
                        return core::error_t(core::error_code_t::sql_parse_error,
                                             std::pmr::string{"a literal cast over " +
                                                                  node_tag_to_string(constant->val.type) +
                                                                  " is not supported",
                                                              resource});
                    }
                    if (leaves_literal_to_cast(target_type)) {
                        return numeric_literal_value(resource, &constant->val);
                    }
                    if (types::is_duration(target_type.type())) {
                        return core::error_t(core::error_code_t::sql_parse_error,
                                             std::pmr::string{"a numeric literal cannot be cast to " +
                                                                  cast_target_name(target_type.type()),
                                                              resource});
                    }
                    auto converted = cast_literal_text(resource,
                                                       target_type,
                                                       numeric_literal_text(&constant->val),
                                                       /*is_string_literal=*/false);
                    if (cast->try_cast && converted.has_error()) {
                        return vector::make_null(resource, target_type);
                    }
                    return converted;
                }
                std::optional<int32_t> interval_mask;
                if (target_type.type() == types::logical_type::INTERVAL && cast->typeName->typmods != NIL) {
                    if (nodeTag(linitial(cast->typeName->typmods)) != T_A_Const) {
                        return core::error_t(core::error_code_t::sql_parse_error,
                                             std::pmr::string{"incorrect interval field modifiers", resource});
                    }
                    interval_mask =
                        static_cast<int32_t>(intVal(&pg_ptr_cast<A_Const>(linitial(cast->typeName->typmods))->val));
                    if (*interval_mask == INTERVAL_MASK(SECOND) && list_length(cast->typeName->typmods) > 1) {
                        return core::error_t(core::error_code_t::sql_parse_error,
                                             std::pmr::string{"interval precision is not supported yet: " +
                                                                  std::string(strVal(&constant->val)),
                                                              resource});
                    }
                    if (*interval_mask != INTERVAL_FULL_RANGE &&
                        std::popcount(static_cast<uint32_t>(*interval_mask)) != 1) {
                        return core::error_t(core::error_code_t::sql_parse_error,
                                             std::pmr::string{"interval field range is not supported yet: " +
                                                                  std::string(strVal(&constant->val)),
                                                              resource});
                    }
                }
                auto converted = cast_string_literal(resource, target_type, strVal(&constant->val), interval_mask);
                if (cast->try_cast && converted.has_error()) {
                    return vector::make_null(resource, target_type);
                }
                return converted;
            }
            case T_A_Const: {
                auto* value = &(pg_ptr_cast<A_Const>(node)->val);
                switch (nodeTag(value)) {
                    case T_String:
                        return vector::make_string_literal(resource, strVal(value));
                    case T_Integer: // fall-through
                    case T_Float:
                        return numeric_literal_value(resource, value);
                    case T_Null:
                        return vector::make_null(resource, types::complex_logical_type{types::logical_type::NA});
                    default:
                        return core::error_t(
                            core::error_code_t::sql_parse_error,
                            std::pmr::string{"unsupported constant kind: " + node_tag_to_string(nodeTag(value)),
                                             resource});
                }
            }
            case T_A_ArrayExpr: {
                auto array = pg_ptr_cast<A_ArrayExpr>(node);
                return get_array(resource, array->elements);
            }
            case T_RowExpr: {
                auto row = pg_ptr_cast<RowExpr>(node);
                std::pmr::vector<vector::vector_t> fields(resource);
                std::pmr::vector<types::complex_logical_type> field_types(resource);
                fields.reserve(row->args->lst.size());
                field_types.reserve(row->args->lst.size());
                for (auto& field : row->args->lst) {
                    VALUE_OR_RETURN(auto written, get_value(resource, pg_ptr_cast<Node>(field.data)));
                    auto value = literal_as_text(resource, std::move(written));
                    field_types.push_back(value.type());
                    fields.push_back(std::move(value));
                }
                return vector::make_struct(resource,
                                           types::complex_logical_type::create_struct("", field_types),
                                           fields);
            }
            case T_SetToDefault:
                // Only an INSERT's VALUES cell takes a column's default
                return core::error_t(core::error_code_t::sql_parse_error,
                                     std::pmr::string{"DEFAULT is not allowed in this context", resource});
            default:
                return core::error_t(core::error_code_t::sql_parse_error,
                                     std::pmr::string{"unable to parse value", resource});
        }
    }

    core::result_wrapper_t<vector::vector_t> get_array(std::pmr::memory_resource* resource, PGList* list) {
        std::pmr::vector<vector::vector_t> values(resource);
        values.reserve(list->lst.size());
        for (auto& elem : list->lst) {
            VALUE_OR_RETURN(auto value, get_value(resource, pg_ptr_cast<Node>(elem.data)));
            values.push_back(literal_as_text(resource, std::move(value)));
        }
        if (values.empty()) {
            return vector::make_array(resource, types::complex_logical_type{types::logical_type::NA}, values);
        }
        types::complex_logical_type element_type{types::logical_type::UNKNOWN};
        bool element_type_found = false;
        for (const auto& value : values) {
            if (value.type().type() == types::logical_type::NA) {
                continue;
            }
            if (!element_type_found) {
                element_type = value.type();
                element_type_found = true;
            } else if (element_type != value.type()) {
                return core::error_t(core::error_code_t::sql_parse_error,
                                     std::pmr::string{"array has inconsistent element types", resource});
            }
        }
        if (!element_type_found) {
            element_type = types::complex_logical_type{types::logical_type::TEXT};
        }
        // A NULL element is typed as the element type: an NA child would not fit the array's child vector.
        for (auto& value : values) {
            if (value.type().type() == types::logical_type::NA) {
                value = vector::make_null(resource, element_type);
            }
        }
        return vector::make_array(resource, element_type, values);
    }

    core::result_wrapper_t<vector::vector_t> evaluate_const_a_expr(std::pmr::memory_resource* resource, A_Expr* node) {
        if (node->kind != AEXPR_OP) {
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{"Only AEXPR_OP supported in constant arithmetic", resource});
        }
        auto op_str = std::string_view(strVal(node->name->lst.back().data));
        if (!node->rexpr) {
            return core::error_t(
                core::error_code_t::sql_parse_error,
                std::pmr::string{"operator " + std::string(op_str) + " is missing its operand", resource});
        }

        auto resolve = [resource](Node* n) -> core::result_wrapper_t<vector::vector_t> {
            if (nodeTag(n) == T_A_Expr) {
                return evaluate_const_a_expr(resource, pg_ptr_cast<A_Expr>(n));
            }
            return get_value(resource, n);
        };

        auto left = node->lexpr ? resolve(node->lexpr)
                                : core::result_wrapper_t<vector::vector_t>{vector::make_scalar(resource, int64_t{0})};
        auto right = resolve(node->rexpr);
        if (left.has_error()) {
            return left;
        }
        if (right.has_error()) {
            return right;
        }

        if (op_str == "||") {
            const auto& head = left.value();
            const auto& tail = right.value();
            const auto concatenates = [](const vector::vector_t& operand) {
                return operand.type().type() == types::logical_type::NA || types::is_string(operand.type().type());
            };
            if (!concatenates(head) || !concatenates(tail)) {
                return core::error_t(core::error_code_t::unrecognized_function,
                                     std::pmr::string{"operator || is defined for text only", resource});
            }
            if (head.is_null(0) || tail.is_null(0)) {
                return vector::make_null(resource, types::complex_logical_type{types::logical_type::NA});
            }
            std::pmr::string joined{head.get_value<std::string_view>(0), resource};
            joined.append(tail.get_value<std::string_view>(0));
            return vector::make_scalar(resource, std::string_view{joined});
        }

        using op_t = operators::operator_code;
        op_t code;
        if (op_str == "+") {
            code = op_t::add;
        } else if (op_str == "-") {
            code = op_t::subtract;
        } else if (op_str == "*") {
            code = op_t::multiply;
        } else if (op_str == "/") {
            code = op_t::divide;
        } else if (op_str == "%") {
            code = op_t::mod;
        } else {
            return core::error_t(
                core::error_code_t::sql_parse_error,
                std::pmr::string{"Unknown arithmetic operator in constant expression: " + std::string(op_str),
                                 resource});
        }

        auto& lhs = left.value();
        auto& rhs = right.value();
        const auto lhs_type = lhs.type().type();
        const auto rhs_type = rhs.type().type();

        if ((code == op_t::divide || code == op_t::mod) && !rhs.is_null(0) && types::is_arithmetic_numeric(rhs_type)) {
            VALUE_OR_RETURN(auto as_double,
                            vector::vector_ops::cast_vector(resource,
                                                            vector::make_flat_copy(resource, rhs, 1),
                                                            types::complex_logical_type{types::logical_type::DOUBLE},
                                                            1));
            if (std::fpclassify(as_double.get_value<double>(0)) == FP_ZERO) {
                return core::error_t(core::error_code_t::division_by_zero,
                                     std::pmr::string{"division by zero", resource});
            }
        }

        if (lhs_type == types::logical_type::DECIMAL || rhs_type == types::logical_type::DECIMAL) {
            return core::error_t(
                core::error_code_t::unimplemented_yet,
                std::pmr::string{"constant arithmetic over a DECIMAL literal is not supported yet", resource});
        }
        if (lhs.is_null(0) || rhs.is_null(0)) {
            return vector::make_null(resource, types::complex_logical_type{types::logical_type::NA});
        }

        const auto kind = [code] {
            switch (code) {
                case op_t::add:
                    return vector::arithmetic_op::add;
                case op_t::subtract:
                    return vector::arithmetic_op::subtract;
                case op_t::multiply:
                    return vector::arithmetic_op::multiply;
                case op_t::divide:
                    return vector::arithmetic_op::divide;
                default:
                    return vector::arithmetic_op::mod;
            }
        }();
        const auto result_type = types::arithmetic_result_type(lhs_type, rhs_type, kind);
        if (result_type == types::logical_type::NA) {
            return core::error_t(core::error_code_t::unrecognized_function,
                                 std::pmr::string{"operator " + std::string(op_str) + " is not defined for " +
                                                      components::catalog::format_type_be(lhs.type()) + " and " +
                                                      components::catalog::format_type_be(rhs.type()),
                                                  resource});
        }
        const types::complex_logical_type result_complex{result_type};
        if (types::is_arithmetic_numeric(lhs_type) && types::is_arithmetic_numeric(rhs_type)) {
            const auto to_result = [&](const vector::vector_t& operand) {
                return vector::vector_ops::cast_vector(resource,
                                                       vector::make_flat_copy(resource, operand, 1),
                                                       result_complex,
                                                       1);
            };
            if (lhs_type != result_type) {
                VALUE_OR_RETURN(lhs, to_result(lhs));
            }
            if (rhs_type != result_type) {
                VALUE_OR_RETURN(rhs, to_result(rhs));
            }
        }
        vector::vector_t output(resource, result_complex, 1);
        if (auto error = vector::operations::apply_binary(code, lhs, rhs, &output, graph_execution_context{}, 1);
            error.contains_error()) {
            return error;
        }
        return vector::make_constant_copy(resource, output);
    }

    components::catalog::drop_behavior_t drop_behavior_of(DropBehavior written) noexcept {
        // No `default:` — a new grammar value must break this build, not fall into either form silently.
        switch (written) {
            case DROP_CASCADE:
                return components::catalog::drop_behavior_t::cascade_;
            case DROP_RESTRICT:
                break;
        }
        return components::catalog::drop_behavior_t::restrict_;
    }

    namespace {
        // DEFAULT is the one place this component knows the declared type, so a DECIMAL literal is
        // parsed exactly against (width, scale) instead of typed DOUBLE (measured 2026-09-05:
        // numeric(38,20) DEFAULT 0.12345678901234567890 became ...168, short by 722 at the 20th place).
        // A floating column takes its fractional literal as a double the same way, since the literal
        // is an exact DECIMAL otherwise, and the stored default would not match the column's type.
        // INSERT/UPDATE values still lose the digits this way; don't duplicate the fix here.
        core::result_wrapper_t<vector::vector_t> default_clause_value(std::pmr::memory_resource* resource,
                                                                      const types::complex_logical_type& declared,
                                                                      Node* expr) {
            const bool declared_decimal =
                declared.type() == types::logical_type::DECIMAL && declared.extension() != nullptr;
            const bool declared_floating =
                declared.type() == types::logical_type::DOUBLE || declared.type() == types::logical_type::FLOAT;
            if ((declared_decimal || declared_floating) && nodeTag(expr) == T_A_Const) {
                Value* value = &pg_ptr_cast<A_Const>(expr)->val;
                const auto tag = nodeTag(value);
                if ((tag == T_Integer && declared_decimal) || tag == T_Float) {
                    return cast_literal_text(resource,
                                             declared,
                                             numeric_literal_text(value),
                                             /*is_string_literal=*/false);
                }
            }
            return get_value(resource, expr);
        }

        // A NULL literal is typed with the declared type, never NA.
        vector::vector_t declared_default(std::pmr::memory_resource* resource,
                                          const types::complex_logical_type& declared,
                                          vector::vector_t literal) {
            if (literal.is_null(0)) {
                return vector::make_null(resource, declared);
            }
            return literal;
        }
    } // namespace

    core::result_wrapper_t<std::vector<table::column_definition_t>>
    get_column_definitions(std::pmr::memory_resource* resource, PGList& table_elts) {
        std::vector<table::column_definition_t> out;
        out.reserve(table_elts.lst.size());
        for (auto data : table_elts.lst) {
            if (nodeTag(data.data) == T_TableLikeClause) {
                return core::error_t(
                    core::error_code_t::unimplemented_yet,
                    std::pmr::string{"CREATE TABLE ... (LIKE ...) is not supported: list the columns", resource});
            }
            if (nodeTag(data.data) != T_ColumnDef) {
                continue;
            }
            auto coldef = pg_ptr_cast<ColumnDef>(data.data);
            auto type = get_type(resource, coldef->typeName);
            if (type.has_error()) {
                return type.convert_error<std::vector<table::column_definition_t>>();
            }
            type.value().set_alias(coldef->colname);
            bool not_null = coldef->is_not_null;
            std::optional<vector::vector_t> default_val;

            if (coldef->constraints) {
                for (auto cdata : coldef->constraints->lst) {
                    auto constraint = pg_ptr_cast<Constraint>(cdata.data);
                    switch (constraint->contype) {
                        case CONSTR_NOTNULL:
                            not_null = true;
                            break;
                        case CONSTR_DEFAULT:
                            if (constraint->raw_expr) {
                                if (auto val = default_clause_value(resource, type.value(), constraint->raw_expr);
                                    val.has_error()) {
                                    return val.convert_error<std::vector<table::column_definition_t>>();
                                } else {
                                    default_val = declared_default(resource, type.value(), std::move(val.value()));
                                }
                            }
                            break;
                        case CONSTR_PRIMARY:
                            not_null = true;
                            break;
                        default:
                            break;
                    }
                }
            }

            if (coldef->raw_default && !default_val) {
                if (auto val = default_clause_value(resource, type.value(), coldef->raw_default); val.has_error()) {
                    return val.convert_error<std::vector<table::column_definition_t>>();
                } else {
                    default_val = declared_default(resource, type.value(), std::move(val.value()));
                }
            }

            out.emplace_back(coldef->colname, std::move(type.value()), not_null, std::move(default_val));
        }
        return out;
    }

    namespace {
        void decode_fk_reference(const Constraint* constraint, table::table_constraint_t& tc) {
            if (constraint->pk_attrs) {
                for (auto col : constraint->pk_attrs->lst) {
                    tc.ref_columns.emplace_back(strVal(col.data));
                }
            }
            if (constraint->pktable) {
                const auto referenced = rangevar_to_qualified_name(constraint->pktable);
                tc.ref_database = referenced.database.t;
                tc.ref_schema = referenced.schema.t;
                tc.ref_collection = referenced.collection.t;
            }
            // PostgreSQL stores ' '/'\0' for unspecified MATCH/action; normalize so downstream never sees it.
            if (constraint->fk_matchtype == 'f' || constraint->fk_matchtype == 'p' || constraint->fk_matchtype == 's') {
                tc.fk_matchtype = constraint->fk_matchtype;
            }
            const auto da = constraint->fk_del_action;
            if (da == 'a' || da == 'r' || da == 'c' || da == 'n' || da == 'd') {
                tc.fk_del_action = da;
            }
            const auto ua = constraint->fk_upd_action;
            if (ua == 'a' || ua == 'r' || ua == 'c' || ua == 'n' || ua == 'd') {
                tc.fk_upd_action = ua;
            }
        }
    } // namespace

    void register_referenced_tables(logical_plan::catalog_resolves_t* resolves,
                                    const qualified_name_t& owner,
                                    PGList& table_elts) {
        const auto take = [&](Node* data) {
            if (data == nullptr || nodeTag(data) != T_Constraint) {
                return;
            }
            const auto* constraint = pg_ptr_cast<Constraint>(data);
            if (constraint->contype == CONSTR_FOREIGN && constraint->pktable) {
                resolves->referenced_tables.push_back(
                    logical_plan::referenced_table_t{owner, rangevar_to_qualified_name(constraint->pktable)});
            }
        };
        for (auto data : table_elts.lst) {
            if (nodeTag(data.data) == T_ColumnDef) {
                const auto* coldef = pg_ptr_cast<ColumnDef>(data.data);
                if (coldef->constraints) {
                    for (auto cdata : coldef->constraints->lst) {
                        take(pg_ptr_cast<Node>(cdata.data));
                    }
                }
            } else {
                take(pg_ptr_cast<Node>(data.data));
            }
        }
    }

    namespace {
        core::error_t refuse_exclusion_constraint(std::pmr::memory_resource* resource) {
            return core::error_t(
                core::error_code_t::unimplemented_yet,
                std::pmr::string{"EXCLUDE constraints are not supported yet: the constraint would have been "
                                 "silently dropped",
                                 resource});
        }

        core::error_t refuse_constraint_attribute(std::pmr::memory_resource* resource, std::string_view spelling) {
            std::pmr::string msg{"the ", resource};
            msg.append(spelling.data(), spelling.size());
            msg += " constraint attribute is not supported yet: it would have been silently dropped";
            return core::error_t(core::error_code_t::unimplemented_yet, std::move(msg));
        }

        // DEFERRABLE / INITIALLY DEFERRED arrive as fields on the constraint node (processCASbits in gram.y).
        core::error_t refuse_deferrability_fields(std::pmr::memory_resource* resource, const Constraint& constraint) {
            if (constraint.initdeferred) {
                return refuse_constraint_attribute(resource, "INITIALLY DEFERRED");
            }
            if (constraint.deferrable) {
                return refuse_constraint_attribute(resource, "DEFERRABLE");
            }
            return core::error_t::no_error();
        }
    } // namespace

    core::result_wrapper_t<std::vector<table::table_constraint_t>>
    extract_table_constraints(std::pmr::memory_resource* resource,
                              PGList& table_elts,
                              const char* raw_sql,
                              std::vector<Node*>* check_expressions) {
        std::vector<table::table_constraint_t> result;
        for (auto data : table_elts.lst) {
            if (nodeTag(data.data) != T_Constraint) {
                continue;
            }
            auto constraint = pg_ptr_cast<Constraint>(data.data);
            RETURN_IF_ERROR(refuse_deferrability_fields(resource, *constraint));
            table::table_constraint_t tc;
            if (constraint->conname) {
                tc.name = constraint->conname;
            }
            // No default: a `default: continue` would CREATE the table with an undecided constraint silently absent.
            switch (constraint->contype) {
                case CONSTR_PRIMARY:
                    tc.type = table::table_constraint_type::PRIMARY_KEY;
                    break;
                case CONSTR_UNIQUE:
                    tc.type = table::table_constraint_type::UNIQUE;
                    break;
                case CONSTR_FOREIGN:
                    tc.type = table::table_constraint_type::FOREIGN_KEY;
                    if (constraint->fk_attrs) {
                        for (auto col : constraint->fk_attrs->lst) {
                            tc.columns.emplace_back(strVal(col.data));
                        }
                    }
                    decode_fk_reference(constraint, tc);
                    check_expressions->push_back(tc.type == table::table_constraint_type::CHECK ? constraint->raw_expr
                                                                                                : nullptr);
                    result.push_back(std::move(tc));
                    continue;
                case CONSTR_CHECK:
                    tc.type = table::table_constraint_type::CHECK;
                    if (constraint->raw_expr) {
                        if (auto expr_res = slice_check_expression(resource, raw_sql, constraint->location);
                            expr_res.has_error()) {
                            return expr_res.convert_error<std::vector<table::table_constraint_t>>();
                        } else {
                            tc.check_expression = std::move(expr_res.value());
                        }
                    }
                    check_expressions->push_back(tc.type == table::table_constraint_type::CHECK ? constraint->raw_expr
                                                                                                : nullptr);
                    result.push_back(std::move(tc));
                    continue;
                case CONSTR_EXCLUSION:
                    return refuse_exclusion_constraint(resource);
                case CONSTR_NULL:
                case CONSTR_NOTNULL:
                case CONSTR_DEFAULT:
                    return core::error_t(
                        core::error_code_t::sql_parse_error,
                        std::pmr::string{"a column property reached the table-constraint list", resource});
                case CONSTR_ATTR_DEFERRABLE:
                    return refuse_constraint_attribute(resource, "DEFERRABLE");
                case CONSTR_ATTR_DEFERRED:
                    return refuse_constraint_attribute(resource, "INITIALLY DEFERRED");
                case CONSTR_ATTR_NOT_DEFERRABLE:
                case CONSTR_ATTR_IMMEDIATE:
                    continue;
            }
            if (constraint->keys) {
                for (auto key : constraint->keys->lst) {
                    tc.columns.emplace_back(strVal(key.data));
                }
            }
            check_expressions->push_back(tc.type == table::table_constraint_type::CHECK ? constraint->raw_expr
                                                                                        : nullptr);
            result.push_back(std::move(tc));
        }
        return result;
    }

    core::result_wrapper_t<std::vector<table::table_constraint_t>>
    extract_column_constraints(std::pmr::memory_resource* resource,
                               PGList& table_elts,
                               const char* raw_sql,
                               std::vector<Node*>* check_expressions) {
        std::vector<table::table_constraint_t> result;
        for (auto data : table_elts.lst) {
            if (nodeTag(data.data) != T_ColumnDef) {
                continue;
            }
            auto coldef = pg_ptr_cast<ColumnDef>(data.data);
            if (!coldef->constraints || !coldef->colname) {
                continue;
            }
            const std::string colname{coldef->colname};
            for (auto cdata : coldef->constraints->lst) {
                auto constraint = pg_ptr_cast<Constraint>(cdata.data);
                RETURN_IF_ERROR(refuse_deferrability_fields(resource, *constraint));
                table::table_constraint_t tc;
                if (constraint->conname) {
                    tc.name = constraint->conname;
                }
                switch (constraint->contype) {
                    case CONSTR_PRIMARY:
                        tc.type = table::table_constraint_type::PRIMARY_KEY;
                        tc.columns.emplace_back(colname);
                        break;
                    case CONSTR_UNIQUE:
                        tc.type = table::table_constraint_type::UNIQUE;
                        tc.columns.emplace_back(colname);
                        break;
                    case CONSTR_FOREIGN:
                        tc.type = table::table_constraint_type::FOREIGN_KEY;
                        // The grammar leaves fk_attrs empty here; the decorated column is the referencing list.
                        tc.columns.emplace_back(colname);
                        decode_fk_reference(constraint, tc);
                        break;
                    case CONSTR_CHECK:
                        tc.type = table::table_constraint_type::CHECK;
                        if (constraint->raw_expr) {
                            if (auto expr_res = slice_check_expression(resource, raw_sql, constraint->location);
                                expr_res.has_error()) {
                                return expr_res.convert_error<std::vector<table::table_constraint_t>>();
                            } else {
                                tc.check_expression = std::move(expr_res.value());
                            }
                        }
                        break;
                    case CONSTR_NULL:
                    case CONSTR_NOTNULL:
                    case CONSTR_DEFAULT:
                        continue;
                    case CONSTR_EXCLUSION:
                        return refuse_exclusion_constraint(resource);
                    case CONSTR_ATTR_DEFERRABLE:
                        return refuse_constraint_attribute(resource, "DEFERRABLE");
                    case CONSTR_ATTR_DEFERRED:
                        return refuse_constraint_attribute(resource, "INITIALLY DEFERRED");
                    case CONSTR_ATTR_NOT_DEFERRABLE:
                    case CONSTR_ATTR_IMMEDIATE:
                        continue;
                }
                check_expressions->push_back(tc.type == table::table_constraint_type::CHECK ? constraint->raw_expr
                                                                                            : nullptr);
                result.push_back(std::move(tc));
            }
        }
        return result;
    }

    namespace {
        // A paren inside a string or comment is not punctuation and must be skipped whole.
        std::size_t skip_region(std::string_view text, std::size_t at) {
            const auto rest = text.size() - at;
            if (rest >= 2 && text[at] == '-' && text[at + 1] == '-') {
                const auto line_end = text.find('\n', at);
                return (line_end == std::string_view::npos ? text.size() : line_end) - at;
            }
            if (rest >= 2 && text[at] == '/' && text[at + 1] == '*') {
                std::size_t cursor = at + 2;
                int depth = 1;
                while (cursor + 1 < text.size() && depth > 0) {
                    if (text[cursor] == '/' && text[cursor + 1] == '*') {
                        ++depth;
                        cursor += 2;
                    } else if (text[cursor] == '*' && text[cursor + 1] == '/') {
                        --depth;
                        cursor += 2;
                    } else {
                        ++cursor;
                    }
                }
                return (depth == 0 ? cursor : text.size()) - at;
            }
            if (text[at] == '$') {
                const auto tag_end = text.find('$', at + 1);
                if (tag_end != std::string_view::npos) {
                    const auto tag = text.substr(at, tag_end - at + 1);
                    const auto closing = text.find(tag, tag_end + 1);
                    if (closing != std::string_view::npos) {
                        return closing + tag.size() - at;
                    }
                }
                return 0;
            }
            // '...'/"..." double the quote to escape it; E'...' lets a backslash escape instead.
            std::size_t start = at;
            bool backslash_escapes = false;
            if ((text[at] == 'E' || text[at] == 'e') && at + 1 < text.size() && text[at + 1] == '\'') {
                backslash_escapes = true;
                start = at + 1;
            } else if (text[at] != '\'' && text[at] != '"') {
                return 0;
            }
            const char quote = text[start];
            std::size_t cursor = start + 1;
            while (cursor < text.size()) {
                if (backslash_escapes && text[cursor] == '\\' && cursor + 1 < text.size()) {
                    cursor += 2;
                    continue;
                }
                if (text[cursor] == quote) {
                    if (cursor + 1 < text.size() && text[cursor + 1] == quote) {
                        cursor += 2;
                        continue;
                    }
                    return cursor + 1 - at;
                }
                ++cursor;
            }
            return text.size() - at;
        }

        std::string_view trim_view(std::string_view text) {
            const auto first = text.find_first_not_of(" \t\r\n");
            if (first == std::string_view::npos) {
                return {};
            }
            return text.substr(first, text.find_last_not_of(" \t\r\n") - first + 1);
        }
    } // namespace

    core::result_wrapper_t<std::string>
    slice_check_expression(std::pmr::memory_resource* resource, const char* raw_sql, int check_location) {
        if (!raw_sql) {
            return core::error_t{core::error_code_t::internal_error,
                                 std::pmr::string{"CHECK constraint cannot be stored: the statement text is not "
                                                  "available to read the expression from",
                                                  resource}};
        }
        const std::string_view sql{raw_sql};
        if (check_location < 0 || static_cast<std::size_t>(check_location) >= sql.size()) {
            return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"CHECK constraint cannot be stored: its position in the statement is unknown",
                                 resource}};
        }

        std::size_t cursor = static_cast<std::size_t>(check_location);
        while (cursor < sql.size() && sql[cursor] != '(') {
            const auto region = skip_region(sql, cursor);
            cursor += region > 0 ? region : 1;
        }
        if (cursor >= sql.size()) {
            return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"CHECK constraint cannot be stored: no '(' follows the CHECK keyword", resource}};
        }

        const std::size_t begin = cursor + 1;
        int depth = 1;
        cursor = begin;
        while (cursor < sql.size() && depth > 0) {
            const auto region = skip_region(sql, cursor);
            if (region > 0) {
                cursor += region;
                continue;
            }
            if (sql[cursor] == '(') {
                ++depth;
            } else if (sql[cursor] == ')') {
                --depth;
                if (depth == 0) {
                    break;
                }
            }
            ++cursor;
        }
        if (depth != 0) {
            return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"CHECK constraint cannot be stored: its parentheses are unbalanced", resource}};
        }

        const auto expression = trim_view(sql.substr(begin, cursor - begin));
        if (expression.empty()) {
            return core::error_t{core::error_code_t::internal_error,
                                 std::pmr::string{"CHECK constraint carries no expression", resource}};
        }
        return std::string{expression};
    }

    logical_plan::node_ptr
    name_catalog_target(const core::schema_t& schema, const core::relname_t& relname, logical_plan::node_ptr node) {
        if (!node) {
            return node;
        }
        if (node->type() == logical_plan::node_type::insert_on_conflict_t) {
            name_catalog_target(schema, relname, node->children().front());
        }
        node->set_target(qualified_name_t{schema, relname});
        return node;
    }

    qualified_name_t type_reference_of(const types::complex_logical_type& type) {
        if (type.type() == types::logical_type::UNKNOWN && type.extension() != nullptr) {
            const auto* unknown = static_cast<const types::unknown_logical_type_extension*>(type.extension());
            return qualified_name_t{core::dbname_t{unknown->type_database()},
                                    core::schema_t{unknown->type_schema()},
                                    core::relname_t{unknown->type_name()}};
        }
        return qualified_name_t{core::relname_t{type.type_name()}};
    }

    void register_catalog_resolve_types(std::pmr::memory_resource* resource,
                                        logical_plan::catalog_resolves_t* resolves,
                                        std::span<const qualified_name_t> type_names) {
        if (type_names.empty()) {
            return;
        }
        auto& node = resolves->ensure(resource, logical_plan::resolve_kind::type);
        for (const auto& name : type_names) {
            logical_plan::resolve_entry_t entry;
            entry.written = name;
            node.add(std::move(entry));
        }
    }

    core::result_wrapper_t<function_qualified_name_t> called_function(std::pmr::memory_resource* resource,
                                                                      const List* funcname) {
        if (!funcname || funcname->lst.empty()) {
            return function_qualified_name_t{};
        }
        std::vector<std::string> parts;
        for (const auto& part : funcname->lst) {
            if (!part.data || nodeTag(part.data) != T_String) {
                return core::error_t(core::error_code_t::sql_parse_error,
                                     std::pmr::string{"malformed function name", resource});
            }
            parts.emplace_back(strVal(part.data));
        }
        std::string written = parts.front();
        for (auto part = std::next(parts.begin()); part != parts.end(); ++part) {
            written += '.';
            written += *part;
        }
        switch (parts.size()) {
            case 1:
                return function_qualified_name_t{core::function_name_t{parts[0]}};
            case 2:
                return function_qualified_name_t{core::schema_t{parts[0]}, core::function_name_t{parts[1]}};
            case 3:
                return function_qualified_name_t{core::dbname_t{parts[0]},
                                                 core::schema_t{parts[1]},
                                                 core::function_name_t{parts[2]}};
            // PostgreSQL 18 namespace.c DeconstructQualifiedName: a function is database.schema.name at most; a
            // connection's database holds tables only.
            default:
                return core::error_t(
                    core::error_code_t::sql_parse_error,
                    std::pmr::string{"improper qualified name (too many dotted names): " + written, resource});
        }
    }

    void register_catalog_resolve_database(std::pmr::memory_resource* resource,
                                           logical_plan::catalog_resolves_t* resolves,
                                           const std::string& connection,
                                           const std::string& database) {
        if (database.empty()) {
            return;
        }
        logical_plan::resolve_entry_t entry;
        entry.written.connection = core::connection_name_t{connection};
        entry.written.database = core::dbname_t{database};
        resolves->ensure(resource, logical_plan::resolve_kind::database).add(std::move(entry));
    }

    void register_catalog_resolve_namespace(std::pmr::memory_resource* resource,
                                            logical_plan::catalog_resolves_t* resolves,
                                            const qualified_name_t& name) {
        if (name.schema.t.empty()) {
            return;
        }
        logical_plan::resolve_entry_t entry;
        entry.written = qualified_name_t{name.connection, name.database, name.schema, core::relname_t{}};
        resolves->ensure(resource, logical_plan::resolve_kind::namespace_).add(std::move(entry));
    }

    namespace {
        void register_constraint_entry(std::pmr::memory_resource* resource,
                                       logical_plan::catalog_resolves_t* resolves,
                                       std::size_t table_index,
                                       constraint_resolve_kind with_constraints) {
            if (with_constraints == constraint_resolve_kind::none) {
                return;
            }
            logical_plan::resolve_entry_t constraint_entry;
            constraint_entry.target = table_index;
            constraint_entry.direction = logical_plan::resolve_direction::outgoing;
            constraint_entry.names_only = (with_constraints == constraint_resolve_kind::names_only);
            resolves->ensure(resource, logical_plan::resolve_kind::constraint).add(std::move(constraint_entry));
        }

        std::size_t register_table_entry(std::pmr::memory_resource* resource,
                                         logical_plan::catalog_resolves_t* resolves,
                                         const qualified_name_t& name,
                                         constraint_resolve_kind with_constraints) {
            register_catalog_resolve_namespace(resource, resolves, name);
            if (name.collection.t.empty()) {
                return logical_plan::resolve_entry_t::no_target;
            }
            logical_plan::resolve_entry_t table_entry;
            table_entry.written = name;
            const auto table_index =
                resolves->ensure(resource, logical_plan::resolve_kind::table).add(std::move(table_entry));
            register_constraint_entry(resource, resolves, table_index, with_constraints);
            return table_index;
        }
    } // namespace

    void register_catalog_resolve_table(std::pmr::memory_resource* resource,
                                        logical_plan::catalog_resolves_t* resolves,
                                        const qualified_name_t& name,
                                        constraint_resolve_kind with_constraints) {
        register_table_entry(resource, resolves, name, with_constraints);
    }

    void register_catalog_resolve_table_in_owner_schema(std::pmr::memory_resource* resource,
                                                        logical_plan::catalog_resolves_t* resolves,
                                                        const qualified_name_t& owner,
                                                        const std::string& relname,
                                                        constraint_resolve_kind with_constraints) {
        logical_plan::resolve_entry_t target;
        target.written.collection = core::relname_t{relname};
        target.namespace_of = register_table_entry(resource, resolves, owner, constraint_resolve_kind::none);
        const auto target_index = resolves->ensure(resource, logical_plan::resolve_kind::table).add(std::move(target));
        register_constraint_entry(resource, resolves, target_index, with_constraints);
    }

    void register_catalog_resolve_tables(std::pmr::memory_resource* resource,
                                         logical_plan::catalog_resolves_t* resolves,
                                         std::span<const qualified_name_t> names) {
        for (const auto& name : names) {
            register_catalog_resolve_table(resource, resolves, name, constraint_resolve_kind::none);
        }
    }

    types::complex_logical_type sub_query_placeholder(SubLinkType kind) {
        switch (kind) {
            case EXISTS_SUBLINK:
                return types::complex_logical_type{types::logical_type::BOOLEAN};
            case ALL_SUBLINK:
            case ANY_SUBLINK:
            case ARRAY_SUBLINK:
                return types::complex_logical_type::create_list(types::complex_logical_type{types::logical_type::NA});
            default:
                return types::complex_logical_type{types::logical_type::NA};
        }
    }
} // namespace components::sql::transform
