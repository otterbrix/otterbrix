#include "resolve_type.hpp"

#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/system_table_schemas.hpp>
#include <components/logical_plan/for_each_plan_call.hpp>
#include <components/sql/transformer/utils.hpp>
#include <core/tracy/tracy.hpp>

namespace services::dispatcher {

    bool resolve_builtin(components::types::complex_logical_type& ct) {
        const auto lt = components::catalog::pg_name_to_logical_type(ct.type_name());
        if (lt == components::types::logical_type::UNKNOWN)
            return false;
        const std::string alias = ct.has_alias() ? ct.alias() : std::string{};
        ct = components::types::complex_logical_type{lt};
        if (!alias.empty())
            ct.set_alias(alias);
        return true;
    }

    // Sync — reads UDT metadata from the plan's resolved type entries exclusively.
    // transform_create_table / transform_types register a type entry per UDT, and we
    // consume what the resolve operator stamped. Misses leave the type as UNKNOWN —
    // validate_types surfaces "type not registered".
    components::catalog::oid_t resolve_one_type(components::types::complex_logical_type& ct,
                                                const catalog_resolves_t* resolves) {
        if (ct.type() != components::types::logical_type::UNKNOWN)
            return components::catalog::builtin_type_to_oid(ct.type());
        if (resolve_builtin(ct))
            return components::catalog::builtin_type_to_oid(ct.type());
        if (!resolves) {
            return components::catalog::INVALID_OID;
        }
        const auto* md = resolves->type_md(components::sql::transform::type_reference_of(ct));
        if (!md)
            return components::catalog::INVALID_OID;
        const std::string alias = ct.has_alias() ? ct.alias() : std::string{};
        ct = md->type;
        if (!alias.empty())
            ct.set_alias(alias);
        return md->type_oid;
    }

    void resolve_column_definitions(std::vector<components::table::column_definition_t>& cols,
                                    const catalog_resolves_t* resolves) {
        OTB_ZONE_N("dispatcher::resolve_column_definitions");
        for (auto& col : cols) {
            auto& ct = col.type();
            resolve_one_type(ct, resolves);
            if (ct.type() == components::types::logical_type::STRUCT) {
                for (auto& field : ct.child_types()) {
                    resolve_one_type(field, resolves);
                }
            }
            if (ct.type() == components::types::logical_type::ARRAY) {
                const auto* arr_ext =
                    static_cast<const components::types::array_logical_type_extension*>(ct.extension());
                auto inner = arr_ext->internal_type();
                const size_t sz = arr_ext->size();
                if (inner.type() == components::types::logical_type::UNKNOWN) {
                    resolve_one_type(inner, resolves);
                    std::string alias = ct.has_alias() ? ct.alias() : std::string{};
                    ct = components::types::complex_logical_type::create_array(inner, sz);
                    if (!alias.empty())
                        ct.set_alias(alias);
                }
            }
            if (ct.type() == components::types::logical_type::LIST) {
                const auto* list_ext =
                    static_cast<const components::types::list_logical_type_extension*>(ct.extension());
                auto inner = list_ext->node();
                if (inner.type() == components::types::logical_type::UNKNOWN) {
                    resolve_one_type(inner, resolves);
                    std::string alias = ct.has_alias() ? ct.alias() : std::string{};
                    ct = components::types::complex_logical_type::create_list(inner);
                    if (!alias.empty())
                        ct.set_alias(alias);
                }
            }
        }
    }

    void resolve_expression_types(const components::logical_plan::node_ptr& node, const catalog_resolves_t* resolves) {
        namespace ce = components::expressions;
        namespace lp = components::logical_plan;
        auto resolve_cast = [resolves](const ce::expression_ptr& expression) {
            if (expression->group() == ce::expression_group::cast) {
                auto target = expression->result_type();
                resolve_one_type(target, resolves);
                expression->set_result_type(target);
            }
        };
        auto on_expression = [&resolve_cast](const ce::expression_ptr& expression, const lp::node_t&, bool) {
            ce::for_each_expression(expression, resolve_cast);
        };
        auto on_table_function = [&resolve_cast](const lp::node_function_t& function, const lp::node_t&) {
            ce::for_each_expression(ce::expression_ptr{function.call()}, resolve_cast);
        };
        lp::for_each_plan_expression(node.get(), on_expression, on_table_function);
    }

} // namespace services::dispatcher