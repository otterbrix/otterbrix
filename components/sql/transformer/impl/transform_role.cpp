#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/ddl_metadata_builder.hpp>
#include <components/logical_plan/node_drop.hpp>
#include <components/logical_plan/node_insert.hpp>
#include <components/sql/transformer/transformer.hpp>

#include <string>
#include <string_view>

namespace components::sql::transform {

    namespace {

        core::error_t refused_role_option(std::pmr::memory_resource* resource, std::string_view option) {
            std::pmr::string msg{"CREATE ROLE ... ", resource};
            msg.append(option);
            msg.append(" is not supported: the engine keeps no passwords, memberships or resource limits; nothing was "
                       "created");
            return core::error_t(core::error_code_t::unimplemented_yet, std::move(msg));
        }

    } // namespace

    // A role is one pg_authid row, written as a catalog write: the statement's oid round gives it its oid. PostgreSQL
    // 18 defaults; CREATE USER implies LOGIN. Nothing reads the attributes to grant or refuse.
    core::result_wrapper_t<logical_plan::node_ptr> transformer::transform_create_role(CreateRoleStmt& node) {
        catalog::role_attributes_t attributes;
        attributes.can_login = node.stmt_type == ROLESTMT_USER;
        if (node.options != nullptr) {
            for (auto data : node.options->lst) {
                auto* def = pg_ptr_cast<DefElem>(data.data);
                const std::string_view option{def->defname};
                const bool on = def->arg != nullptr && nodeTag(def->arg) == T_Integer && intVal(def->arg) != 0;
                if (option == "superuser") {
                    attributes.superuser = on;
                } else if (option == "inherit") {
                    attributes.inherit = on;
                } else if (option == "createrole") {
                    attributes.create_role = on;
                } else if (option == "createdb") {
                    attributes.create_db = on;
                } else if (option == "canlogin") {
                    attributes.can_login = on;
                } else if (option == "isreplication") {
                    attributes.replication = on;
                } else if (option == "connectionlimit") {
                    attributes.connection_limit = static_cast<std::int32_t>(intVal(def->arg));
                } else {
                    return refused_role_option(resource_, option);
                }
            }
        }
        auto insert = logical_plan::make_node_insert(
            resource_,
            catalog::make_pg_authid_row(resource_, catalog::INVALID_OID, construct(node.role), attributes));
        insert->set_table_oid(catalog::well_known_oid::pg_authid_table);
        return logical_plan::node_ptr{insert};
    }

    core::result_wrapper_t<logical_plan::node_ptr> transformer::transform_drop_role(DropRoleStmt& node) {
        if (node.roles == nullptr || node.roles->lst.size() != 1) {
            return core::error_t(
                core::error_code_t::unimplemented_yet,
                std::pmr::string{"DROP ROLE drops one role per statement; nothing was dropped", resource_});
        }
        auto drop = logical_plan::make_node_drop(resource_, logical_plan::drop_target_kind::role);
        drop->set_if_exists(node.missing_ok);
        drop->set_target(qualified_name_t{core::relname_t{std::string{strVal(node.roles->lst.front().data)}}});
        catalog_resolves_.ensure_role_names(resource_);
        return logical_plan::node_ptr{drop};
    }

} // namespace components::sql::transform
