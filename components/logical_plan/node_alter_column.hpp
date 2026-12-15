#pragma once

#include "node.hpp"
#include "node_catalog_resolve.hpp"
#include <components/base/identifier_types.hpp>

#include <components/catalog/catalog_codes.hpp>
#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/results/ddl_result.hpp>
#include <components/table/column_definition.hpp>

#include <memory_resource>
#include <string>

namespace components::logical_plan {

    enum class alter_column_op : uint8_t
    {
        add,
        rename,
        drop,
        // The NOT NULL of a PRIMARY KEY added by ALTER, on the column attoid().
        set_not_null
    };

    // Lowered from node_alter_table_t by rewrite_alter_table; computed_ (relkind='g') routes add/drop through
    // operator_computed_field_register_t/unregister_t instead of the plain operators.
    class node_alter_column_t final : public node_t {
    public:
        node_alter_column_t(std::pmr::memory_resource* resource, alter_column_op op);

        alter_column_op op() const noexcept { return op_; }

        const components::table::column_definition_t& column() const noexcept { return column_; }
        components::table::column_definition_t& column() noexcept { return column_; }
        void set_column(components::table::column_definition_t column) { column_ = std::move(column); }

        const core::columnname_t& old_name() const noexcept { return old_name_; }
        void set_old_name(core::columnname_t name) { old_name_ = std::move(name); }
        const core::columnname_t& new_name() const noexcept { return new_name_; }
        void set_new_name(core::columnname_t name) { new_name_ = std::move(name); }

        // column_name_ is shared with the computed-unregister route.
        const core::columnname_t& column_name() const noexcept { return column_name_; }
        void set_column_name(core::columnname_t name) { column_name_ = std::move(name); }
        components::catalog::drop_behavior_t behavior() const noexcept { return behavior_; }
        void set_behavior(components::catalog::drop_behavior_t b) noexcept { behavior_ = b; }
        // With target(), what a refusal names the column's owner by: "column c of materialized view db.mv".
        char relkind() const noexcept { return relkind_; }
        void set_relkind(char relkind) noexcept { relkind_ = relkind; }

        components::catalog::oid_t attoid() const noexcept { return attoid_; }
        void set_attoid(components::catalog::oid_t a) noexcept { attoid_ = a; }

        // ADD COLUMN: the pg_attrdef row's oid of a column whose DEFAULT is stored (catalog::stores_attrdef).
        components::catalog::oid_t attrdef_oid() const noexcept { return attrdef_oid_; }
        void set_attrdef_oid(components::catalog::oid_t oid) noexcept { attrdef_oid_ = oid; }

        bool computed() const noexcept { return computed_; }
        void set_computed(bool v) noexcept { computed_ = v; }
        const std::pmr::vector<components::table::column_definition_t>& registered_cols() const noexcept {
            return registered_cols_;
        }
        void set_registered_cols(std::pmr::vector<components::table::column_definition_t> cols) {
            registered_cols_ = std::move(cols);
        }

    private:
        hash_t hash_impl() const override;
        std::string to_string_impl() const override;

        const alter_column_op op_;
        components::table::column_definition_t column_;
        core::columnname_t old_name_;
        core::columnname_t new_name_;
        core::columnname_t column_name_;
        char relkind_{components::catalog::relkind::regular};
        // unwritten form defaults to RESTRICT (PostgreSQL parity); see node_alter_table.hpp
        components::catalog::drop_behavior_t behavior_{components::catalog::drop_behavior_t::restrict_};
        components::catalog::oid_t attoid_{components::catalog::INVALID_OID};
        components::catalog::oid_t attrdef_oid_{components::catalog::INVALID_OID};
        bool computed_{false};
        std::pmr::vector<components::table::column_definition_t> registered_cols_;
    };

    using node_alter_column_ptr = boost::intrusive_ptr<node_alter_column_t>;
    node_alter_column_ptr make_node_alter_column(std::pmr::memory_resource* resource, alter_column_op op);

} // namespace components::logical_plan
