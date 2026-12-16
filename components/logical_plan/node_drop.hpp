#pragma once

#include "node.hpp"

#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/results/ddl_result.hpp>

#include <string>

namespace components::logical_plan {

    enum class drop_target_kind : uint8_t
    {
        database,
        schema,
        collection,
        type,
        sequence,
        view,
        materialized_view,
        macro,
        index,
        // A pg_authid row; target().collection is the role's name (roles belong to no schema).
        role
    };

    // index_name_ is index-only: the index has its own pg_class row (DROP INDEX names both the table and the index).
    class node_drop_t final : public node_t {
    public:
        node_drop_t(std::pmr::memory_resource* resource, drop_target_kind kind);

        drop_target_kind kind() const noexcept { return kind_; }

        const core::indexname_t& index_name() const noexcept { return index_name_; }
        void set_index_name(core::indexname_t name) { index_name_ = std::move(name); }

        components::catalog::oid_t database_oid() const noexcept { return database_oid_; }
        void set_database_oid(components::catalog::oid_t oid) noexcept { database_oid_ = oid; }

        components::catalog::oid_t namespace_oid() const noexcept { return namespace_oid_; }
        void set_namespace_oid(components::catalog::oid_t oid) noexcept { namespace_oid_ = oid; }

        components::catalog::oid_t type_oid() const noexcept { return type_oid_; }
        void set_type_oid(components::catalog::oid_t oid) noexcept { type_oid_ = oid; }

        components::catalog::oid_t index_oid() const noexcept { return index_oid_; }
        void set_index_oid(components::catalog::oid_t oid) noexcept { index_oid_ = oid; }

        components::catalog::oid_t role_oid() const noexcept { return role_oid_; }
        void set_role_oid(components::catalog::oid_t oid) noexcept { role_oid_ = oid; }

        // Copied from DropStmt.behavior at the wrap_one choke-point every DROP arm passes; DROP DATABASE has no such
        // clause and is stamped cascade_ instead by its own transform.
        components::catalog::drop_behavior_t behavior() const noexcept { return behavior_; }
        void set_behavior(components::catalog::drop_behavior_t b) noexcept { behavior_ = b; }

        // DROP ... IF EXISTS (DropStmt / DropdbStmt missing_ok): the executor turns the refusal "its target does not
        // exist" — and only that one — into an empty success. The operators themselves always refuse a missing target.
        bool if_exists() const noexcept { return if_exists_; }
        void set_if_exists(bool v) noexcept { if_exists_ = v; }

    private:
        hash_t hash_impl() const override;
        std::string to_string_impl() const override;

        const drop_target_kind kind_;
        core::indexname_t index_name_;
        components::catalog::oid_t database_oid_{components::catalog::INVALID_OID};
        components::catalog::oid_t namespace_oid_{components::catalog::INVALID_OID};
        components::catalog::oid_t type_oid_{components::catalog::INVALID_OID};
        components::catalog::oid_t index_oid_{components::catalog::INVALID_OID};
        components::catalog::oid_t role_oid_{components::catalog::INVALID_OID};
        components::catalog::drop_behavior_t behavior_{components::catalog::drop_behavior_t::restrict_};
        bool if_exists_{false};
    };

    using node_drop_ptr = boost::intrusive_ptr<node_drop_t>;
    node_drop_ptr make_node_drop(std::pmr::memory_resource* resource, drop_target_kind kind);

} // namespace components::logical_plan
