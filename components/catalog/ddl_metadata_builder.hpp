#pragma once

#include "catalog_codes.hpp"
#include "catalog_oids.hpp"
#include "catalog_write.hpp"
#include "oid_batch.hpp"
#include "system_table_schemas.hpp"
#include "view_binding.hpp"

#include <components/base/collection_full_name.hpp>
#include <components/table/column_definition.hpp>
#include <components/vector/data_chunk.hpp>

#include <core/result_wrapper.hpp>

#include <cstdint>
#include <memory_resource>
#include <span>
#include <string>
#include <vector>

namespace components::catalog {

    // oid_batch needs >= 1+N OIDs (table + one attoid per column) and one more per column whose DEFAULT is a pg_attrdef
    // row (stores_attrdef); `columns` is mutated in place to mint each new attoid, which physical storage and .otbx
    // serialization rely on downstream.
    std::vector<catalog_write_t> build_create_table_writes(std::pmr::memory_resource* resource,
                                                           const std::string& dbname,
                                                           const std::string& relname,
                                                           std::vector<table::column_definition_t>& columns,
                                                           oid_t namespace_oid,
                                                           oid_batch_t& oid_batch,
                                                           char relkind = relkind::regular);

    // A schema of the database `database_oid`: its pg_namespace row and its pg_depend 'n' edge to the database.
    std::vector<catalog_write_t> build_create_namespace_writes(std::pmr::memory_resource* resource,
                                                               const std::string& name,
                                                               oid_t namespace_oid,
                                                               oid_t database_oid);

    // A database's pg_database row. `connection` is the host's connection the database is a database of, empty for a
    // database otterbrix stores; a local one also gets its schema public (PostgreSQL 18 creates every database with
    // one) and its information_schema (one per database, as in PostgreSQL and Trino) from the caller.
    std::vector<catalog_write_t> build_create_database_writes(std::pmr::memory_resource* resource,
                                                              const std::string& name,
                                                              const std::string& connection,
                                                              oid_t database_oid);

    std::vector<catalog_write_t> build_create_sequence_writes(std::pmr::memory_resource* resource,
                                                              const std::string& name,
                                                              oid_t namespace_oid,
                                                              oid_t seq_oid,
                                                              std::int64_t start,
                                                              std::int64_t increment,
                                                              std::int64_t min_value,
                                                              std::int64_t max_value,
                                                              bool cycle);

    // The view's pg_rewrite row alone (rule `rule_oid` of `view_oid`): a body refresh rewrites this row, keeping
    // the view's OID, columns and bindings.
    [[nodiscard]] catalog_write_t build_view_rewrite_row(std::pmr::memory_resource* resource,
                                                         oid_t rule_oid,
                                                         const std::string& name,
                                                         oid_t view_oid,
                                                         char relkind,
                                                         const std::string& body_sql);

    // The view's pg_class row. OR REPLACE keeps the old one, so what depends on the view stays. `relkind` is
    // relkind::view or relkind::materialized_view.
    catalog_write_t build_view_class_row(std::pmr::memory_resource* resource,
                                         oid_t view_oid,
                                         const std::string& name,
                                         oid_t namespace_oid,
                                         char relkind,
                                         oid_t reltype);

    // A relation's row type (typtype 'c', typrelid the relation, named as it) and its array type "_name", each
    // part of what it belongs to ('i' in pg_depend). build_create_table_writes writes a table's itself.
    std::vector<catalog_write_t> build_row_type_writes(std::pmr::memory_resource* resource,
                                                       const std::string& relname,
                                                       oid_t namespace_oid,
                                                       oid_t rel_oid,
                                                       oid_t row_type_oid,
                                                       oid_t array_type_oid);

    // Everything of a view but its pg_class row: one pg_attribute row per output column (attoids minted from
    // `oid_batch` and stamped back), pg_depend: view -> namespace and one 'n' edge per dependency, pg_rewrite (the
    // text, ev_type = `relkind`), one pg_rewrite_ref row per binding.
    std::vector<catalog_write_t> build_view_body_writes(std::pmr::memory_resource* resource,
                                                        oid_t view_oid,
                                                        std::span<table::column_definition_t> columns,
                                                        std::span<const view_binding_t> bindings,
                                                        std::span<const view_dependency_t> dependencies,
                                                        oid_t namespace_oid,
                                                        oid_t rule_oid,
                                                        const std::string& name,
                                                        const std::string& body_sql,
                                                        char relkind,
                                                        oid_batch_t& oid_batch);

    // pg_class relkind='F' (not 'm', which is reserved for materialized_view) + pg_depend(macro->ns 'n').
    std::vector<catalog_write_t> build_create_macro_writes(std::pmr::memory_resource* resource,
                                                           const std::string& name,
                                                           oid_t namespace_oid,
                                                           oid_t macro_oid,
                                                           oid_t rule_oid,
                                                           const std::string& body_sql);

    // indtype (catalog_codes.hpp) must never be 0; refuses rather than silently hiding a dropped
    // pg_depend edge behind an INVALID_OID in column_attoids.
    core::result_wrapper_t<std::vector<catalog_write_t>>
    build_create_index_writes(std::pmr::memory_resource* resource,
                              const std::string& index_name,
                              oid_t namespace_oid,
                              oid_t table_oid,
                              oid_t index_oid,
                              const std::vector<oid_t>& column_attoids,
                              char indtype);

    // A role's attributes as pg_authid keeps them (PostgreSQL 18 CREATE ROLE defaults).
    struct role_attributes_t {
        bool superuser{false};
        bool inherit{true};
        bool create_role{false};
        bool create_db{false};
        bool can_login{false};
        bool replication{false};
        bool bypass_rls{false};
        std::int32_t connection_limit{-1};
    };

    // One pg_authid row, as bootstrap seeds its role and CREATE ROLE writes one. INVALID_OID leaves the oid NULL: the
    // statement's oid round assigns it (a catalog write).
    vector::data_chunk_t make_pg_authid_row(std::pmr::memory_resource* resource,
                                            oid_t role_oid,
                                            std::string_view role_name,
                                            const role_attributes_t& attributes);

    // One pg_type row, as bootstrap seeds a built-in and CREATE TYPE writes a user type.
    vector::data_chunk_t make_pg_type_row(std::pmr::memory_resource* resource,
                                          oid_t type_oid,
                                          std::string_view type_name,
                                          oid_t namespace_oid,
                                          std::string_view type_spec,
                                          const pg_type_attributes_t& attributes);

    // `type` is an ENUM or a STRUCT; a STRUCT's pg_class row is `typrelid`. Writes its array type "_name" too, and an
    // ENUM's pg_enum rows, one per label in `enum_label_oids` (empty for a STRUCT).
    std::vector<catalog_write_t> build_create_type_writes(std::pmr::memory_resource* resource,
                                                          const std::string& type_name,
                                                          oid_t namespace_oid,
                                                          oid_t type_oid,
                                                          const types::complex_logical_type& type,
                                                          oid_t typrelid,
                                                          oid_t array_type_oid,
                                                          std::span<const oid_t> enum_label_oids);

    std::vector<catalog_write_t> build_create_function_writes(std::pmr::memory_resource* resource,
                                                              const std::string& function_name,
                                                              oid_t namespace_oid,
                                                              oid_t fn_oid,
                                                              std::int32_t pronargs,
                                                              std::int64_t prouid,
                                                              const std::string& proargmatchers,
                                                              const std::string& prorettype);

    // One pg_cast row; castfunc is 0, a cast function has no pg_proc row.
    vector::data_chunk_t make_pg_cast_row(std::pmr::memory_resource* resource,
                                          oid_t cast_oid,
                                          oid_t source_type_oid,
                                          oid_t target_type_oid,
                                          char castcontext,
                                          char castmethod);

    // pg_depend 'n' edges anchor the cast to castsource/casttarget so a DROP TYPE cascades to it.
    std::vector<catalog_write_t> build_create_cast_writes(std::pmr::memory_resource* resource,
                                                          oid_t cast_oid,
                                                          oid_t source_type_oid,
                                                          oid_t target_type_oid,
                                                          char castcontext,
                                                          char castmethod);

    // deptype separates conkey ('i', dies with the column) from confkey ('n', lives in another table).
    // Refuses an INVALID_OID in fk/ref_column_attoids; EMPTY stays legal (test_declared_key_conkey_loss.cpp).
    [[nodiscard]] core::result_wrapper_t<std::vector<catalog_write_t>>
    build_create_constraint_writes(std::pmr::memory_resource* resource,
                                   const std::string& constraint_name,
                                   oid_t table_oid,
                                   oid_t constraint_oid,
                                   char contype,
                                   oid_t ref_table_oid,
                                   const std::vector<oid_t>& fk_column_attoids,
                                   const std::vector<oid_t>& ref_column_attoids,
                                   char fk_matchtype,
                                   char fk_del_action,
                                   char fk_upd_action,
                                   const std::string& check_expr);

    // added_at_commit_id=0 means always-visible; ALTER DROP COLUMN tombstones the row
    // (is_dropped=true) instead of deleting it. A rewrite carries `type` from the row it replaces
    // (pg_attribute_type_in).
    vector::data_chunk_t build_pg_attribute_row(std::pmr::memory_resource* resource,
                                                oid_t attoid,
                                                oid_t table_oid,
                                                const std::string& name,
                                                const pg_attribute_type_t& type,
                                                std::int32_t attnum,
                                                bool not_null,
                                                bool has_default,
                                                bool is_dropped,
                                                const std::string& typspec,
                                                std::int64_t added_at_commit_id = 0,
                                                std::int64_t dropped_at_commit_id = 0);

    // A column's DEFAULT: its pg_attrdef row and the row's pg_depend 'a' edges, to the column (DROP COLUMN takes it)
    // and to the table (DROP TABLE takes it).
    std::vector<catalog_write_t> build_attrdef_writes(std::pmr::memory_resource* resource,
                                                      oid_t attrdef_oid,
                                                      oid_t table_oid,
                                                      oid_t attoid,
                                                      std::int32_t attnum,
                                                      const std::string& adbin);

    vector::data_chunk_t build_pg_index_row(std::pmr::memory_resource* resource,
                                            oid_t index_oid,
                                            oid_t indrelid,
                                            const std::string& indkey,
                                            bool indisvalid,
                                            char indtype);

    // Schema: [relid, attoid, attname, atttypid, atttypspec, attversion, attrefcount]; atttypspec
    // defaults to "".
    vector::data_chunk_t build_pg_computed_column_row(std::pmr::memory_resource* resource,
                                                      oid_t table_oid,
                                                      oid_t attoid,
                                                      const std::string& attname,
                                                      oid_t atttypid,
                                                      std::int64_t attversion,
                                                      std::int64_t attrefcount,
                                                      const std::string& atttypspec = std::string{});

    // Schema: [classid, objid, refclassid, refobjid, deptype ('n'/'a'/'i'/'p')].
    vector::data_chunk_t build_pg_depend_row(std::pmr::memory_resource* resource,
                                             oid_t classid,
                                             oid_t objid,
                                             oid_t refclassid,
                                             oid_t refobjid,
                                             char deptype);

} // namespace components::catalog