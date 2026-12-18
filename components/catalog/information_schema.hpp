#pragma once

#include "catalog_oids.hpp"
#include "catalog_write.hpp"
#include "oid_batch.hpp"

#include <cstddef>
#include <memory_resource>
#include <string>
#include <string_view>
#include <vector>

namespace components::catalog {

    // The oids build_information_schema_writes takes from its batch.
    [[nodiscard]] std::size_t information_schema_oid_demand();

    // Each view's name and the offset of its own OID in a batch (system_views() order): main's view is
    // FIRST_INFORMATION_SCHEMA_OID + oid_offset.
    struct information_schema_view_t {
        std::string name;
        std::size_t oid_offset;
    };
    [[nodiscard]] std::vector<information_schema_view_t> information_schema_views();

    // The body `system_views()` builds for `view_name` in `database` (empty when there is no such view): what an
    // existing view's stored `pg_rewrite.ev_action` is compared with when a catalog is brought up to date.
    [[nodiscard]] std::string
    information_schema_view_body(const std::string& database, oid_t database_oid, std::string_view view_name);

    // The views of `database` (of oid `database_oid`) in its information_schema `namespace_oid`. main's also stand in
    // for a connection's database, which has none of its own: on a connection's place they show that database.
    [[nodiscard]] std::vector<catalog_write_t> build_information_schema_writes(std::pmr::memory_resource* resource,
                                                                               const std::string& database,
                                                                               oid_t database_oid,
                                                                               oid_t namespace_oid,
                                                                               oid_batch_t& oid_batch);

    // build_information_schema_writes for the views `include` flags (one per view, information_schema_views()
    // order). A view left out still takes its OIDs from the batch, so every view keeps the OID a full write
    // gives it.
    [[nodiscard]] core::result_wrapper_t<std::vector<catalog_write_t>>
    build_information_schema_writes(std::pmr::memory_resource* resource,
                                    const std::string& database,
                                    oid_t database_oid,
                                    oid_t namespace_oid,
                                    oid_batch_t& oid_batch,
                                    const std::vector<bool>& include);

    // pg_catalog's PostgreSQL compatibility views: pg_tables, pg_views, pg_matviews (what PostgreSQL clients list tables from).
    struct pg_catalog_view_t {
        std::string name;
        std::size_t oid_offset;
    };
    [[nodiscard]] std::size_t pg_catalog_view_oid_demand();
    [[nodiscard]] std::vector<pg_catalog_view_t> pg_catalog_views();
    // The oid of the pg_catalog view `name`; INVALID_OID when there is none.
    [[nodiscard]] oid_t pg_catalog_view_oid(std::string_view name);

    // A pg_catalog view standing in for the system table that stores its rows (pg_class for pg_class_store): clients
    // see one relation, of the view's name and columns and the store's oid; the view's own catalog rows are not shown.
    struct catalog_stand_in_t {
        std::string name;
        oid_t view_oid;
        oid_t store_oid;
    };
    [[nodiscard]] const std::vector<catalog_stand_in_t>& catalog_stand_ins();
    [[nodiscard]] core::result_wrapper_t<std::vector<catalog_write_t>>
    build_pg_catalog_views_writes(std::pmr::memory_resource* resource,
                                  oid_t namespace_oid,
                                  oid_batch_t& oid_batch,
                                  const std::vector<bool>& include);

} // namespace components::catalog
