#pragma once

#include <components/catalog/catalog_oids.hpp>
#include <components/execution_context/graph_execution_context.hpp>
#include <components/session/session.hpp>
#include <components/table/row_version_manager.hpp>
#include <core/date/time_zone.hpp>

namespace components {

    // oid-only routing. cfn lives only at parser/wrapper-API
    // boundary; it is not a routing identity. The execution_context_t passed
    // through every disk/index actor call carries the resolved table_oid (or
    // INVALID_OID for ops that don't target a single table — bulk pg_catalog
    // commit batches, vacuum, register_udf, DDL operators that resolve their
    // own oid from the node).
    //
    // database_oid is populated by node_catalog_resolve_t (resolve_kind::database) /
    // operator_resolve_database_t. WAL routes by this oid — until
    // the database resolve fires, callers may still pass main_database
    // explicitly (operator_insert/delete/update do so today). INVALID_OID is
    // also tolerated and routed to main_database by manager_wal_replicate's
    // get_or_create_worker.
    struct execution_context_t {
        session::session_id_t session;
        table::transaction_data txn{0, 0};
        core::date::time_zone_t session_tz{};
        catalog::oid_t table_oid{catalog::INVALID_OID};
        catalog::oid_t database_oid{catalog::INVALID_OID};
        // When the transaction and the statement began, for a block whose conditions the storage evaluates.
        core::date::timestamptz_t transaction_time{};
        core::date::timestamptz_t statement_time{};
    };

    // What a message to a table's storage carries: the whole of the statement's session, transaction and settings.
    inline execution_context_t make_execution_context(const session::session_id_t& session,
                                                      const table::transaction_data& txn,
                                                      const graph_execution_context& settings,
                                                      catalog::oid_t table_oid = catalog::INVALID_OID) {
        return {.session = session,
                .txn = txn,
                .session_tz = settings.timezone_offset,
                .table_oid = table_oid,
                .transaction_time = settings.transaction_time,
                .statement_time = settings.statement_time};
    }

} // namespace components
