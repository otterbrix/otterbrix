#pragma once

#include <components/catalog/catalog_oids.hpp>
#include <components/table/column_definition.hpp>
#include <services/wal/record.hpp>
#include <services/wal/wal_reader.hpp>

#include <filesystem>
#include <memory>
#include <string>
#include <vector>

namespace services::disk {

    // What one user table's replay needs of the catalog, read while bootstrap is still single-threaded: once the
    // pools run, the system tables are read through transactions only. No statement runs before the recoveries end,
    // so none of this changes meanwhile.
    struct table_recovery_facts_t {
        components::catalog::oid_t table_oid{components::catalog::INVALID_OID};
        components::catalog::oid_t namespace_oid{components::catalog::INVALID_OID};
        // Where the table's file is, or is created when it was never written.
        std::filesystem::path otbx_path;
        // pg_class.relkind; '\0' when it could not be read, and relkind_refusal says why: a storage whose kind would
        // be a guess is not created.
        char relkind{'\0'};
        std::string relkind_refusal;
        // The live and dropped columns pg_attribute holds, in position order: the storage is reconciled with them.
        std::vector<components::table::column_definition_t> catalog_columns;
    };

    // One user table's committed records above its checkpoint floor, in wal id order, and the segments they lie in.
    struct table_recovery_t {
        table_recovery_facts_t facts;
        std::vector<wal::record_header_t> records;
        std::shared_ptr<const wal::segment_paths_t> segments;
    };

} // namespace services::disk
