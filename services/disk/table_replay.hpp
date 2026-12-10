#pragma once

#include <components/catalog/catalog_oids.hpp>
#include <components/log/log.hpp>
#include <components/table/column_definition.hpp>
#include <core/result_wrapper.hpp>
#include <services/wal/record.hpp>

#include <cstdint>
#include <map>
#include <memory_resource>
#include <vector>

namespace services::disk {

    struct collection_storage_entry_t;

    // Where replay finds the storage of the table it re-applies.
    class replay_storage_source_t {
    public:
        virtual ~replay_storage_source_t() = default;
        // The table's entry; null while the owning agent holds none.
        virtual collection_storage_entry_t* entry() = 0;
        // Loads the table's file when there is one and it is not loaded yet; refuses when it does not load.
        virtual core::error_t load() = 0;
        // Creates the storage of a table whose file was never written, from these columns; refuses when it cannot.
        virtual core::error_t create(std::vector<components::table::column_definition_t> columns) = 0;
    };

    // One table's committed WAL records, re-applied in wal id order without being journalled again. A table whose
    // storage can neither be loaded nor created is refused: the rest of its records are not replayed.
    class table_replay_t {
    public:
        table_replay_t(std::pmr::memory_resource* resource,
                       log_t& log,
                       components::catalog::oid_t table_oid,
                       replay_storage_source_t& source);

        void apply(wal::record_t& record);
        // Stamps the deletes still waiting for their transaction's commit id.
        void finish();

    private:
        enum class storage_state_t : std::uint8_t
        {
            existed,
            created,
            refused
        };

        // A row-carrying record needs its table's storage: loaded from its file, or created from the record's own
        // column types when the file was never written.
        storage_state_t ensure_storage(const wal::record_t& record);
        void load_if_missing();
        void apply_insert(wal::record_t& record);
        void apply_add_column(wal::record_t& record);
        void apply_delete(wal::record_t& record);
        void apply_update(wal::record_t& record);
        void commit_appended(uint64_t commit_id, int64_t row_start, uint64_t count);
        void commit_delete_group(uint64_t txn_id, uint64_t commit_id);
        // A transaction's deletes are stamped together, once a later record of the table names another commit id.
        void flush_delete_commit(uint64_t txn_id, uint64_t commit_id);

        std::pmr::memory_resource* resource_;
        log_t& log_;
        components::catalog::oid_t table_oid_;
        replay_storage_source_t& source_;
        std::pmr::map<uint64_t, uint64_t> pending_delete_commits_;
        bool refused_{false};
    };

} // namespace services::disk
