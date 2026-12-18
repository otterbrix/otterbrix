#pragma once

#include "agent_disk.hpp"
#include "disk_contract.hpp"
#include "oid_free_set.hpp"
#include "table_recovery.hpp"
#include <actor-zeta/actor/basic_actor.hpp>
#include <actor-zeta/actor/dispatch.hpp>
#include <actor-zeta/actor/dispatch_traits.hpp>
#include <actor-zeta/actor/implements.hpp>
#include <actor-zeta/detail/behavior_t.hpp>
#include <actor-zeta/detail/future.hpp>
#include <actor-zeta/detail/queue/enqueue_result.hpp>
#include <actor-zeta/mailbox/make_message.hpp>
#include <actor-zeta/mailbox/message.hpp>
#include <atomic>
#include <boost/lockfree/queue.hpp>
#include <chrono>
#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/dependency_walker.hpp>
#include <components/catalog/results/ddl_result.hpp>
#include <components/catalog/results/resolve_result.hpp>
#include <components/catalog/session_catalog.hpp>
#include <components/catalog/settings.hpp>
#include <components/configuration/configuration.hpp>
#include <components/context/execution_context.hpp>
#include <components/context/pg_catalog_swap.hpp>
#include <components/log/log.hpp>
#include <components/logical_plan/node_create_index.hpp>
#include <components/physical_plan/operators/operator_write_data.hpp>
#include <components/storage/storage.hpp>
#include <components/storage/table_storage_adapter.hpp>
#include <components/table/data_table.hpp>
#include <components/table/storage/buffer_pool.hpp>
#include <components/table/storage/metadata_manager.hpp>
#include <components/table/storage/metadata_reader.hpp>
#include <components/table/storage/metadata_writer.hpp>
#include <components/table/storage/single_file_block_manager.hpp>
#include <components/table/storage/standard_buffer_manager.hpp>
#include <components/vector/data_chunk.hpp>
#include <condition_variable>
#include <core/executor.hpp>
#include <limits>
#include <list>
#include <mutex>
#include <optional>
#include <services/bootstrap_token.hpp>
#include <services/loop_thread.hpp>
#include <services/wal/base.hpp>
#include <set>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace services::disk {

    using session_id_t = components::session::session_id_t;

#ifdef DEV_MODE
    // The takes the disk holds now: storage_offer keeps one until its storage_release_block.
    uint64_t disk_held_takes() noexcept;
#endif

    /// Owns a table's data_table_t and the storage stack behind its table.otbx.
    class table_storage_t {
    public:
        /// Create new table.otbx
        table_storage_t(std::pmr::memory_resource* resource,
                        std::vector<components::table::column_definition_t> columns,
                        const std::filesystem::path& otbx_path);
        table_storage_t(std::pmr::memory_resource* resource,
                        std::vector<components::table::column_definition_t> columns,
                        const std::filesystem::path& otbx_path,
                        components::table::storage::sync_mode_t sync_mode);

        /// Load existing table.otbx; `catalog_columns` overlay is required unless `allow_schemaless`.
        table_storage_t(std::pmr::memory_resource* resource,
                        const std::filesystem::path& otbx_path,
                        std::vector<components::table::column_definition_t> catalog_columns,
                        bool allow_schemaless = false);

        components::table::data_table_t& table() { return *table_; }
        // The file's blocks, free ones included, as PostgreSQL counts a relation's pages.
        uint64_t allocated_bytes() const;
        const components::table::data_table_t& table() const { return *table_; }

        /// Refuses a `.wal_id` sidecar that claims a checkpoint over a never-checkpointed file.
        [[nodiscard]] bool never_checkpointed() const noexcept { return never_checkpointed_; }

        bool construction_failed() const noexcept { return construction_error_.contains_error(); }
        [[nodiscard]] const core::error_t& construction_error() const noexcept { return construction_error_; }

        /// Sticky by design, never clears: write_header then refuses to commit forever.
        [[nodiscard]] bool storage_degraded() const noexcept;

        /// Unlike storage_degraded(), does not latch — a transient error must stay retryable.
        [[nodiscard]] bool last_checkpoint_failed() const noexcept { return last_checkpoint_failed_; }

        /// A .otbx carries no version metadata: checkpointing over a stamp above `watermark` resurrects the row.
        [[nodiscard]] bool has_versions_above(uint64_t watermark) const;

        /// Ends a file created with sync_mode_t::deferred: one fsync makes everything written so far durable.
        [[nodiscard]] core::result_wrapper_t<bool> make_durable();

        /// W-TORN: fsyncs data then header; out_of_memory / unimplemented_yet (unfolded overlay) / true.
        [[nodiscard]] core::result_wrapper_t<bool> checkpoint();
        /// Same as checkpoint(), plus rolls prev_checkpoint_wal_id_ forward before storing new_wal_id.
        [[nodiscard]] core::result_wrapper_t<bool> checkpoint(wal::id_t new_wal_id);

        /// True when this round has physical work to do; false still advances the wal-id chain + sidecar.
        /// An empty round took 205.7 ms against 124.4 ms for one that wrote (100 tables x 100 rows).
        [[nodiscard]] bool needs_checkpoint() const noexcept;

        /// Same effect as checkpoint(wal::id_t), minus the write — wal-id bookkeeping only.
        void advance_wal_id_without_rewrite(wal::id_t new_wal_id) noexcept;

        /// W-TORN: latest committed wal_id (0 = never checkpointed); valid only if checkpoint_wal_id_known().
        wal::id_t checkpoint_wal_id() const noexcept { return checkpoint_wal_id_; }
        /// Seeds checkpoint_wal_id_ from the sidecar on load, before WAL replay decides what to skip.
        void set_checkpoint_wal_id(wal::id_t v) noexcept {
            checkpoint_wal_id_ = v;
            checkpoint_wal_id_known_ = true;
            sidecar_current_ = true;
        }

        /// A third state 0 can't carry: unreadable must NOT report 0, or replay re-applies absorbed records.
        [[nodiscard]] bool checkpoint_wal_id_known() const noexcept { return checkpoint_wal_id_known_; }
        void set_checkpoint_wal_id_unreadable() noexcept {
            checkpoint_wal_id_ = wal::id_t{0};
            checkpoint_wal_id_known_ = false;
            sidecar_current_ = false;
        }
        /// The `.wal_id` sidecar on disk holds checkpoint_wal_id() (an absent one reads as 0).
        [[nodiscard]] bool sidecar_holds_checkpoint_wal_id() const noexcept {
            return checkpoint_wal_id_known_ && sidecar_current_;
        }
        void mark_sidecar_published() noexcept { sidecar_current_ = true; }
        /// W-TORN: previous checkpoint wal_id (0 before first overwrite); used for min(prev) WAL truncation.
        wal::id_t prev_checkpoint_wal_id() const noexcept { return prev_checkpoint_wal_id_; }

        /// Rebuilds table_, invalidating old references; kept for tests/WAL-replay, not SQL ALTER TABLE ADD COLUMN.
        void add_column(components::table::column_definition_t& col);

        /// Rebuilds without col and releases the column's own blocks (a block a surviving column packs into is
        /// still registered and waits for that handle, single_file_block_manager_t::freed_while_held_).
        /// false: no such column; io_error: the append packer could not be sealed, table_ is untouched.
        [[nodiscard]] core::result_wrapper_t<bool> drop_column(const std::string& attname);

        /// Storage half of ALTER TABLE RENAME COLUMN: in-memory only until the next checkpoint (a
        /// crash reloads the OLD name); closed by comparing attoid, not name, in reconcile_storage_with_catalog_sync.
        [[nodiscard]] core::result_wrapper_t<bool> rename_column(const std::string& old_attname,
                                                                 const std::string& new_attname);

    private:
        core::filesystem::local_file_system_t fs_;
        components::table::storage::buffer_pool_t buffer_pool_;
        components::table::storage::standard_buffer_manager_t buffer_manager_;
        std::unique_ptr<components::table::storage::block_manager_t> block_manager_;
        std::unique_ptr<components::table::data_table_t> table_;
        wal::id_t checkpoint_wal_id_{0};
        bool checkpoint_wal_id_known_{true};
        bool sidecar_current_{true};
        wal::id_t prev_checkpoint_wal_id_{0};
        bool last_checkpoint_failed_{false};
        core::error_t construction_error_{core::error_t::no_error()};
        bool never_checkpointed_{false};
#ifdef DEV_MODE
        // DEV_MODE safety net: fingerprint of the durable root, checked whenever needs_checkpoint() answers false.
        struct clean_fingerprint_t {
            uint64_t total_rows = 0;
            uint64_t committed_rows = 0;
            uint64_t column_count = 0;
        };
        clean_fingerprint_t clean_fingerprint_{};
        void capture_clean_fingerprint() noexcept;
#endif
    };

    // Namespace-scope (not nested) so agent_disk_t can own a map of these; ownership moves only by unique_ptr.
    struct collection_storage_entry_t {
        table_storage_t table_storage;
        std::unique_ptr<components::storage::storage_t> storage;
        std::filesystem::path otbx_path;
        bool is_computed = false;

        /// Create new table.otbx; `is_computed_create` is explicit rather than inferred (WAL-replay would misfile it).
        collection_storage_entry_t(std::pmr::memory_resource* resource,
                                   std::vector<components::table::column_definition_t> columns,
                                   const std::filesystem::path& otbx_path_in,
                                   bool is_computed_create);
        collection_storage_entry_t(std::pmr::memory_resource* resource,
                                   std::vector<components::table::column_definition_t> columns,
                                   const std::filesystem::path& otbx_path_in,
                                   bool is_computed_create,
                                   components::table::storage::sync_mode_t sync_mode);

        /// Load existing table.otbx; `catalog_columns` overlays a never-checkpointed schema, ignored otherwise.
        collection_storage_entry_t(std::pmr::memory_resource* resource,
                                   const std::filesystem::path& otbx_path_in,
                                   std::vector<components::table::column_definition_t> catalog_columns,
                                   bool is_computed_load = false);

        /// Recreates the storage adapter too — its data_table_t& would dangle after the rebuild.
        void add_column(components::table::column_definition_t& col, std::pmr::memory_resource* res) {
            table_storage.add_column(col);
            storage = std::make_unique<components::storage::table_storage_adapter_t>(table_storage.table(), res);
        }

        /// Recreates the storage adapter too, for the same reason.
        [[nodiscard]] core::result_wrapper_t<bool> drop_column(const std::string& attname,
                                                               std::pmr::memory_resource* res) {
            auto dropped = table_storage.drop_column(attname);
            if (dropped.has_error() || !dropped.value()) {
                return dropped;
            }
            storage = std::make_unique<components::storage::table_storage_adapter_t>(table_storage.table(), res);
            return true;
        }

        /// Unlike drop_column, does NOT recreate the adapter — a rename mutates table_ in place.
        [[nodiscard]] core::result_wrapper_t<bool> rename_column(const std::string& old_attname,
                                                                 const std::string& new_attname) {
            return table_storage.rename_column(old_attname, new_attname);
        }

        // A column the catalog names and the file does not, and a NOT NULL the catalog holds and the file does not
        void adopt_catalog_columns(const std::vector<components::table::column_definition_t>& catalog_columns,
                                   std::pmr::memory_resource* res) {
            for (const auto& def : catalog_columns) {
                if (def.attoid() == components::catalog::INVALID_OID) {
                    continue;
                }
                bool in_storage = false;
                const auto& columns = table_storage.table().columns();
                for (uint64_t position = 0; position < columns.size(); ++position) {
                    const auto& column = columns[position];
                    if (column.attoid() == def.attoid() || column.name() == def.name()) {
                        in_storage = true;
                        if (def.is_not_null()) {
                            table_storage.table().adopt_column_not_null(position);
                        }
                        break;
                    }
                }
                if (!in_storage) {
                    auto column = def;
                    add_column(column, res);
                }
            }
        }
    };

    // A journalled change applied to one table: by WAL replay, and by the agent's catalog handlers right after they
    // journal it. A null `entry` is "no storage on the owning agent" — an empty request still succeeds.
    // The first row the append took; an empty chunk is the no-op 0.
    [[nodiscard]] core::result_wrapper_t<uint64_t>
    apply_journalled_append(std::pmr::memory_resource* resource,
                            collection_storage_entry_t* entry,
                            components::catalog::oid_t table_oid,
                            const std::pmr::vector<components::catalog::oid_t>& attoids,
                            components::vector::data_chunk_t& data,
                            components::table::transaction_data txn);
    [[nodiscard]] core::error_t apply_journalled_delete(std::pmr::memory_resource* resource,
                                                        collection_storage_entry_t* entry,
                                                        components::catalog::oid_t table_oid,
                                                        const std::pmr::vector<int64_t>& row_ids,
                                                        uint64_t count,
                                                        const components::table::transaction_data& txn);
    [[nodiscard]] core::result_wrapper_t<components::storage::appended_range_t>
    apply_journalled_update(std::pmr::memory_resource* resource,
                            collection_storage_entry_t* entry,
                            components::catalog::oid_t table_oid,
                            const std::pmr::vector<int64_t>& row_ids,
                            const std::pmr::vector<components::catalog::oid_t>& attoids,
                            components::vector::data_chunk_t& new_data,
                            components::table::transaction_data txn);
    [[nodiscard]] core::error_t
    apply_journalled_add_columns(std::pmr::memory_resource* resource,
                                 collection_storage_entry_t* entry,
                                 components::catalog::oid_t table_oid,
                                 const std::pmr::vector<components::catalog::oid_t>& attoids,
                                 const components::vector::data_chunk_t& schema_chunk,
                                 uint64_t first_position);

    // One pg_class row as the bootstrap reads it; a dropped table's tombstone too.
    struct pg_class_row_t {
        components::catalog::oid_t namespace_oid{components::catalog::INVALID_OID};
        // '\0' when the row holds no relkind of one character.
        char relkind{'\0'};
        bool alive{false};
    };

    // pg_class read once, for the bootstrap steps between two changes of it: every row committed, alive or dropped,
    // and the schemas of the databases a host's connection serves.
    struct pg_class_view_t {
        explicit pg_class_view_t(std::pmr::memory_resource* resource);

        // INVALID_OID / '\0' / false when pg_class holds no alive row for `oid`; a dropped table's row is in `rows`.
        [[nodiscard]] components::catalog::oid_t namespace_of(components::catalog::oid_t oid) const;
        [[nodiscard]] char relkind_of(components::catalog::oid_t oid) const;
        [[nodiscard]] bool alive(components::catalog::oid_t oid) const;
        // The alive user tables whose rows a storage here keeps: regular tables and materialized views outside the
        // schemas a host serves. Ascending.
        [[nodiscard]] std::pmr::vector<components::catalog::oid_t> live_user_tables() const;

        std::pmr::unordered_map<components::catalog::oid_t, pg_class_row_t> rows;
        // A host's table keeps its rows on the backend, never in a storage here.
        std::pmr::unordered_set<components::catalog::oid_t> remote_namespaces;
    };

    struct dropped_storage_entry_t {
        components::catalog::oid_t oid;
        uint64_t dropped_at_commit_id;
        std::filesystem::path path;
        std::pmr::vector<std::filesystem::path> sidecar_paths;
    };

    // The identity (attoid) and drop stamp of every column that has none, from the catalog's column at its position.
    void adopt_catalog_identities(std::vector<components::table::column_definition_t>& columns,
                                  const std::vector<components::table::column_definition_t>& catalog_columns);
    // A refused create must not leave the zero-byte stump FILE_CREATE_NEW makes on a failed write.
    void remove_create_stump(const std::filesystem::path& otbx_path, bool existed_before);

    // <root>/<namespace oid>/<table oid>/table.otbx
    [[nodiscard]] std::filesystem::path table_otbx_path(const std::filesystem::path& root,
                                                        components::catalog::oid_t namespace_oid,
                                                        components::catalog::oid_t table_oid);

    // The checkpoint floor the `.wal_id` sidecar next to `otbx_path` records: 0 when there is none, an error when it
    // cannot be examined or holds no wal id (an unknown floor, not "never checkpointed").
    [[nodiscard]] core::result_wrapper_t<wal::id_t> read_checkpoint_sidecar(const std::filesystem::path& otbx_path,
                                                                            std::pmr::memory_resource* resource);

    // A column drop, NOT NULL, identity or rename the catalog holds and a crash kept out of the storage, re-derived
    // from the catalog's columns; a storage whose columns disagree with them is left as it loaded, and logged.
    void reconcile_storage_entry(log_t& log,
                                 components::catalog::oid_t oid,
                                 collection_storage_entry_t* entry,
                                 const std::vector<components::table::column_definition_t>* catalog_columns);

    // Only `.wal_id` and its staging `.wal_id.tmp` are valid; any other name is data_corruption.
    [[nodiscard]] core::error_t verify_otbx_sidecars(const std::filesystem::path& otbx_path,
                                                     std::pmr::memory_resource* resource);

    struct pg_index_row_t {
        components::catalog::oid_t oid;
        components::catalog::oid_t table_oid;
        components::logical_plan::index_type type;
        components::logical_plan::keys_base_storage_t keys;
        std::uint64_t ready_since;

        explicit pg_index_row_t(std::pmr::memory_resource* resource)
            : oid(components::catalog::INVALID_OID)
            , table_oid(components::catalog::INVALID_OID)
            , type(components::logical_plan::index_type::no_valid)
            , keys(resource)
            , ready_since(0) {}
    };

    class manager_disk_t final : public actor_zeta::actor::actor_mixin<manager_disk_t> {
    public:
        template<typename T>
        using unique_future = actor_zeta::unique_future<T>;

        struct in_flight_entry_t {
            actor_zeta::mailbox::message_ptr pending_msg{};
            actor_zeta::behavior_t behavior{};
        };

        manager_disk_t(std::pmr::memory_resource*,
                       actor_zeta::scheduler_raw scheduler,
                       actor_zeta::scheduler_raw scheduler_disk,
                       configuration::config_disk config,
                       log_t& log,
                       configuration::pump_intervals_t pump);
        ~manager_disk_t();
        // Joins the loop thread and keeps its suspended coroutines: a neighbour's loop must not
        // resume against them while they are torn down. Idempotent; the destructor calls it too.
        void stop_loop() noexcept;

        class bootstrap_t;

        [[nodiscard]] const core::error_t& construction_error() const noexcept { return construction_error_; }

        // Directory oid every SYSTEM table's `.otbx` sits under — a fixed convention, not a resolved namespace.
        static constexpr components::catalog::oid_t system_dir_oid() noexcept {
            return components::catalog::well_known_oid::main_database;
        }

        unique_future<core::result_wrapper_t<std::pmr::vector<resolve_function_result_t>>>
        resolve_function_by_name(execution_context_t ctx, std::string name);

        // Bookkeeping lookup, not query-time cast resolution (that's cast_registry_); admin path only.
        unique_future<core::result_wrapper_t<components::catalog::oid_t>>
        find_cast_oid(execution_context_t ctx,
                      components::catalog::oid_t source_oid,
                      components::catalog::oid_t target_oid);

        unique_future<core::result_wrapper_t<std::vector<components::catalog::oid_t>>>
        allocate_oids_batch(components::table::transaction_data txn, std::size_t count);

        unique_future<core::result_wrapper_t<components::pg_catalog_append_range_t>>
        append_pg_catalog_row(execution_context_t ctx,
                              components::catalog::oid_t table_oid,
                              components::vector::data_chunk_t row);

        unique_future<core::result_wrapper_t<std::uint64_t>>
        delete_pg_catalog_rows(execution_context_t ctx,
                               components::catalog::oid_t table_oid,
                               std::int64_t oid_col_idx,
                               components::catalog::oid_t target_oid);

        unique_future<core::result_wrapper_t<std::pmr::vector<std::uint64_t>>>
        delete_pg_catalog_rows_many(execution_context_t ctx, std::pmr::vector<pg_catalog_delete_spec_t> specs);

        // Stamps backfilled pg_attribute rows once commit_id is known. Runs ABOVE the WAL commit marker
        unique_future<components::pg_attribute_backfill_result_t>
        update_pg_attribute_commit_id_fields(execution_context_t ctx,
                                             std::pmr::vector<components::pg_attribute_commit_id_backfill_t> backfills,
                                             std::uint64_t commit_id);

        unique_future<core::result_wrapper_t<std::pmr::vector<std::pmr::vector<std::int64_t>>>>
        scan_by_keys(execution_context_t ctx,
                     components::catalog::oid_t table_oid,
                     std::pmr::vector<std::string> key_col_names,
                     components::vector::data_chunk_t keys);

        // Columnar row-data scan: every row matching any key tuple in `keys`; `keys` stays columnar to avoid a
        // row-major crossing.
        unique_future<core::result_wrapper_t<std::pmr::vector<components::vector::data_chunk_t>>>
        read_chunks_by_key(execution_context_t ctx,
                           components::catalog::oid_t table_oid,
                           std::pmr::vector<std::uint64_t> key_col_indices,
                           components::vector::data_chunk_t keys,
                           std::pmr::vector<std::uint64_t> projected_cols);

        // Every row of a catalog table the transaction sees, for a catalog read no key narrows.
        unique_future<core::result_wrapper_t<std::pmr::vector<components::vector::data_chunk_t>>>
        read_catalog_table(execution_context_t ctx,
                           components::catalog::oid_t table_oid,
                           std::vector<std::size_t> projected_cols);

        unique_future<core::result_wrapper_t<std::pmr::vector<std::pmr::vector<components::vector::data_chunk_t>>>>
        read_chunks_by_keys(execution_context_t ctx,
                            components::catalog::oid_t table_oid,
                            std::pmr::vector<std::uint64_t> key_col_indices,
                            std::pmr::vector<components::vector::data_chunk_t> keys,
                            std::pmr::vector<std::uint64_t> projected_cols);

        // Drops every relkind='g' column not in `live_attnames` — subtractive, unlike drop_storage_column.
        // The count of columns dropped, or the io_error of a drop the storage refused.
        unique_future<core::result_wrapper_t<std::uint64_t>>
        compact_relkind_g_storage(execution_context_t ctx,
                                  components::catalog::oid_t table_oid,
                                  std::set<std::string> live_attnames);

        unique_future<core::result_wrapper_t<ddl_reply_t>>
        add_storage_column(execution_context_t ctx,
                           components::catalog::oid_t table_oid,
                           components::table::column_definition_t column);

        unique_future<core::result_wrapper_t<ddl_reply_t>> stamp_column_dropped(execution_context_t ctx,
                                                                                components::catalog::oid_t table_oid,
                                                                                components::catalog::oid_t attoid);

        unique_future<void> publish_column_stamps(execution_context_t ctx,
                                                  uint64_t commit_id,
                                                  std::pmr::set<components::catalog::oid_t> tables);
        // ctx.txn's COMMIT, above its WAL marker
        unique_future<core::error_t> storage_prepare(execution_context_t ctx,
                                                     std::pmr::set<components::catalog::oid_t> tables);
        unique_future<void> storage_release_prepared(execution_context_t ctx,
                                                     std::pmr::set<components::catalog::oid_t> tables);
        // ALTER TABLE RENAME COLUMN's physical half; ordering mirrors drop_storage_column — a reverted
        // ALTER can never leave storage renamed against a catalog that took the rename back.
        unique_future<core::result_wrapper_t<bool>> rename_storage_column(session_id_t session,
                                                                          components::catalog::oid_t table_oid,
                                                                          std::string old_attname,
                                                                          std::string new_attname);

        // ALTER TABLE ADD COLUMN: operator_alter_column_add_t; computed tables: operator_computed_field_register_t.

        std::pmr::memory_resource* resource() const noexcept { return resource_; }
        auto make_type() const noexcept -> const char* { return "manager_disk"; }

        actor_zeta::behavior_t behavior(actor_zeta::mailbox::message* msg);

        [[nodiscard]] std::pair<bool, actor_zeta::detail::enqueue_result>
        enqueue_impl(actor_zeta::mailbox::message_ptr msg);

        template<typename ReturnType, typename... Args>
        requires(actor_zeta::type_traits::is_unique_future_v<ReturnType>) [[nodiscard]] ReturnType
            enqueue_impl(actor_zeta::actor::address_t sender, actor_zeta::mailbox::message_id cmd, Args&&... args);

        // `flush` was removed (a no-op promising durability). Do not reintroduce — checkpoint_all owns durability.

        // compact_watermark (here and below): the dispatcher's visible-to-all horizon for compact().
        unique_future<wal::id_t>
        checkpoint_all(session_id_t session, wal::id_t current_wal_id, uint64_t compact_watermark);
        // Fans cleanup_versions to every agent; renumbers nothing, so VACUUM owes no index rebuild.
        unique_future<void> vacuum_all(session_id_t session, uint64_t lowest_active_start_time);

        unique_future<core::error_t> reclaim_oids(session_id_t session,
                                                  wal::id_t current_wal_id,
                                                  wal::id_t oldest_retained_wal_id,
                                                  uint64_t lowest_active_start_time);
        unique_future<void> maybe_cleanup_many(execution_context_t ctx,
                                               std::pmr::vector<components::catalog::oid_t> table_oids,
                                               uint64_t compact_watermark);

        unique_future<void> on_horizon_advanced(uint64_t new_horizon);

        /// Runtime DROP TABLE path, sent BEFORE drop_storage_many while agents can still read live entries; the
        /// drop is stamped with ctx.txn's id until COMMIT remaps it.
        unique_future<core::result_wrapper_t<ddl_reply_t>>
        mark_storage_dropped_many(execution_context_t ctx,
                                  std::pmr::vector<components::catalog::oid_t> table_oids,
                                  std::pmr::vector<qualified_name_t> names);

        /// Rewrites a DROP's dropped_at_commit_id from TXN-ID space into commit-id space once commit allocates one.
        unique_future<void> storage_dropped_committed(session_id_t session, uint64_t txn_id, uint64_t commit_id);

        unique_future<core::error_t> abort_transaction(execution_context_t ctx,
                                                       components::table::revert_from_t from,
                                                       std::pmr::set<components::catalog::oid_t> tables);
        unique_future<core::error_t> undo_appends_and_storages(session_id_t session,
                                                               components::table::txn_abort_drain_t drain);

        // `is_computed` (relkind='g') is derived by the caller — pg_class doesn't exist yet to check here.
        unique_future<core::result_wrapper_t<ddl_reply_t>>
        create_storage_disk(execution_context_t ctx,
                            components::catalog::oid_t table_oid,
                            components::catalog::oid_t database_oid,
                            qualified_name_t name,
                            std::vector<components::table::column_definition_t> columns,
                            bool is_computed);
        // Batched DROP, partitioned per owning agent. Caller must finish index unregisters before this.
        unique_future<void> drop_storage_many(session_id_t session,
                                              std::pmr::vector<components::catalog::oid_t> table_oids);

        unique_future<core::result_wrapper_t<std::pmr::vector<components::types::complex_logical_type>>>
        storage_types(session_id_t session, components::catalog::oid_t table_oid);
        unique_future<core::error_t> persist_txn_id_reservation(session_id_t session, uint64_t bound);
        // One user table's recovery on the agent that owns it (agent_disk_t::recover_table_*_inner): its facts, its
        // committed records in wal id order in as many batches as it takes, then its end.
        unique_future<void> storage_recover_begin(session_id_t session, table_recovery_facts_t facts);
        unique_future<void> storage_recover_apply(session_id_t session,
                                                  components::catalog::oid_t table_oid,
                                                  std::pmr::vector<wal::record_t> records);
        unique_future<void> storage_recover_finish(session_id_t session, components::catalog::oid_t table_oid);
        // Every storage's blocks and rows, for pg_relation_size and pg_stat_get_live_tuples.
        unique_future<std::pmr::vector<storage_usage_t>> storage_usage(session_id_t session);
        unique_future<core::result_wrapper_t<uint64_t>> storage_total_rows(session_id_t session,
                                                                           components::catalog::oid_t table_oid);

        unique_future<core::result_wrapper_t<fetch_batch_t>>
        storage_fetch_next_batch(session_id_t session,
                                 components::catalog::oid_t table_oid,
                                 uint64_t cursor_id,
                                 int64_t limit,
                                 std::vector<size_t> projected_cols,
                                 components::table::transaction_data txn);
        unique_future<void>
        storage_close_cursor(session_id_t session, components::catalog::oid_t table_oid, uint64_t cursor_id);
        unique_future<core::result_wrapper_t<uint64_t>> storage_open_scan_hold(session_id_t session,
                                                                               components::catalog::oid_t table_oid);
        unique_future<core::result_wrapper_t<uint64_t>> storage_compact_epoch(session_id_t session,
                                                                              components::catalog::oid_t table_oid);
        // ALTER's PRIMARY KEY over the column `attoid`: NOT NULL for ctx.txn now and for everyone from its COMMIT;
        // refused while a row holds NULL in it ("column ... contains null values").
        unique_future<core::error_t> storage_set_not_null(execution_context_t ctx,
                                                          components::catalog::oid_t table_oid,
                                                          components::catalog::oid_t attoid);
        // disk_contract: the disk's answer to an offered block, by its shape alone; a take is kept here until its
        // storage_release_block.
        unique_future<core::result_wrapper_t<std::pmr::vector<block_take_t>>>
        storage_offer(execution_context_t ctx,
                      components::logical_plan::detached_block_t block,
                      components::vector::storage_parameters parameters);
        unique_future<core::result_wrapper_t<fetch_batch_t>>
        storage_run_block(execution_context_t ctx,
                          std::pmr::string request,
                          uint64_t cursor_id,
                          components::vector::storage_parameters parameters);
        unique_future<void> storage_close_block(execution_context_t ctx, uint64_t cursor_id);
        unique_future<void> storage_release_block(execution_context_t ctx, std::pmr::string request);
        // Fetched rows as chunks, or buffer-pool OOM/data_corruption, or a routing refusal (check
        // has_error() first); under SNAPSHOT the reply is paired by row_ids, never by position.
        unique_future<core::result_wrapper_t<std::pmr::vector<components::vector::data_chunk_t>>>
        storage_fetch(session_id_t session,
                      components::catalog::oid_t table_oid,
                      components::table::row_id_batch_t row_ids,
                      std::vector<size_t> projected_cols,
                      components::table::transaction_data txn,
                      components::table::fetch_visibility_t visibility,
                      int64_t limit,
                      uint64_t expected_compact_epoch);
        unique_future<core::result_wrapper_t<write_receipt_t>>
        storage_append(execution_context_t ctx,
                       components::catalog::oid_t table_oid,
                       std::pmr::vector<components::catalog::oid_t> attoids,
                       std::pmr::vector<components::vector::data_chunk_t> data,
                       insert_defaults_t defaults,
                       bool returning);

        unique_future<core::result_wrapper_t<update_receipt_t>>
        storage_update(execution_context_t ctx,
                       components::catalog::oid_t table_oid,
                       std::pmr::vector<components::vector::vector_t> row_ids,
                       std::pmr::vector<components::vector::data_chunk_t> data,
                       bool returning);
        // Wrapped so a routing refusal is distinguishable from a legitimate "0 marks set".
        unique_future<core::result_wrapper_t<write_receipt_t>>
        storage_delete_rows(execution_context_t ctx,
                            components::catalog::oid_t table_oid,
                            components::table::row_id_batch_t row_ids,
                            bool returning);
        unique_future<void> storage_publish_commits(execution_context_t ctx,
                                                    uint64_t commit_id,
                                                    std::vector<components::pg_catalog_append_range_t> ranges);

        unique_future<void> storage_publish_deletes(execution_context_t ctx,
                                                    uint64_t commit_id,
                                                    std::set<components::catalog::oid_t> tables);

        using dispatch_traits = actor_zeta::implements<disk_contract,
                                                       &manager_disk_t::storage_fetch_next_batch,
                                                       &manager_disk_t::storage_close_cursor,
                                                       &manager_disk_t::storage_total_rows,
                                                       &manager_disk_t::storage_append,
                                                       &manager_disk_t::storage_update,
                                                       &manager_disk_t::storage_delete_rows,
                                                       &manager_disk_t::create_storage_disk,
                                                       &manager_disk_t::mark_storage_dropped_many,
                                                       &manager_disk_t::add_storage_column,
                                                       &manager_disk_t::stamp_column_dropped,
                                                       &manager_disk_t::storage_prepare,
                                                       &manager_disk_t::storage_release_prepared,
                                                       &manager_disk_t::abort_transaction,
                                                       &manager_disk_t::storage_offer,
                                                       &manager_disk_t::storage_run_block,
                                                       &manager_disk_t::storage_close_block,
                                                       &manager_disk_t::storage_release_block,
                                                       &manager_disk_t::checkpoint_all,
                                                       &manager_disk_t::vacuum_all,
                                                       &manager_disk_t::reclaim_oids,
                                                       &manager_disk_t::maybe_cleanup_many,
                                                       &manager_disk_t::resolve_function_by_name,
                                                       &manager_disk_t::find_cast_oid,
                                                       &manager_disk_t::allocate_oids_batch,
                                                       &manager_disk_t::append_pg_catalog_row,
                                                       &manager_disk_t::delete_pg_catalog_rows,
                                                       &manager_disk_t::delete_pg_catalog_rows_many,
                                                       &manager_disk_t::update_pg_attribute_commit_id_fields,
                                                       &manager_disk_t::scan_by_keys,
                                                       &manager_disk_t::read_chunks_by_key,
                                                       &manager_disk_t::read_catalog_table,
                                                       &manager_disk_t::read_chunks_by_keys,
                                                       &manager_disk_t::compact_relkind_g_storage,
                                                       &manager_disk_t::publish_column_stamps,
                                                       &manager_disk_t::rename_storage_column,
                                                       &manager_disk_t::drop_storage_many,
                                                       &manager_disk_t::storage_open_scan_hold,
                                                       &manager_disk_t::storage_fetch,
                                                       &manager_disk_t::storage_publish_commits,
                                                       &manager_disk_t::storage_publish_deletes,
                                                       &manager_disk_t::undo_appends_and_storages,
                                                       &manager_disk_t::on_horizon_advanced,
                                                       &manager_disk_t::storage_dropped_committed,
                                                       &manager_disk_t::storage_compact_epoch,
                                                       &manager_disk_t::storage_set_not_null,
                                                       &manager_disk_t::storage_types,
                                                       &manager_disk_t::persist_txn_id_reservation,
                                                       &manager_disk_t::storage_recover_begin,
                                                       &manager_disk_t::storage_recover_apply,
                                                       &manager_disk_t::storage_recover_finish,
                                                       &manager_disk_t::storage_usage>;

    private:
        // The halves of a transaction's undo the messages above compose.
        unique_future<core::error_t> storage_revert_appends(execution_context_t ctx,
                                                            std::vector<components::pg_catalog_append_range_t> ranges);
        unique_future<void> storage_revert_deletes(execution_context_t ctx,
                                                   components::table::revert_from_t from,
                                                   std::vector<components::catalog::oid_t> tables);
        unique_future<void> revert_column_stamps(execution_context_t ctx,
                                                 components::table::revert_from_t from,
                                                 std::pmr::set<components::catalog::oid_t> tables);
        // The owning agent's entry for `table_oid`; nullptr when it holds none or there are no agents.
        [[nodiscard]] collection_storage_entry_t* boot_entry(const bootstrap_t& boot,
                                                             components::catalog::oid_t table_oid) noexcept;
        bool has_storage(const bootstrap_t& boot, components::catalog::oid_t table_oid) noexcept {
            return boot_entry(boot, table_oid) != nullptr;
        }
        // Wrapped: a bare 0 would be ambiguous with "never checkpointed".
        core::result_wrapper_t<wal::id_t> peek_checkpoint_wal_id_from_disk(const bootstrap_t& boot,
                                                                           components::catalog::oid_t table_oid,
                                                                           components::catalog::oid_t database_oid);

        // Disambiguated here: no_error (already owns the oid) vs io_error (could not build). `columns` carry their
        // catalog attoids: nothing here looks them up.
        [[nodiscard]] core::error_t
        create_storage_disk_sync(const bootstrap_t& boot,
                                 components::catalog::oid_t table_oid,
                                 std::vector<components::table::column_definition_t> columns,
                                 const std::filesystem::path& otbx_path,
                                 bool is_computed);
        [[nodiscard]] core::error_t bootstrap_system_tables_sync(const bootstrap_t& boot);
        // An unreadable pg_class is an error, never an empty view: a DOCUMENT table's kind would be lost to it.
        [[nodiscard]] core::result_wrapper_t<pg_class_view_t> read_pg_class_sync(const bootstrap_t& boot);
        [[nodiscard]] core::error_t load_user_table_storages_sync(const bootstrap_t& boot,
                                                                  const pg_class_view_t& classes);
        // Rebuilds the .otbx for tables load_user_table_storages_sync couldn't load; returns divergences not closed.
        [[nodiscard]] core::result_wrapper_t<std::size_t>
        rehydrate_missing_user_storages_sync(const bootstrap_t& boot, const pg_class_view_t& classes);
        // Re-derives a column drop whose release a crash discarded; runs after both user-table walks and WAL replay.
        // Leaves out the tables in `recovering`: each is reconciled by its recovery, after its records are replayed.
        [[nodiscard]] core::error_t
        reconcile_storage_with_catalog_sync(const bootstrap_t& boot,
                                            const pg_class_view_t& classes,
                                            const std::unordered_set<components::catalog::oid_t>& recovering);
        std::vector<table_recovery_facts_t>
        table_recovery_facts_sync(const bootstrap_t& boot,
                                  const pg_class_view_t& classes,
                                  const std::vector<components::catalog::oid_t>& oids);

        [[nodiscard]] core::result_wrapper_t<std::pmr::vector<pg_index_row_t>>
        scan_alive_pg_index_sync(const bootstrap_t& boot);

        const std::filesystem::path& path_db() const noexcept { return config_.path; }

        [[nodiscard]] core::error_t restore_oid_generator_sync(const bootstrap_t& boot);

        // Every local database an older otterbrix created gets the information_schema views it lacks (appended to
        // system_views() since). Runs after WAL replay and restore_oid_generator_sync: its OIDs come from that
        // generator, and its checkpoint advances the tables' replay floor to `checkpoint_wal_id` (the highest
        // replayed id), so a crash before the next full checkpoint does not replay the rows it wrote.
        [[nodiscard]] core::error_t bootstrap_missing_information_schema_views_sync(const bootstrap_t& boot,
                                                                                    wal::id_t checkpoint_wal_id);
        // Rewrites `view_oid`'s stored pg_rewrite body when it differs from the body system_views() builds for
        // `database` (a view appended or changed since the catalog was made).
        [[nodiscard]] core::error_t refresh_information_schema_view_sync(const bootstrap_t& boot,
                                                                         const std::string& database,
                                                                         components::catalog::oid_t database_oid,
                                                                         std::string_view view_name,
                                                                         components::catalog::oid_t view_oid);

        // An unreadable pg_attribute is an error
        [[nodiscard]] core::result_wrapper_t<std::uint64_t> max_persisted_commit_id_sync(const bootstrap_t& boot);

        // Most recent value for `name` in pg_settings, empty only if no such row exists (else an error).
        [[nodiscard]] core::result_wrapper_t<std::string> read_setting_sync(const bootstrap_t& boot,
                                                                            std::string_view name);

        const components::catalog::session_catalog_t& stored_settings_sync() const noexcept { return stored_catalog_; }

        /// Bootstrap-only: crash-recovery rebuild populates dropped_storages_ (runtime DROP uses
        /// mark_storage_dropped_many).
        void register_dropped_storage_sync(const bootstrap_t& boot,
                                           components::catalog::oid_t oid,
                                           uint64_t dropped_at_commit_id,
                                           std::filesystem::path path);

        /// Bootstrap helper: fans the dispatcher address to every agent (no manager-side mirror).
        void set_manager_dispatcher_sync(const bootstrap_t& boot, actor_zeta::address_t address);

        /// Bootstrap helper: fans the WAL address to every agent (can't be a ctor arg — born after the disk manager).
        void set_manager_wal_sync(const bootstrap_t& boot, actor_zeta::address_t address);

        // Returns no_error(), or data_corruption/io_error instead of throwing, when the .otbx is
        // missing, unopenable, or has a stray sidecar. `catalog_columns` is the schema the caller resolved: a
        // never-checkpointed file with none, not computed, is deferred.
        [[nodiscard]] core::error_t
        load_storage_disk_sync(const bootstrap_t& boot,
                               components::catalog::oid_t table_oid,
                               const std::filesystem::path& otbx_path,
                               std::vector<components::table::column_definition_t> catalog_columns,
                               bool is_computed);

        [[nodiscard]] std::unordered_map<components::catalog::oid_t,
                                         std::vector<components::table::column_definition_t>>
        collect_catalog_columns_sync(const bootstrap_t& boot,
                                     const std::unordered_set<components::catalog::oid_t>& wanted);

        // The schemas of the databases a host's connection serves (pg_database.datconnection set): their tables keep
        // their rows on the backend, never in a storage here.
        [[nodiscard]] std::pmr::unordered_set<components::catalog::oid_t>
        remote_namespace_oids_sync(const bootstrap_t& boot);

        // Abort mirror of storage_dropped_committed: erases the dropped_storages_ entries txn_id made for `oids`
        // (all of its drops on ABORT, the ones after the savepoint on ROLLBACK TO).
        unique_future<void> storage_drop_aborted(uint64_t txn_id, std::vector<components::catalog::oid_t> oids);

        std::pmr::memory_resource* resource_;
        actor_zeta::scheduler_raw scheduler_;
        actor_zeta::scheduler_raw scheduler_disk_;
        // All message processing happens on loop_thread_; mutex_/pump_cv_ only gate its sleep.
        std::pmr::list<in_flight_entry_t> in_flight_{resource_};
        void loop_body();
        core::error_t construction_error_{core::error_t::no_error()};
        std::atomic<bool> loop_running_{true};
        // Needs to stay trivially-copyable for boost::lockfree; re-wrapped into an owning pointer by the loop.
        boost::lockfree::queue<actor_zeta::mailbox::message*> inbox_{128};
        std::mutex mutex_;
        std::condition_variable pump_cv_;
        void wake_loop_() noexcept;

        log_t log_;
        configuration::config_disk config_;
        configuration::pump_intervals_t pump_;
        // No storages_ map here (pure router): agent 0 takes system oids, others split the user pool.
        std::pmr::vector<agent_disk_ptr> agents_{resource_};
        components::catalog::oid_generator oid_gen_;
        components::catalog::oid_t oid_reserved_until_{components::catalog::INVALID_OID};
        // What VACUUM found nothing names; persisted before any of it is handed out.
        oid_free_set_t oid_free_{resource_};
        // Taken out of oid_free_ (and its file) but not handed out yet; lowest last.
        std::pmr::vector<components::catalog::oid_t> oid_claimed_{resource_};
        // Handed out, with the start time of the transaction that took each
        std::pmr::unordered_map<components::catalog::oid_t, std::uint64_t> oid_outstanding_{resource_};
        components::catalog::session_catalog_t stored_catalog_;
        loop_thread_t loop_thread_;

        // dropped_storages_ per-agent slices are the sole owner of GC state — no manager-side mirror.

        // A take of the disk by its request: the offered SELECT block of one table with only the clauses the disk runs
        // (its WHERE, and a GROUP BY), and that table; kept from storage_offer to storage_release_block.
        struct kept_take_t {
            components::logical_plan::node_ptr select;
            components::logical_plan::detached_table_t table;
        };
        std::pmr::unordered_map<uint64_t, kept_take_t> kept_takes_{resource_};
        uint64_t next_take_{1};

        void create_agent(int count_agents);

        unique_future<core::result_wrapper_t<std::pmr::vector<components::vector::data_chunk_t>>>
        scan_table(components::catalog::oid_t table_oid,
                   std::vector<std::size_t> projected_cols,
                   components::table::transaction_data txn = components::table::transaction_data::committed());

        static constexpr std::size_t pool_idx_for_oid(components::catalog::oid_t oid, std::size_t pool_size) noexcept {
            if (pool_size == 0)
                return 0;
            if (oid < components::catalog::FIRST_USER_OID)
                return 0;
            if (pool_size == 1)
                return 0;
            return 1 + (static_cast<std::size_t>(static_cast<unsigned>(oid)) % (pool_size - 1));
        }
    };

    class manager_disk_t::bootstrap_t final {
    public:
        bootstrap_t(manager_disk_t& manager, const services::bootstrap_token_t&) noexcept
            : manager_(manager) {}

        bool has_storage(components::catalog::oid_t table_oid) const noexcept {
            return manager_.has_storage(*this, table_oid);
        }
        // Borrowed: safe while bootstrap is single-threaded.
        collection_storage_entry_t* entry(components::catalog::oid_t table_oid) const noexcept {
            return manager_.boot_entry(*this, table_oid);
        }
        core::result_wrapper_t<wal::id_t>
        peek_checkpoint_wal_id_from_disk(components::catalog::oid_t table_oid,
                                         components::catalog::oid_t database_oid) const {
            return manager_.peek_checkpoint_wal_id_from_disk(*this, table_oid, database_oid);
        }
        [[nodiscard]] core::error_t
        create_storage_disk_sync(components::catalog::oid_t table_oid,
                                 std::vector<components::table::column_definition_t> columns,
                                 const std::filesystem::path& otbx_path,
                                 bool is_computed) {
            return manager_.create_storage_disk_sync(*this, table_oid, std::move(columns), otbx_path, is_computed);
        }
        [[nodiscard]] core::error_t bootstrap_system_tables_sync() {
            return manager_.bootstrap_system_tables_sync(*this);
        }
        [[nodiscard]] core::result_wrapper_t<pg_class_view_t> read_pg_class_sync() const {
            return manager_.read_pg_class_sync(*this);
        }
        [[nodiscard]] core::error_t load_user_table_storages_sync(const pg_class_view_t& classes) {
            return manager_.load_user_table_storages_sync(*this, classes);
        }
        [[nodiscard]] core::result_wrapper_t<std::size_t>
        rehydrate_missing_user_storages_sync(const pg_class_view_t& classes) {
            return manager_.rehydrate_missing_user_storages_sync(*this, classes);
        }
        [[nodiscard]] core::error_t
        reconcile_storage_with_catalog_sync(const pg_class_view_t& classes,
                                            const std::unordered_set<components::catalog::oid_t>& recovering) {
            return manager_.reconcile_storage_with_catalog_sync(*this, classes, recovering);
        }
        std::vector<table_recovery_facts_t>
        table_recovery_facts_sync(const pg_class_view_t& classes, const std::vector<components::catalog::oid_t>& oids) {
            return manager_.table_recovery_facts_sync(*this, classes, oids);
        }
        [[nodiscard]] core::result_wrapper_t<std::pmr::vector<pg_index_row_t>> scan_alive_pg_index_sync() const {
            return manager_.scan_alive_pg_index_sync(*this);
        }
        const std::filesystem::path& path_db() const noexcept { return manager_.path_db(); }
        [[nodiscard]] core::error_t restore_oid_generator_sync() { return manager_.restore_oid_generator_sync(*this); }
        [[nodiscard]] core::error_t bootstrap_missing_information_schema_views_sync(wal::id_t checkpoint_wal_id) {
            return manager_.bootstrap_missing_information_schema_views_sync(*this, checkpoint_wal_id);
        }
        [[nodiscard]] core::result_wrapper_t<std::uint64_t> max_persisted_commit_id_sync() const {
            return manager_.max_persisted_commit_id_sync(*this);
        }
        [[nodiscard]] core::result_wrapper_t<std::string> read_setting_sync(std::string_view name) {
            return manager_.read_setting_sync(*this, name);
        }
        const components::catalog::session_catalog_t& stored_settings_sync() const noexcept {
            return manager_.stored_settings_sync();
        }
        void register_dropped_storage_sync(components::catalog::oid_t oid,
                                           uint64_t dropped_at_commit_id,
                                           std::filesystem::path path) {
            manager_.register_dropped_storage_sync(*this, oid, dropped_at_commit_id, std::move(path));
        }
        void set_manager_dispatcher_sync(actor_zeta::address_t address) {
            manager_.set_manager_dispatcher_sync(*this, std::move(address));
        }
        void set_manager_wal_sync(actor_zeta::address_t address) {
            manager_.set_manager_wal_sync(*this, std::move(address));
        }
#ifdef DEV_MODE
        bool has_active_scan_for_oid_sync(components::catalog::oid_t table_oid) const noexcept;
#endif

    private:
        manager_disk_t& manager_;
    };

    class agent_disk_t::bootstrap_t final {
    public:
        bootstrap_t(agent_disk_t& agent, const manager_disk_t::bootstrap_t&) noexcept
            : agent_(agent) {}

        [[nodiscard]] collection_storage_entry_t* entry(components::catalog::oid_t oid) noexcept {
            return agent_.entry_local(oid);
        }
        // false: the oid is already in this slice; an error: the .otbx could not be opened.
        [[nodiscard]] core::result_wrapper_t<bool>
        load(components::catalog::oid_t oid,
             const std::filesystem::path& otbx_path,
             wal::id_t sidecar_wal_id,
             bool sidecar_readable,
             std::vector<components::table::column_definition_t> catalog_columns,
             bool is_computed) noexcept {
            return agent_
                .load_local(oid, otbx_path, sidecar_wal_id, sidecar_readable, std::move(catalog_columns), is_computed);
        }
        // false: the oid is already in this slice; an error: the storage could not be constructed.
        [[nodiscard]] core::result_wrapper_t<bool> create(components::catalog::oid_t oid,
                                                          std::vector<components::table::column_definition_t> columns,
                                                          const std::filesystem::path& otbx_path,
                                                          bool is_computed) noexcept {
            return agent_.create_local(oid, std::move(columns), otbx_path, is_computed);
        }
        // How the files create() makes from here on sync; deferred ones owe make_durable().
        void set_create_sync_mode(components::table::storage::sync_mode_t mode) noexcept {
            agent_.create_sync_mode_ = mode;
        }
        [[nodiscard]] core::error_t make_durable() { return agent_.make_durable_local(); }
        // The user-table load runs before replay knows of the drop, so a loaded entry is closed here.
        void
        register_dropped(components::catalog::oid_t oid, uint64_t dropped_at_commit_id, std::filesystem::path path) {
            agent_.storages_.erase(oid);
            agent_.register_dropped_local(oid, dropped_at_commit_id, std::move(path));
        }
        void set_manager_wal(actor_zeta::address_t address) noexcept { agent_.manager_wal_addr_ = std::move(address); }
        void set_manager_dispatcher(actor_zeta::address_t address) noexcept {
            agent_.manager_dispatcher_addr_ = std::move(address);
        }
#ifdef DEV_MODE
        [[nodiscard]] bool has_active_scan_for_oid(components::catalog::oid_t oid) const noexcept {
            return agent_.has_active_scan_for_oid(oid);
        }
#endif

    private:
        agent_disk_t& agent_;
    };

#ifdef DEV_MODE
    inline bool
    manager_disk_t::bootstrap_t::has_active_scan_for_oid_sync(components::catalog::oid_t table_oid) const noexcept {
        const auto& agents = manager_.agents_;
        if (agents.empty()) {
            return false;
        }
        return agent_disk_t::bootstrap_t{*agents[manager_disk_t::pool_idx_for_oid(table_oid, agents.size())], *this}
            .has_active_scan_for_oid(table_oid);
    }
#endif

    template<typename ReturnType, typename... Args>
    requires(actor_zeta::type_traits::is_unique_future_v<ReturnType>)
        ReturnType manager_disk_t::enqueue_impl(actor_zeta::actor::address_t sender,
                                                actor_zeta::mailbox::message_id cmd,
                                                Args&&... args) {
        using R = typename actor_zeta::type_traits::is_unique_future<ReturnType>::value_type;

        auto [msg, future] =
            actor_zeta::detail::make_message<R>(resource(), std::move(sender), cmd, std::forward<Args>(args)...);

        if (enqueue_impl(std::move(msg)).second != actor_zeta::detail::enqueue_result::success) {
            assert(future.is_ready() && "a refused enqueue must complete the future as abandoned");
        }

        return std::move(future);
    }

} //namespace services::disk