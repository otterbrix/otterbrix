#include "engine.hpp"

#include <actor-zeta.hpp>
#include <actor-zeta/detail/memory.hpp>
#include <actor-zeta/spawn.hpp>
#include <components/catalog/catalog_codes.hpp>
#include <components/catalog/catalog_oids.hpp>
#include <components/logical_plan/node_checkpoint.hpp>
#include <components/logical_plan/param_storage.hpp>
#include <core/tracy/tracy.hpp>
#include <services/disk/manager_disk.hpp>
#include <services/disk/oid_reservation.hpp>
#include <services/dispatcher/dispatcher.hpp>
#include <services/engine/bootstrap_token_def.hpp>
#include <services/index/manager_index.hpp>
#include <services/wal/manager_wal_replicate.hpp>
#include <services/wal/wal_reader.hpp>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <map>
#include <optional>
#include <set>
#include <sys/file.h>
#include <system_error>
#include <unistd.h>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace services::engine {

    namespace {
        core::error_t
        startup_error(std::pmr::memory_resource* resource, core::error_code_t code, const std::string& what) {
            return core::error_t(code, std::pmr::string{what.data(), what.size(), resource});
        }
    } // namespace

    namespace detail {

        // flock(LOCK_EX | LOCK_NB) on <directory>/.lock, held for the lifetime of the object. Bound to
        // the open file, so a second engine on the same directory is refused within one process too.
        class directory_lock_t final {
        public:
            [[nodiscard]] static core::result_wrapper_t<directory_lock_t>
            acquire(std::pmr::memory_resource* resource, const std::filesystem::path& directory);

            directory_lock_t(directory_lock_t&& other) noexcept
                : fd_(std::exchange(other.fd_, -1)) {}
            directory_lock_t& operator=(directory_lock_t&&) = delete;
            directory_lock_t(const directory_lock_t&) = delete;
            directory_lock_t& operator=(const directory_lock_t&) = delete;
            ~directory_lock_t() {
                if (fd_ >= 0) {
                    ::close(fd_);
                }
            }

        private:
            explicit directory_lock_t(int fd) noexcept
                : fd_(fd) {}
            int fd_{-1};
        };

        core::result_wrapper_t<directory_lock_t> directory_lock_t::acquire(std::pmr::memory_resource* resource,
                                                                           const std::filesystem::path& directory) {
            if (directory.empty()) {
                return startup_error(
                    resource,
                    core::error_code_t::invalid_parameter,
                    "engine startup REFUSED , config.main_path is empty: there is no directory to own");
            }
            std::error_code ec;
            std::filesystem::create_directories(directory, ec);
            if (ec) {
                return startup_error(resource,
                                     core::error_code_t::io_error,
                                     "engine startup REFUSED , the directory " + directory.string() +
                                         " could not be created: " + ec.message());
            }
            const auto lock_path = directory / ".lock";
            const int fd = ::open(lock_path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
            if (fd < 0) {
                return startup_error(resource,
                                     core::error_code_t::io_error,
                                     "engine startup REFUSED , the lock file " + lock_path.string() +
                                         " could not be opened: " + std::strerror(errno));
            }
            if (::flock(fd, LOCK_EX | LOCK_NB) != 0) {
                const int flock_errno = errno;
                ::close(fd);
                if (flock_errno == EWOULDBLOCK) {
                    return startup_error(resource,
                                         core::error_code_t::lock_file_exists,
                                         "engine startup REFUSED , another engine already owns " + directory.string() +
                                             ": otterbrix instance has to have unique directory");
                }
                return startup_error(resource,
                                     core::error_code_t::io_error,
                                     "engine startup REFUSED , the lock file " + lock_path.string() +
                                         " could not be locked: " + std::strerror(flock_errno));
            }
            return directory_lock_t{fd};
        }

        struct engine_parts_t final {
            engine_parts_t(std::pmr::memory_resource* resource, log_t& log, directory_lock_t lock)
                : resource(resource)
                , log(log.clone())
                , lock(std::move(lock))
                , wal_journal(resource)
                , dispatcher(nullptr, actor_zeta::pmr::deleter_t(resource))
                , disk(nullptr, actor_zeta::pmr::deleter_t(resource))
                , wal(nullptr, actor_zeta::pmr::deleter_t(resource))
                , index(nullptr, actor_zeta::pmr::deleter_t(resource)) {}

            // Every loop stops before any manager goes: a loop still running would resume a
            // coroutine whose reply was broken by a destroyed neighbour, or send into it.
            ~engine_parts_t() { stop_loops(); }

            void stop_loops() noexcept {
                if (dispatcher) {
                    dispatcher->stop_loop();
                }
                if (wal) {
                    wal->stop_loop();
                }
                if (disk) {
                    disk->stop_loop();
                }
                if (index) {
                    index->stop_loop();
                }
            }

            std::pmr::memory_resource* resource;
            log_t log;
            // Declared before the managers: released only after every one of them is gone.
            directory_lock_t lock;
            // The committed WAL records as headers; replay loads the payloads it applies.
            wal::wal_journal_t wal_journal;
            // Index txn-log frames are durable before the WAL commit marker, so uncommitted entries need this set.
            std::set<std::uint64_t> commit_ids;
            // The highest transaction id the journal holds, committed or not.
            std::uint64_t txn_id_high_water{0};
            schedulers_t schedulers{nullptr, nullptr, nullptr};
            std::unique_ptr<dispatcher::manager_dispatcher_t, actor_zeta::pmr::deleter_t> dispatcher;
            std::unique_ptr<disk::manager_disk_t, actor_zeta::pmr::deleter_t> disk;
            std::unique_ptr<wal::manager_wal_replicate_t, actor_zeta::pmr::deleter_t> wal;
            std::unique_ptr<index::manager_index_t, actor_zeta::pmr::deleter_t> index;
        };

    } // namespace detail

    using detail::engine_parts_t;

    engine_t::engine_t(std::unique_ptr<engine_parts_t> parts) noexcept
        : parts_(std::move(parts)) {}

    engine_t::engine_t(engine_t&& other) noexcept = default;

    namespace {

        core::error_t refuse_host_arguments(std::pmr::memory_resource* resource, schedulers_t schedulers, log_t& log) {
            if (resource == nullptr) {
                return startup_error(std::pmr::new_delete_resource(),
                                     core::error_code_t::invalid_parameter,
                                     "engine startup REFUSED , the memory resource is null: every manager allocates "
                                     "from it");
            }
            if (!log.is_valid()) {
                return startup_error(resource,
                                     core::error_code_t::invalid_parameter,
                                     "engine startup REFUSED , the log has no logger: every manager writes through it");
            }
            const std::array<actor_zeta::scheduler_raw, 3> pools{schedulers.general, schedulers.exec, schedulers.disk};
            constexpr std::array<const char*, 3> roles{"general", "exec", "disk"};
            for (std::size_t i = 0; i < pools.size(); ++i) {
                const std::string role{roles[i]};
                if (pools[i] == nullptr) {
                    return startup_error(resource,
                                         core::error_code_t::invalid_parameter,
                                         "engine startup REFUSED , the " + role + " pool is null");
                }
                if (pools[i]->num_workers() == 0) {
                    return startup_error(resource,
                                         core::error_code_t::invalid_parameter,
                                         "engine startup REFUSED , the " + role +
                                             " pool has no worker: nothing sent to it would ever be answered");
                }
                for (std::size_t j = 0; j < i; ++j) {
                    if (pools[j] == pools[i]) {
                        return startup_error(resource,
                                             core::error_code_t::invalid_parameter,
                                             "engine startup REFUSED , the " + std::string{roles[j]} + " and " + role +
                                                 " pools are one pool: it would be started and stopped twice");
                    }
                }
            }
            return core::error_t::no_error();
        }

        // Validates the configuration, takes the directory lock and reads the WAL; spawns nothing.
        core::result_wrapper_t<std::unique_ptr<engine_parts_t>>
        prepare_parts(std::pmr::memory_resource* resource, const configuration::config& config, log_t& log) {
            OTB_ZONE_N("engine::prepare_parts");
            trace(log, "engine::prepare");
            if (config.execution.executor_pool_size == 0) {
                return startup_error(
                    resource,
                    core::error_code_t::invalid_parameter,
                    "engine startup REFUSED , config.execution.executor_pool_size is 0: the dispatcher "
                    "would have no executor to route a statement to");
            }
            const auto& pump = config.execution.pump;
            if (pump.in_flight.count() <= 0 || pump.idle <= pump.in_flight) {
                return startup_error(resource,
                                     core::error_code_t::invalid_parameter,
                                     "engine startup REFUSED , config.execution.pump must satisfy 0 < in_flight < idle "
                                     "(in_flight " +
                                         std::to_string(pump.in_flight.count()) + " us, idle " +
                                         std::to_string(pump.idle.count()) +
                                         " us): in_flight is the per-hop latency while replies are awaited");
            }
            // An empty wal.path is not "no WAL", it is a WAL nobody can find: manager_wal_replicate_t
            // skips its recovery scan on it and total_wal_bytes() answers 0, so the auto-checkpoint
            // threshold never fires. Refused here rather than left as a second, quieter off switch.
            if (config.wal.path.empty()) {
                return startup_error(
                    resource,
                    core::error_code_t::invalid_parameter,
                    "engine startup REFUSED , config.wal.path is empty: the WAL is the table's only redo "
                    "record between checkpoints and has nowhere to write");
            }
            if (config.disk.path.empty()) {
                return startup_error(resource,
                                     core::error_code_t::invalid_parameter,
                                     "engine startup REFUSED , config.disk.path is empty: the disk manager would "
                                     "start no disk agent, so no table could be created, read or written");
            }
            if (config.disk.agent < 1) {
                return startup_error(resource,
                                     core::error_code_t::invalid_parameter,
                                     "engine startup REFUSED , config.disk.agent is " +
                                         std::to_string(config.disk.agent) +
                                         ": at least one disk agent must own the system catalog");
            }

            VALUE_OR_RETURN(auto lock, detail::directory_lock_t::acquire(resource, config.main_path));

            std::error_code ec;
            std::filesystem::create_directories(config.disk.path, ec);
            if (ec) {
                return startup_error(resource,
                                     core::error_code_t::io_error,
                                     "engine startup REFUSED , the table directory " + config.disk.path.string() +
                                         " could not be created: " + ec.message());
            }

            auto parts = std::make_unique<engine_parts_t>(resource, log, std::move(lock));

            services::wal::wal_reader_t wal_reader(resource, config.wal, parts->log);
            auto wal_records_result = wal_reader.scan_committed_records(&parts->commit_ids, &parts->txn_id_high_water);
            // Refuses rather than allocating IDs below what's already on disk; writes/deletes nothing.
            if (wal_records_result.has_error()) {
                error(parts->log,
                      "engine startup REFUSED , the WAL could not be replayed in full: {}",
                      wal_records_result.error().what);
                return startup_error(resource,
                                     core::error_code_t::io_error,
                                     "WAL replay could not read a segment, refusing to start: " +
                                         std::string(wal_records_result.error().what.c_str()));
            }
            parts->wal_journal = std::move(wal_records_result.value());
            trace(parts->log, "engine::prepare - {} WAL records", parts->wal_journal.records().size());
            return parts;
        }

        core::error_t
        spawn_managers(engine_parts_t& parts, schedulers_t schedulers, const configuration::config& config) {
            OTB_ZONE_N("engine::spawn_managers");
            auto* resource = parts.resource;
            parts.schedulers = schedulers;
            auto& own_log = parts.log;

            // The dispatcher is born after the bootstrap; its address is wired back by spawn_dispatcher.
            trace(own_log, "engine::spawn manager_disk");
            parts.disk = actor_zeta::spawn<services::disk::manager_disk_t>(resource,
                                                                           schedulers.general,
                                                                           schedulers.disk,
                                                                           config.disk,
                                                                           own_log,
                                                                           config.execution.pump);
            if (parts.disk->construction_error().contains_error()) {
                return core::error_on(resource, parts.disk->construction_error());
            }
            trace(own_log, "engine::spawn manager_index");
            parts.index = actor_zeta::spawn<services::index::manager_index_t>(resource,
                                                                              schedulers.general,
                                                                              own_log,
                                                                              config.disk.path,
                                                                              config.disk.bitcask_flush_threshold,
                                                                              config.disk.bitcask_segment_record_limit,
                                                                              config.disk.btree_flush_threshold,
                                                                              config.disk.btree_memory_limit,
                                                                              config.execution.pump);
            if (parts.index->construction_error().contains_error()) {
                return core::error_on(resource, parts.index->construction_error());
            }
            trace(own_log, "engine::spawn manager_wal");
            parts.wal = actor_zeta::spawn<services::wal::manager_wal_replicate_t>(resource,
                                                                                  schedulers.general,
                                                                                  config.wal,
                                                                                  own_log,
                                                                                  parts.disk->address(),
                                                                                  parts.index->address(),
                                                                                  config.execution.pump,
                                                                                  parts.wal_journal.ends());
            if (parts.wal->construction_error().contains_error()) {
                return core::error_on(resource, parts.wal->construction_error());
            }
            return core::error_t::no_error();
        }

        core::error_t spawn_dispatcher(engine_parts_t& parts,
                                       const configuration::config& config,
                                       components::planner::primitives_t primitives,
                                       services::dispatcher::dispatcher_seed_t seed,
                                       const services::bootstrap_token_t& token) {
            OTB_ZONE_N("engine::spawn_dispatcher");
            auto* resource = parts.resource;
            trace(parts.log, "engine::spawn manager_dispatcher");
            parts.dispatcher = actor_zeta::spawn<services::dispatcher::manager_dispatcher_t>(resource,
                                                                                             parts.schedulers.exec,
                                                                                             parts.log,
                                                                                             parts.wal->address(),
                                                                                             parts.disk->address(),
                                                                                             parts.index->address(),
                                                                                             config.execution,
                                                                                             primitives,
                                                                                             std::move(seed));
            if (parts.dispatcher->construction_error().contains_error()) {
                return core::error_on(resource, parts.dispatcher->construction_error());
            }

            // Dispatcher address published into every manager: disk/index for the GC-ack path
            // (disk -> dispatcher -> wal truncate), wal for the auto-checkpoint watermark.
            services::disk::manager_disk_t::bootstrap_t disk{*parts.disk, token};
            services::index::manager_index_t::bootstrap_t index{*parts.index, token};
            services::wal::manager_wal_replicate_t::bootstrap_t wal{*parts.wal, token};
            disk.set_manager_dispatcher_sync(parts.dispatcher->address());
            index.set_manager_dispatcher_sync(parts.dispatcher->address());
            wal.set_manager_dispatcher_sync(parts.dispatcher->address());
            return core::error_t::no_error();
        }

        core::error_t bootstrap_indexes(engine_parts_t& parts, const services::bootstrap_token_t& token) {
            OTB_ZONE_N("engine::bootstrap_indexes");
            auto& log = parts.log;
            services::disk::manager_disk_t::bootstrap_t disk{*parts.disk, token};
            services::index::manager_index_t::bootstrap_t index{*parts.index, token};
            auto live_tables = disk.scan_live_table_oids_sync();
            {
                OTB_ZONE_N("engine::bootstrap_indexes/engines");
                for (auto oid : live_tables) {
                    OTB_ZONE_N("engine::bootstrap_indexes/engine");
                    OTB_ZONE_VALUE(static_cast<unsigned>(oid));
                    index.bootstrap_engine_sync(oid);
                }
            }

            std::size_t indexes_wired = 0;
            std::size_t indexes_skipped_unfinished = 0;
            std::size_t indexes_skipped_unopenable = 0;
            std::size_t indexes_skipped_unrebuilt = 0;

            // Anything left in this marker names an index whose store still holds pre-compact row ids.
            const auto pending_rebuilds = index.pending_index_rebuilds_sync();
            const auto rebuild_is_owed = [&pending_rebuilds](components::catalog::oid_t table_oid,
                                                             components::catalog::oid_t index_oid) {
                for (const auto& entry : pending_rebuilds) {
                    if (entry.table_oid == table_oid && entry.index_oid == index_oid) {
                        return true;
                    }
                }
                return false;
            };

            VALUE_OR_RETURN(auto index_rows, disk.scan_alive_pg_index_sync());
            for (auto& row : index_rows) {
                if (rebuild_is_owed(row.table_oid, row.oid)) {
                    // Wiring it would silently answer with whatever row slid into the stale id.
                    error(log,
                          "engine::bootstrap_indexes: pg_index row (indexrelid={}, indrelid={}) was left naming "
                          "PRE-COMPACT row ids by a checkpoint that did not finish its index rebuild — the index is "
                          "NOT wired, queries on the table fall back to full scans; DROP INDEX and re-issue CREATE "
                          "INDEX to rebuild it",
                          static_cast<unsigned>(row.oid),
                          static_cast<unsigned>(row.table_oid));
                    ++indexes_skipped_unrebuilt;
                    continue;
                }
                if (row.ready_since == 0) {
                    error(log,
                          "engine::bootstrap_indexes: pg_index row (indexrelid={}, indrelid={}) has an uncommitted "
                          "backfill (indisvalid=false) — the index is NOT wired, queries on the table fall back "
                          "to full scans; re-issue CREATE INDEX (or DROP INDEX the leftover)",
                          static_cast<unsigned>(row.oid),
                          static_cast<unsigned>(row.table_oid));
                    ++indexes_skipped_unfinished;
                    continue;
                }

                std::pmr::set<std::uint64_t> committed_for_agent(parts.commit_ids.begin(),
                                                                 parts.commit_ids.end(),
                                                                 parts.resource);

                auto wire_error = index.bootstrap_index_sync(row.table_oid,
                                                             row.oid,
                                                             row.type,
                                                             std::move(row.keys),
                                                             std::move(committed_for_agent));
                if (wire_error.contains_error()) {
                    // Skipped rather than aborting: a full scan costs less than the engine failing to start.
                    error(log,
                          "engine::bootstrap_indexes: index_oid={} left unregistered: {}",
                          static_cast<unsigned>(row.oid),
                          wire_error.what);
                    ++indexes_skipped_unopenable;
                    continue;
                }
                ++indexes_wired;
            }

            auto dropped = disk.scan_dropped_oids_sync();
            for (const auto& row : dropped) {
                index.bootstrap_dropped_sync(row.oid, row.delete_id);
            }

            // No index is rebuilt here: repair needs a mailbox round trip the schedulers aren't running for yet.
            trace(log,
                  "engine::bootstrap_indexes: {} engines, {} indexes wired "
                  "({} skipped: unfinished build; {} skipped: unopenable storage; {} skipped: rebuild owed after a "
                  "compaction), {} dropped tombstones restored",
                  live_tables.size(),
                  indexes_wired,
                  indexes_skipped_unfinished,
                  indexes_skipped_unopenable,
                  indexes_skipped_unrebuilt,
                  dropped.size());
            return core::error_t::no_error();
        }

        enum class replay_storage_t : std::uint8_t
        {
            existed,
            created,
            refused
        };

        // A row-carrying record needs its table's storage: loaded from its file, or synthesised from the
        // record's own column types when the file was never written. Refused is logged here.
        replay_storage_t ensure_replay_storage(services::disk::manager_disk_t::bootstrap_t& disk,
                                               log_t& log,
                                               components::catalog::oid_t table_oid,
                                               components::catalog::oid_t ns_oid,
                                               const services::wal::record_t& record) {
            if (disk.has_storage(table_oid)) {
                return replay_storage_t::existed;
            }
            // A failed load isn't an absent file: don't overwrite committed rows.
            if (auto load_err = disk.load_storage_for_wal_replay_sync(table_oid, ns_oid); load_err.contains_error()) {
                error(log,
                      "engine::replay: table oid={} has a file that did not load ({}) — records for this table are NOT "
                      "replayed, and no storage is created over it",
                      static_cast<unsigned>(table_oid),
                      load_err.what);
                return replay_storage_t::refused;
            }
            if (disk.has_storage(table_oid)) {
                return replay_storage_t::existed;
            }
            if (ns_oid == components::catalog::INVALID_OID) {
                error(
                    log,
                    "engine::replay: table oid={} has no pg_class.relnamespace; cannot place its .otbx and refusing to "
                    "guess — records for this table are NOT replayed",
                    static_cast<unsigned>(table_oid));
                return replay_storage_t::refused;
            }
            auto types = record.physical_data.front().types();
            std::vector<components::table::column_definition_t> cols;
            cols.reserve(types.size());
            for (size_t column = 0; column < types.size(); ++column) {
                const auto& t = types[column];
                cols.emplace_back(t.has_alias() ? t.alias() : std::string{}, t);
                cols.back().set_attoid(record.physical_attoids[column]);
            }
            auto otbx = disk.path_db() / std::to_string(static_cast<unsigned>(ns_oid)) /
                        std::to_string(static_cast<unsigned>(table_oid)) / "table.otbx";
            std::error_code dir_ec;
            std::filesystem::create_directories(otbx.parent_path(), dir_ec);
            if (dir_ec) {
                error(
                    log,
                    "engine::replay: table oid={} has no directory for its .otbx ({}) — records for this table are NOT "
                    "replayed",
                    static_cast<unsigned>(table_oid),
                    dir_ec.message());
                return replay_storage_t::refused;
            }
            // An unreadable relkind is refused, never defaulted to 'r'.
            auto relkind_r = disk.relkind_for_oid_sync(table_oid);
            if (relkind_r.has_error()) {
                error(log,
                      "engine::replay: table oid={} has no readable relkind ({}) — refusing to synthesise a storage "
                      "whose "
                      "kind is a guess; records for this table are NOT replayed",
                      static_cast<unsigned>(table_oid),
                      relkind_r.error().what);
                return replay_storage_t::refused;
            }
            const bool synth_computed = relkind_r.value() == components::catalog::relkind::computed;
            if (auto synth_err =
                    disk.create_storage_disk_sync(table_oid, ns_oid, std::move(cols), otbx, synth_computed);
                synth_err.contains_error()) {
                error(log,
                      "engine::replay: table oid={} could not be synthesised ({}) — records for this table are NOT "
                      "replayed",
                      static_cast<unsigned>(table_oid),
                      synth_err.what);
                return replay_storage_t::refused;
            }
            return replay_storage_t::created;
        }

        core::result_wrapper_t<services::dispatcher::dispatcher_seed_t>
        bootstrap_parts(engine_parts_t& parts, const services::bootstrap_token_t& token) {
            OTB_ZONE_N("engine::bootstrap_parts");
            services::disk::manager_disk_t::bootstrap_t disk{*parts.disk, token};
            services::index::manager_index_t::bootstrap_t index{*parts.index, token};
            auto& log = parts.log;
            services::dispatcher::dispatcher_seed_t seed;
            RETURN_IF_ERROR(disk.bootstrap_system_tables_sync());
            RETURN_IF_ERROR(disk.load_user_table_storages_sync());
            // A .otbx can be lost after crash even though its pg_class row survived (its directory entry
            // isn't fsynced); unrehydrated, a reopened CREATE TABLE IF NOT EXISTS finds the table
            // "exists" and every INSERT silently no-ops.
            auto rehydrated = disk.rehydrate_missing_user_storages_sync();
            if (rehydrated.has_error()) {
                error(log,
                      "engine::bootstrap: the rehydrate walk did not run, so no catalog/storage divergence was "
                      "examined: {}",
                      rehydrated.error().what);
            } else if (rehydrated.value() > 0) {
                error(log,
                      "engine::bootstrap: {} alive catalog table(s) came up with no storage behind them",
                      rehydrated.value());
            }

            disk.set_manager_wal_sync(parts.wal->address());

            // System-table records mutate the catalog user-table restore depends on.
            if (!parts.wal_journal.records().empty()) {
                OTB_ZONE_N("engine::replay_wal");
                std::unordered_map<components::catalog::oid_t, std::vector<services::wal::record_header_t*>>
                    system_by_oid;
                std::unordered_map<components::catalog::oid_t, std::vector<services::wal::record_header_t*>>
                    user_by_oid;
                std::unordered_map<components::catalog::oid_t, components::catalog::oid_t> ns_cache;
                auto ns_for = [&](components::catalog::oid_t oid) {
                    auto [it, inserted] = ns_cache.try_emplace(oid);
                    if (inserted) {
                        it->second = oid < components::catalog::FIRST_USER_OID
                                         ? services::disk::manager_disk_t::system_dir_oid()
                                         : disk.relnamespace_for_oid_sync(oid);
                    }
                    return it->second;
                };
                // An unreadable checkpoint floor is not treated as 0, or records would re-apply checkpointed rows:
                // it answers nullopt, logged once and cached.
                std::unordered_map<components::catalog::oid_t, std::optional<services::wal::id_t>> cp_cache;
                auto cp_for = [&](components::catalog::oid_t oid) -> std::optional<services::wal::id_t> {
                    auto [it, inserted] = cp_cache.try_emplace(oid);
                    if (!inserted) {
                        return it->second;
                    }
                    // No namespace + no storage: table created since the last checkpoint, so 0 is correct.
                    const auto ns_oid = ns_for(oid);
                    if (ns_oid == components::catalog::INVALID_OID && !disk.has_storage(oid)) {
                        it->second = services::wal::id_t{0};
                        return it->second;
                    }
                    auto probed = disk.peek_checkpoint_wal_id_from_disk(oid, ns_oid);
                    if (probed.has_error()) {
                        error(log,
                              "engine::replay: table oid={} has no readable checkpoint floor ({}) — its records are "
                              "NOT replayed, because replaying them could re-apply rows the checkpointed file "
                              "already holds",
                              static_cast<unsigned>(oid),
                              probed.error().what);
                        return it->second;
                    }
                    it->second = probed.value();
                    return it->second;
                };
                {
                    OTB_ZONE_N("engine::replay_wal/partition");
                    for (auto& record : parts.wal_journal.records()) {
                        if (!record.is_physical())
                            continue;
                        if (record.table_oid == components::catalog::INVALID_OID) {
                            continue;
                        }
                        const auto cp_id = cp_for(record.table_oid);
                        if (!cp_id.has_value()) {
                            continue;
                        }
                        if (*cp_id > services::wal::id_t{0} && record.id <= *cp_id) {
                            continue;
                        }
                        if (record.table_oid < components::catalog::FIRST_USER_OID) {
                            system_by_oid[record.table_oid].push_back(&record);
                        } else {
                            user_by_oid[record.table_oid].push_back(&record);
                        }
                    }
                }

                // Legal only pre-scheduler-start (a running engine would corrupt snapshots); synthesis
                // mutates manager_disk_t::storages_ with no lock, and a parallel variant TSan-confirmed raced on it.
                auto replay_one = [&disk, &log, &journal = parts.wal_journal](
                                      components::catalog::oid_t table_oid,
                                      components::catalog::oid_t ns_oid,
                                      std::vector<services::wal::record_header_t*>& headers) -> core::error_t {
                    OTB_ZONE_N("engine::replay_wal/table");
                    OTB_ZONE_VALUE(static_cast<unsigned>(table_oid));
                    OTB_ZONE_VALUE(headers.size());
                    std::map<std::uint64_t, std::uint64_t> pending_delete_commits;
                    auto commit_delete_group =
                        [&disk, &log](components::catalog::oid_t oid, std::uint64_t txn_id, std::uint64_t commit_id) {
                            if (auto err = disk.commit_all_deletes_sync(oid, txn_id, commit_id); err.contains_error()) {
                                error(log, "engine::replay: {}", err.what);
                            }
                        };
                    auto flush_delete_commit =
                        [&](components::catalog::oid_t oid, std::uint64_t txn_id, std::uint64_t commit_id) {
                            if (txn_id == 0) {
                                return;
                            }
                            auto it = pending_delete_commits.find(txn_id);
                            if (it != pending_delete_commits.end() && it->second != commit_id) {
                                commit_delete_group(oid, txn_id, it->second);
                                pending_delete_commits.erase(it);
                            }
                        };
                    for (auto* header : headers) {
                        VALUE_OR_RETURN(auto loaded, journal.load(*header));
                        if (!loaded.is_valid()) {
                            error(log,
                                  "engine::replay: the operation with WAL id {} for table oid={} has parts that "
                                  "disagree , it is not replayed",
                                  header->id,
                                  static_cast<unsigned>(table_oid));
                            continue;
                        }
                        auto* r = &loaded;
                        switch (r->record_type) {
                            case services::wal::wal_record_type::PHYSICAL_INSERT:
                                if (!r->physical_data.empty()) {
                                    if (ensure_replay_storage(disk, log, table_oid, ns_oid, *r) ==
                                        replay_storage_t::refused) {
                                        return core::error_t::no_error();
                                    }
                                    for (auto& chunk : r->physical_data) {
                                        const auto chunk_count = static_cast<uint64_t>(chunk.size());
                                        auto append_r =
                                            disk.append_sync(table_oid,
                                                             r->physical_attoids,
                                                             chunk,
                                                             components::table::transaction_data{r->transaction_id, 0});
                                        if (append_r.has_error()) {
                                            error(log,
                                                  "engine::replay: {} committed row(s) for table oid={} were not "
                                                  "restored: {}",
                                                  chunk.size(),
                                                  static_cast<unsigned>(table_oid),
                                                  append_r.error().what);
                                            continue;
                                        }
                                        if (r->transaction_id == 0) {
                                            continue;
                                        }
                                        if (auto committed =
                                                disk.commit_append_sync(table_oid,
                                                                        r->commit_id,
                                                                        static_cast<int64_t>(append_r.value()),
                                                                        chunk_count);
                                            committed.contains_error()) {
                                            error(log,
                                                  "engine::replay: {} row(s) for table oid={} were restored but "
                                                  "their commit stamp was not applied: {}",
                                                  chunk_count,
                                                  static_cast<unsigned>(table_oid),
                                                  committed.what);
                                        }
                                    }
                                }
                                break;
                            case services::wal::wal_record_type::PHYSICAL_ADD_COLUMN:
                                // Applies before the dependent PHYSICAL_INSERT (higher wal_id, replays after).
                                if (!r->physical_data.empty()) {
                                    const auto storage = ensure_replay_storage(disk, log, table_oid, ns_oid, *r);
                                    if (storage == replay_storage_t::refused) {
                                        return core::error_t::no_error();
                                    }
                                    // A storage synthesised from this record already has the added column.
                                    if (storage == replay_storage_t::created) {
                                        break;
                                    }
                                    if (auto add_err = disk.direct_add_column_sync(table_oid,
                                                                                   r->physical_attoids,
                                                                                   r->physical_data.front(),
                                                                                   r->physical_row_start);
                                        add_err.contains_error()) {
                                        error(log, "engine::replay: {}", add_err.what);
                                    }
                                }
                                break;
                            case services::wal::wal_record_type::PHYSICAL_DELETE: {
                                // No row chunk to synthesise from; a still-missing storage must be logged.
                                if (!disk.has_storage(table_oid)) {
                                    if (auto load_err = disk.load_storage_for_wal_replay_sync(table_oid, ns_oid);
                                        load_err.contains_error()) {
                                        error(log, "engine::replay: {}", load_err.what);
                                    }
                                }
                                flush_delete_commit(table_oid, r->transaction_id, r->commit_id);
                                if (auto del_err =
                                        disk.delete_sync(table_oid,
                                                         r->physical_row_ids,
                                                         r->physical_row_count,
                                                         components::table::transaction_data{r->transaction_id, 0});
                                    del_err.contains_error()) {
                                    error(log, "engine::replay: {}", del_err.what);
                                    break;
                                }
                                if (r->transaction_id != 0) {
                                    pending_delete_commits[r->transaction_id] = r->commit_id;
                                }
                                break;
                            }
                            case services::wal::wal_record_type::PHYSICAL_UPDATE:
                                if (!r->physical_data.empty()) {
                                    if (!disk.has_storage(table_oid)) {
                                        if (auto load_err = disk.load_storage_for_wal_replay_sync(table_oid, ns_oid);
                                            load_err.contains_error()) {
                                            error(log, "engine::replay: {}", load_err.what);
                                        }
                                    }
                                    // A torn record can name fewer ids than rows; truncate rather than misread.
                                    std::size_t id_base = 0;
                                    for (auto& chunk : r->physical_data) {
                                        const std::size_t n = chunk.size();
                                        const std::size_t have = r->physical_row_ids.size() > id_base
                                                                     ? r->physical_row_ids.size() - id_base
                                                                     : 0;
                                        const std::size_t take = std::min(n, have);
                                        if (take < n) {
                                            error(log,
                                                  "engine::replay: PHYSICAL_UPDATE for table oid={} carries {} "
                                                  "row(s) in a chunk but only {} row id(s) for them; {} committed "
                                                  "row update(s) are NOT replayed",
                                                  static_cast<unsigned>(table_oid),
                                                  n,
                                                  take,
                                                  n - take);
                                        }
                                        id_base += n;
                                        if (take == 0) {
                                            continue;
                                        }
                                        std::pmr::vector<int64_t> ids(r->physical_row_ids.get_allocator().resource());
                                        ids.reserve(take);
                                        for (std::size_t i = 0; i < take; ++i) {
                                            ids.push_back(r->physical_row_ids[id_base - n + i]);
                                        }
                                        if (take < n) {
                                            chunk.set_cardinality(take);
                                        }
                                        flush_delete_commit(table_oid, r->transaction_id, r->commit_id);
                                        auto upd_r =
                                            disk.update_sync(table_oid,
                                                             ids,
                                                             r->physical_attoids,
                                                             chunk,
                                                             components::table::transaction_data{r->transaction_id, 0});
                                        if (upd_r.has_error()) {
                                            error(log, "engine::replay: {}", upd_r.error().what);
                                            continue;
                                        }
                                        if (r->transaction_id == 0) {
                                            continue;
                                        }
                                        pending_delete_commits[r->transaction_id] = r->commit_id;
                                        const auto upd = upd_r.value();
                                        if (auto committed = disk.commit_append_sync(table_oid,
                                                                                     r->commit_id,
                                                                                     upd.start_row,
                                                                                     upd.count);
                                            committed.contains_error()) {
                                            error(log, "engine::replay: {}", committed.what);
                                        }
                                    }
                                }
                                break;
                            default:
                                break;
                        }
                    }
                    for (const auto& [txn_id, commit_id] : pending_delete_commits) {
                        commit_delete_group(table_oid, txn_id, commit_id);
                    }
                    return core::error_t::no_error();
                };

                {
                    OTB_ZONE_N("engine::replay_wal/system_tables");
                    for (auto& [oid, records] : system_by_oid) {
                        RETURN_IF_ERROR(replay_one(oid, ns_for(oid), records));
                    }
                }

                // pg_class is final only now; earlier namespace answers were against a partial catalog.
                ns_cache.clear();

                // Dropped buckets: a surviving INSERT would resurrect a phantom storage at a recycled oid.
                auto alive_user_oids = disk.alive_user_oids_sync();
                for (auto it = user_by_oid.begin(); it != user_by_oid.end();) {
                    if (alive_user_oids.count(it->first) == 0) {
                        trace(log,
                              "engine::replay: skipping {} WAL records for dropped user oid {}",
                              it->second.size(),
                              static_cast<unsigned>(it->first));
                        it = user_by_oid.erase(it);
                    } else {
                        ++it;
                    }
                }

                // Sequential: a parallel variant TSan-confirmed raced on manager_disk_t::storages_.
                {
                    OTB_ZONE_N("engine::replay_wal/user_tables");
                    for (auto& [oid, records] : user_by_oid) {
                        RETURN_IF_ERROR(replay_one(oid, ns_for(oid), records));
                    }
                }

                uint64_t physical_count = 0;
                for (auto& [oid, records] : system_by_oid) physical_count += records.size();
                for (auto& [oid, records] : user_by_oid) physical_count += records.size();
                if (physical_count > 0) {
                    trace(log,
                          "engine::replay: replayed {} physical WAL records across {} tables",
                          physical_count,
                          system_by_oid.size() + user_by_oid.size());
                }
            }

            RETURN_IF_ERROR(disk.load_user_table_storages_sync());

            // Re-derives a column drop a crash discarded; must run before bootstrap_indexes opens
            // index stores against this schema.
            RETURN_IF_ERROR(disk.reconcile_storage_with_catalog_sync());

            RETURN_IF_ERROR(disk.restore_oid_generator_sync());

            seed.settings = disk.stored_settings_sync();

            // Both commit-clock halves are raised together, from one frontier, so they never disagree.
            VALUE_OR_RETURN(uint64_t reopen_frontier, disk.max_persisted_commit_id_sync());
            for (const auto& r : parts.wal_journal.records()) {
                if (r.is_commit_marker() && r.commit_id > reopen_frontier) {
                    reopen_frontier = r.commit_id;
                }
            }
            seed.commit_frontier = reopen_frontier;
            // From every journaled record, not the committed ones: a rolled-back or interrupted transaction's id
            // reissued here would let the new transaction's COMMIT marker commit the old records too. Nor below the
            // reservation: index files can hold stamps the journal never saw.
            seed.txn_id_high_water = parts.txn_id_high_water;
            VALUE_OR_RETURN(seed.txn_id_reserved_until,
                            services::disk::read_txn_id_reservation(parts.resource, disk.path_db()));
            if (seed.txn_id_reserved_until != 0 && seed.txn_id_reserved_until - 1 > seed.txn_id_high_water) {
                seed.txn_id_high_water = seed.txn_id_reserved_until - 1;
            }

            // Recovers pg_class rows tombstoned by a pre-crash DROP TABLE that never removed the .otbx.
            auto dropped_oids = disk.scan_dropped_oids_sync();
            if (!dropped_oids.empty()) {
                const auto db_root = disk.path_db();
                for (const auto& row : dropped_oids) {
                    auto base = db_root / std::to_string(static_cast<unsigned>(row.namespace_oid)) /
                                std::to_string(static_cast<unsigned>(row.oid));
                    disk.register_dropped_storage_sync(row.oid, row.delete_id, base / "table.otbx");
                    index.mark_table_dropped_sync(row.oid, row.delete_id);
                }
                // on_horizon_advanced can't be called inline (not yet running); arm flags for the first commit.
                seed.disk_has_dropped = true;
                seed.index_has_dropped = true;
                trace(log,
                      "engine::bootstrap: rebuilt {} dropped storage/index entries from pg_class",
                      dropped_oids.size());
            }

            RETURN_IF_ERROR(bootstrap_indexes(parts, token));
            return seed;
        }

    } // namespace

    core::result_wrapper_t<engine_t> open_engine(std::pmr::memory_resource* resource,
                                                 schedulers_t schedulers,
                                                 const configuration::config& config,
                                                 log_t& log,
                                                 components::planner::primitives_t primitives) {
        OTB_ZONE_N("engine::open_engine");
        RETURN_IF_ERROR(refuse_host_arguments(resource, schedulers, log));
        VALUE_OR_RETURN(auto parts, prepare_parts(resource, config, log));
        const services::bootstrap_token_t token{};
        if (auto err = spawn_managers(*parts, schedulers, config); err.contains_error()) {
            error(parts->log, "engine::spawn REFUSED: {}", err.what);
            return err;
        }
        // Catalog, WAL replay, oid/commit clocks, tombstones and indexes; the pools are not running yet.
        auto seed = bootstrap_parts(*parts, token);
        if (seed.has_error()) {
            error(parts->log, "engine::bootstrap REFUSED: {}", seed.error().what);
            return seed.error();
        }
        if (auto err = spawn_dispatcher(*parts, config, primitives, std::move(seed.value()), token);
            err.contains_error()) {
            error(parts->log, "engine::spawn REFUSED: {}", err.what);
            return err;
        }
        // Only replay needs them; the running engine never reads the journal back.
        {
            OTB_ZONE_N("engine::release_wal_records");
            parts->wal_journal.clear();
            parts->commit_ids.clear();
        }
        {
            OTB_ZONE_N("engine::start_pools");
            parts->schedulers.exec->start();
            parts->schedulers.general->start();
            parts->schedulers.disk->start();
        }
        trace(parts->log, "engine::start complete");
        return engine_t{std::move(parts)};
    }

    engine_t::~engine_t() { shutdown(); }

    actor_zeta::actor::address_t engine_t::dispatcher_address() const noexcept { return parts_->dispatcher->address(); }
    actor_zeta::actor::address_t engine_t::disk_address() const noexcept { return parts_->disk->address(); }

    void engine_t::shutdown() noexcept {
        OTB_ZONE_N("engine::shutdown");
        if (parts_ == nullptr) {
            return;
        }
        auto& log = parts_->log;
        trace(log, "engine::shutdown");
        auto* resource = parts_->resource;
        const components::session::session_id_t session;

        auto [_close, closed] =
            actor_zeta::otterbrix::send(parts_->dispatcher->address(),
                                        &services::dispatcher::manager_dispatcher_t::begin_shutdown);
        actor_zeta::otterbrix::wait_ready(closed);

        auto [_quiet, quiet] =
            actor_zeta::otterbrix::send(parts_->wal->address(),
                                        &services::wal::manager_wal_replicate_t::stop_auto_checkpoint,
                                        session);
        actor_zeta::otterbrix::wait_ready(quiet);

        auto checkpoint_node = components::logical_plan::make_node_checkpoint(resource);
        auto [_cp, checkpointed] = actor_zeta::otterbrix::send(
            parts_->dispatcher->address(),
            &services::dispatcher::manager_dispatcher_t::execute_plan,
            session,
            components::logical_plan::execution_plan_t{resource,
                                                       checkpoint_node,
                                                       components::logical_plan::make_parameter_node(resource)});
        // No caller can be answered from here, so a failed checkpoint is logged.
        auto cursor = actor_zeta::otterbrix::wait_ready(checkpointed);
        if (!cursor) {
            error(log,
                  "engine::shutdown , the shutdown checkpoint answered NO cursor , whether the journal was folded "
                  "into storage is unknown");
        } else if (cursor->is_error()) {
            error(log,
                  "engine::shutdown , the shutdown checkpoint FAILED , the journal is NOT folded into storage and "
                  "the next start replays it: {}",
                  cursor->get_error().what);
        } else {
            trace(log, "engine::shutdown: checkpoint complete");
        }

        parts_->stop_loops();
        parts_->schedulers.general->stop();
        parts_->schedulers.exec->stop();
        parts_->schedulers.disk->stop();
        parts_.reset();
    }

} // namespace services::engine
