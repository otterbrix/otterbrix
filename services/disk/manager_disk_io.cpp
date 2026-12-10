#include "manager_disk_impl.hpp"

#include <core/file/list_dir.hpp>
#include <core/tracy/tracy.hpp>

#include <algorithm>
#include <cassert>
#include <charconv>
#include <filesystem>

namespace services::disk {

    using namespace core::filesystem;
    namespace catalog = components::catalog;
    using namespace detail;

    void manager_disk_t::set_manager_wal_sync(const bootstrap_t& boot, actor_zeta::address_t address) {
        // Fanned into every agent, bootstrap-only; the manager itself keeps no copy.
        for (auto& agent : agents_) {
            agent_disk_t::bootstrap_t{*agent, boot}.set_manager_wal(address);
        }
    }

    void manager_disk_t::create_agent(int count_agents) {
        // Roles align with pool_idx_for_oid: slot 0 = CATALOG, slots 1..N-1 = USER_POOL.
        // A cursor names its agent in its top 8 bits (agent_disk_t::mint_cursor_).
        assert(count_agents < 256 && "a disk has at most 256 agents");
        for (int i = 0; i < count_agents; i++) {
            const std::size_t slot = agents_.size();
            auto name_agent = "agent_disk_" + std::to_string(slot + 1);
            trace(log_, "manager_disk create_agent : {}", name_agent);
            const agent_role_t role = (slot == 0) ? agent_role_t::CATALOG : agent_role_t::USER_POOL;
            auto agent = actor_zeta::spawn<agent_disk_t>(resource(), config_.path, log_, role, slot);
            agents_.emplace_back(std::move(agent));
        }
    }

    manager_disk_t::unique_future<wal::id_t>
    manager_disk_t::checkpoint_all(session_id_t session, wal::id_t current_wal_id, uint64_t compact_watermark) {
        trace(log_,
              "manager_disk_t::checkpoint_all , session : {} , wal_id : {} , compact_watermark : {}",
              session.data(),
              current_wal_id,
              compact_watermark);

        // Each agent returns min(prev_checkpoint_wal_id_) over its entries (max() sentinel if it owns none).
        std::pmr::vector<unique_future<checkpoint_result_t>> agent_futures{resource()};
        agent_futures.reserve(agents_.size());
        for (auto& agent_ptr : agents_) {
            auto [needs_sched, fut] = actor_zeta::otterbrix::send(agent_ptr->address(),
                                                                  &agent_disk_t::checkpoint_inner,
                                                                  session,
                                                                  current_wal_id,
                                                                  uint64_t{compact_watermark});
            if (needs_sched) {
                scheduler_disk_->enqueue(agent_ptr.get());
            }
            agent_futures.emplace_back(std::move(fut));
        }

        wal::id_t min_prev_id = std::numeric_limits<wal::id_t>::max();
        uint64_t deferred = 0;
        uint64_t rewritten = 0;
        uint64_t advanced = 0;
        for (auto& f : agent_futures) {
            auto agent_result = co_await std::move(f);
            min_prev_id = std::min(min_prev_id, agent_result.min_prev_checkpoint_wal_id);
            deferred += agent_result.deferred;
            rewritten += agent_result.rewritten;
            advanced += agent_result.advanced;
        }

        if (deferred > 0) {
            // Observed as boundaries 31/55/55/135 with one truncation deleting nothing: a deferred entry's prev doesn't
            // move, pinning the WAL floor -- structurally safe, but must not be silent or the WAL grows every round
            // while every health line reports success. Two log levels since a round that rewrote nothing means the WAL
            // only grows if it repeats, while one that rewrote something with an entry waiting is the ordinary steady
            // state of a busy database.
            const auto floor_reported = static_cast<std::uint64_t>(min_prev_id);
            if (rewritten == 0) {
                warn(log_,
                     "manager_disk_t::checkpoint_all , session : {} , the round rewrote NOTHING and deferred {} "
                     "entr{} ({} unchanged advanced) — the WAL floor stays at {} and cannot move past the "
                     "deferred tables this round",
                     session.data(),
                     deferred,
                     deferred == 1 ? "y" : "ies",
                     advanced,
                     floor_reported);
            } else {
                info(log_,
                     "manager_disk_t::checkpoint_all , session : {} , the round deferred {} entr{} and rewrote {} "
                     "({} unchanged advanced) — the WAL floor is held at {} by the deferred tables",
                     session.data(),
                     deferred,
                     deferred == 1 ? "y" : "ies",
                     rewritten,
                     advanced,
                     floor_reported);
            }
        }

        if (!agents_.empty()) {
            // The sentinel means "no entry reported a floor", not "no entry was checkpointed"; it survives as max()
            // only when the agents own nothing checkpointable, so report 0 instead of handing truncate_before max().
            const bool wal_floor_reported = (min_prev_id != std::numeric_limits<wal::id_t>::max());

            trace(log_,
                  "manager_disk_t::checkpoint_all complete , rewritten : {} , advanced : {} , deferred : {}",
                  rewritten,
                  advanced,
                  deferred);
            if (!wal_floor_reported) {
                co_return wal::id_t{0};
            }
            co_return min_prev_id;
        }

        trace(log_, "manager_disk_t::checkpoint_all complete (no agents)");
        co_return wal::id_t{0};
    }

    manager_disk_t::unique_future<void> manager_disk_t::vacuum_all(session_id_t session,
                                                                   uint64_t lowest_active_start_time) {
        trace(log_, "manager_disk_t::vacuum_all , session : {}", session.data());

        std::pmr::vector<unique_future<void>> agent_futures{resource()};
        agent_futures.reserve(agents_.size());
        for (auto& agent_ptr : agents_) {
            auto [needs_sched, fut] = actor_zeta::otterbrix::send(agent_ptr->address(),
                                                                  &agent_disk_t::vacuum_inner,
                                                                  session,
                                                                  lowest_active_start_time);
            if (needs_sched) {
                scheduler_disk_->enqueue(agent_ptr.get());
            }
            agent_futures.emplace_back(std::move(fut));
        }

        for (auto& f : agent_futures) {
            co_await std::move(f);
        }

        trace(log_, "manager_disk_t::vacuum_all complete");
        co_return;
    }

    namespace {

        // A directory named by a number: a database, table or index directory, or what a crash left of one.
        [[nodiscard]] core::error_t collect_named_directories(const std::filesystem::path& directory,
                                                              int depth,
                                                              std::pmr::vector<components::catalog::oid_t>& out,
                                                              std::pmr::memory_resource* resource) {
            std::error_code ec;
            for (std::filesystem::directory_iterator it(directory, ec), end; !ec && it != end; it.increment(ec)) {
                if (!it->is_directory(ec) || ec) {
                    continue;
                }
                const auto name = it->path().filename().string();
                std::uint32_t number = 0;
                const auto [last, parsed] = std::from_chars(name.data(), name.data() + name.size(), number);
                if (parsed == std::errc{} && last == name.data() + name.size()) {
                    out.push_back(components::catalog::oid_t{number});
                }
                if (depth > 1) {
                    RETURN_IF_ERROR(collect_named_directories(it->path(), depth - 1, out, resource));
                }
            }
            if (ec) {
                return core::error_t{core::error_code_t::io_error,
                                     std::pmr::string{"the directory " + directory.string() +
                                                          " could not be listed, so the oids its entries name are "
                                                          "unknown: " +
                                                          ec.message(),
                                                      resource}};
            }
            return core::error_t::no_error();
        }

    } // namespace

    manager_disk_t::unique_future<core::error_t> manager_disk_t::reclaim_oids(session_id_t session,
                                                                              wal::id_t current_wal_id,
                                                                              wal::id_t oldest_retained_wal_id,
                                                                              uint64_t lowest_active_start_time) {
        std::pmr::vector<unique_future<std::pmr::vector<components::catalog::oid_t>>> agent_futures{resource()};
        agent_futures.reserve(agents_.size());
        for (auto& agent_ptr : agents_) {
            auto [needs_sched, fut] =
                actor_zeta::otterbrix::send(agent_ptr->address(), &agent_disk_t::oids_in_use_inner, session);
            if (needs_sched) {
                scheduler_disk_->enqueue(agent_ptr.get());
            }
            agent_futures.emplace_back(std::move(fut));
        }
        std::pmr::vector<components::catalog::oid_t> in_use{resource()};
        for (auto& f : agent_futures) {
            auto named = co_await std::move(f);
            in_use.insert(in_use.end(), named.begin(), named.end());
        }
        // <path>/<database>/<table>/table.otbx and <path>/<table>/<index>/
        if (!config_.path.empty()) {
            if (auto listed = collect_named_directories(config_.path, 2, in_use, resource()); listed.contains_error()) {
                co_return listed;
            }
        }

        // Nothing below awaits, so no oid is handed out between the scans above and the install.
        // a transaction that started before the oldest active one has ended: what it named is in the scans above
        std::erase_if(oid_outstanding_, [lowest_active_start_time](const auto& entry) {
            return entry.second < lowest_active_start_time;
        });
        for (const auto& [oid, start_time] : oid_outstanding_) {
            in_use.push_back(oid);
        }
        in_use.insert(in_use.end(), oid_claimed_.begin(), oid_claimed_.end());
        std::sort(in_use.begin(), in_use.end());
        in_use.erase(std::unique(in_use.begin(), in_use.end()), in_use.end());

        oid_free_set_t next{resource()};
        next.assign(std::pmr::vector<oid_span_t>(oid_free_.spans(), resource()));
        next.rebuild(in_use, components::catalog::FIRST_USER_OID, oid_gen_.peek(), current_wal_id);
        next.release(oldest_retained_wal_id);
        if (auto persisted = persist_oid_free_set(resource(), config_.path, next.spans()); persisted.contains_error()) {
            co_return persisted;
        }
        oid_free_ = std::move(next);
        co_return core::error_t::no_error();
    }

    manager_disk_t::unique_future<void>
    manager_disk_t::maybe_cleanup_many(execution_context_t /*ctx*/,
                                       std::pmr::vector<components::catalog::oid_t> table_oids,
                                       uint64_t compact_watermark) {
        // Each table_oid routes to its owning agent so the threshold check + compact stays mailbox-serialized per oid.
        std::pmr::vector<unique_future<void>> agent_futures{resource()};
        agent_futures.reserve(table_oids.size());
        for (const auto table_oid : table_oids) {
            if (table_oid == components::catalog::INVALID_OID) {
                continue;
            }
            if (agents_.empty()) {
                break;
            }
            const std::size_t pool_idx = pool_idx_for_oid(table_oid, agents_.size());
            auto& agent = agents_[pool_idx];
            auto [needs_sched, fut] = actor_zeta::otterbrix::send(agent->address(),
                                                                  &agent_disk_t::maybe_cleanup_inner,
                                                                  table_oid,
                                                                  uint64_t{compact_watermark});
            if (needs_sched) {
                scheduler_disk_->enqueue(agent.get());
            }
            agent_futures.emplace_back(std::move(fut));
        }
        for (auto& f : agent_futures) {
            co_await std::move(f);
        }

        co_return;
    }

    void adopt_catalog_identities(std::vector<components::table::column_definition_t>& columns,
                                  const std::vector<components::table::column_definition_t>& catalog_columns) {
        for (size_t position = 0; position < columns.size() && position < catalog_columns.size(); ++position) {
            auto& col = columns[position];
            const auto& def = catalog_columns[position];
            if (col.attoid() == components::catalog::INVALID_OID && def.attoid() != components::catalog::INVALID_OID) {
                col.set_attoid(def.attoid());
            }
            col.set_dropped_at(def.dropped_at());
        }
    }

    void remove_create_stump(const std::filesystem::path& otbx_path, bool existed_before) {
        if (existed_before) {
            return;
        }
        std::error_code stump_ec;
        if (std::filesystem::exists(otbx_path, stump_ec) && !stump_ec &&
            std::filesystem::file_size(otbx_path, stump_ec) == 0 && !stump_ec) {
            std::filesystem::remove(otbx_path, stump_ec);
        }
    }

    core::error_t manager_disk_t::create_storage_disk_sync(const bootstrap_t& boot,
                                                           components::catalog::oid_t table_oid,
                                                           components::catalog::oid_t /*database_oid*/,
                                                           std::vector<components::table::column_definition_t> columns,
                                                           const std::filesystem::path& otbx_path,
                                                           bool is_computed) {
        OTB_ZONE_N("manager_disk::create_storage_disk_sync");
        trace(log_,
              "manager_disk_t::create_storage_disk_sync , oid : {} , path : {}",
              static_cast<unsigned>(table_oid),
              otbx_path.string());
        // Only the owning agent opens a .otbx: closing a second handle in this process would drop its WRITE_LOCK.
        if (agents_.empty()) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"create_storage_disk_sync: no disk agents to own oid " +
                                                      std::to_string(static_cast<unsigned>(table_oid)),
                                                  resource()});
        }

        {
            bool needs_identity = false;
            for (const auto& col : columns) {
                if (col.attoid() == components::catalog::INVALID_OID) {
                    needs_identity = true;
                    break;
                }
            }
            if (needs_identity) {
                std::unordered_set<components::catalog::oid_t> wanted;
                wanted.insert(table_oid);
                auto cols_by_relid = collect_catalog_columns_sync(boot, wanted);
                auto found = cols_by_relid.find(table_oid);
                if (found != cols_by_relid.end()) {
                    adopt_catalog_identities(columns, found->second);
                }
            }
        }
        const std::size_t pool_idx_c = pool_idx_for_oid(table_oid, agents_.size());
        trace(log_,
              "manager_disk_t::create_storage_disk_sync: create oid={} pool_idx={} path={}",
              static_cast<unsigned>(table_oid),
              pool_idx_c,
              otbx_path.string());
        // Decided before the call can change it, separating a stump this create just made from a file already on disk.
        std::error_code pre_ec;
        const bool existed_before = std::filesystem::exists(otbx_path, pre_ec) && !pre_ec;

        // false is not a refusal: the agent already owns the oid.
        const auto created = agent_disk_t::bootstrap_t{*agents_[pool_idx_c], boot}.create(table_oid,
                                                                                          std::move(columns),
                                                                                          otbx_path,
                                                                                          is_computed);
        if (!created.has_error()) {
            return core::error_t::no_error();
        }
        remove_create_stump(otbx_path, existed_before);
        std::pmr::string message{"create_storage_disk_sync: could not create the .otbx for oid " +
                                     std::to_string(static_cast<unsigned>(table_oid)) + " at " + otbx_path.string() +
                                     ": ",
                                 resource()};
        message += created.error().what;
        return core::error_t(core::error_code_t::io_error, std::move(message));
    }

    core::error_t
    manager_disk_t::load_storage_disk_sync(const bootstrap_t& boot,
                                           components::catalog::oid_t table_oid,
                                           components::catalog::oid_t /*database_oid*/,
                                           const std::filesystem::path& otbx_path,
                                           std::vector<components::table::column_definition_t> catalog_columns) {
        OTB_ZONE_N("manager_disk::load_storage_disk_sync");
        OTB_ZONE_VALUE(static_cast<unsigned>(table_oid));
        trace(log_,
              "manager_disk_t::load_storage_disk_sync , oid : {} , path : {}",
              static_cast<unsigned>(table_oid),
              otbx_path.string());

        // Only the owning agent opens a .otbx: closing a second handle in this process would drop its WRITE_LOCK.
        const std::size_t pool_idx = agents_.empty() ? 0 : pool_idx_for_oid(table_oid, agents_.size());
        trace(log_,
              "manager_disk_t::load_storage_disk_sync: load oid={} pool_idx={} path={}",
              static_cast<unsigned>(table_oid),
              pool_idx,
              otbx_path.string());

        // Pre-read before the SFBM exists; absent and unreadable must answer differently.
        auto read_sidecar_wal_id = [&](const std::filesystem::path& base) -> core::result_wrapper_t<wal::id_t> {
            auto sidecar = base;
            sidecar += ".wal_id";
            std::error_code exists_ec;
            const bool present = std::filesystem::exists(sidecar, exists_ec);
            if (exists_ec) {
                return core::error_t(core::error_code_t::io_error,
                                     std::pmr::string{"load_storage_disk_sync: cannot stat the checkpoint sidecar " +
                                                          sidecar.string() + ": " + exists_ec.message(),
                                                      resource()});
            }
            if (!present) {
                return wal::id_t{0};
            }
            std::ifstream f(sidecar, std::ios::binary);
            uint64_t v = 0;
            if (f && f.read(reinterpret_cast<char*>(&v), sizeof(v)) &&
                f.gcount() == static_cast<std::streamsize>(sizeof(v))) {
                return wal::id_t{v};
            }
            return core::error_t(
                core::error_code_t::data_corruption,
                std::pmr::string{"load_storage_disk_sync: the checkpoint sidecar " + sidecar.string() +
                                     " exists but does not hold a wal id, so this table's checkpoint floor is "
                                     "unknown — it is NOT never-checkpointed. The table opens with the floor marked "
                                     "unreadable and its WAL records are not replayed; both files are left "
                                     "byte-identical, and the next committed checkpoint rewrites the sidecar.",
                                 resource()});
        };

        // Resolved before any open: system tables pass the builtin schema; user tables' columns come from pg_attribute.
        bool is_computed = false;
        if (catalog_columns.empty() && table_oid >= components::catalog::FIRST_USER_OID) {
            std::unordered_set<components::catalog::oid_t> wanted{table_oid};
            auto resolved = collect_catalog_columns_sync(boot, wanted);
            if (auto it = resolved.find(table_oid); it != resolved.end()) {
                catalog_columns = std::move(it->second);
            }
            // Computed (relkind='g') tables have a legitimately empty schema; resolving relkind opens a young one
            // schema-less.
            if (catalog_columns.empty()) {
                // Assuming "regular" on a failed relkind read would silently drop a checkpointed table's dynamic-schema
                // semantics.
                auto relkind_r = relkind_for_oid_sync(boot, table_oid);
                if (relkind_r.has_error()) {
                    error(log_,
                          "manager_disk_t::load_storage_disk_sync: could not read the relkind of oid {}: {}",
                          static_cast<unsigned>(table_oid),
                          relkind_r.error().what.c_str());
                    return core::error_t(
                        core::error_code_t::data_corruption,
                        std::pmr::string{"load_storage_disk_sync: the relkind of oid " +
                                             std::to_string(static_cast<unsigned>(table_oid)) +
                                             " could not be read, so " + otbx_path.string() +
                                             " cannot be opened without guessing whether it is a document table; "
                                             "refusing. Nothing was modified: " +
                                             relkind_r.error().what.c_str(),
                                         resource()});
                }
                is_computed = relkind_r.value() == components::catalog::relkind::computed;
            }
        }

        // The agent seeds its checkpoint floor from this; an unreadable one only flags the entry, not the open.
        auto sidecar_r = read_sidecar_wal_id(otbx_path);
        const bool sidecar_readable = !sidecar_r.has_error();
        if (!sidecar_readable) {
            error(log_,
                  "manager_disk_t::load_storage_disk_sync: oid {} comes up with an UNKNOWN checkpoint floor: {}",
                  static_cast<unsigned>(table_oid),
                  sidecar_r.error().what.c_str());
        }
        const auto sidecar_id = sidecar_readable ? sidecar_r.value() : wal::id_t{0};

        // Crash recovery is the two-slot shadow-paged root inside the .otbx; every refusal leaves it byte-identical.
        std::error_code otbx_ec;
        const bool otbx_present = std::filesystem::exists(otbx_path, otbx_ec);
        if (otbx_ec) {
            return core::error_t(
                core::error_code_t::io_error,
                std::pmr::string{"load_storage_disk_sync: cannot stat " + otbx_path.string() + ": " + otbx_ec.message(),
                                 resource()});
        }
        if (!otbx_present) {
            // Callers guard existence, so arriving here means the file vanished between their check and this load.
            return core::error_t(core::error_code_t::data_corruption,
                                 std::pmr::string{"load_storage_disk_sync: " + otbx_path.string() +
                                                      " does not exist (a DISK table's file was expected here; "
                                                      "refusing to create an empty one)",
                                                  resource()});
        }

        // A stray sidecar in the engine-owned namespace makes the on-disk state ambiguous, so it's refused.
        if (auto sidecar_err = verify_otbx_sidecars(otbx_path, resource()); sidecar_err.contains_error()) {
            warn(log_, "load_storage_disk_sync: {}", sidecar_err.what.c_str());
            return sidecar_err;
        }

        // Never-checkpointed = the file's newest root is the CREATE-time header (its size is no tell: write-through
        // fills blocks before any root). A `.wal_id` sidecar recording a real checkpoint contradicts that, so refuse
        // rather than discard it. A young file with no resolved schema just means this walk ran before the catalog
        // knew the table; defer, since the post-replay walk revisits it.
        {
            // An unreadable root is not answered here: the agent's open below refuses it with the per-slot diagnostics.
            auto young =
                components::table::storage::single_file_block_manager_t::file_is_never_checkpointed(otbx_path.string(),
                                                                                                    resource());
            if (!young.has_error() && young.value()) {
                if (sidecar_id > wal::id_t{0}) {
                    return core::error_t(
                        core::error_code_t::data_corruption,
                        std::pmr::string{"load_storage_disk_sync: " + otbx_path.string() +
                                             " carries no checkpointed content (its newest root is the CREATE-time "
                                             "header), but its .wal_id sidecar records a committed checkpoint at "
                                             "wal id " +
                                             std::to_string(static_cast<uint64_t>(sidecar_id)) +
                                             ". The two cannot both be true; refusing to open the table as empty. "
                                             "Both files are left byte-identical.",
                                         resource()});
                }
                if (catalog_columns.empty() && !is_computed) {
                    trace(log_,
                          "manager_disk_t::load_storage_disk_sync: {} is never-checkpointed and the catalog does "
                          "not know oid {} yet — deferring the load until after WAL replay",
                          otbx_path.string(),
                          static_cast<unsigned>(table_oid));
                    return core::error_t::no_error();
                }
            }
        }

        if (agents_.empty()) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"load_storage_disk_sync: no disk agents to own oid " +
                                                      std::to_string(static_cast<unsigned>(table_oid)),
                                                  resource()});
        }
        // The agent logs its own refusal; the manager adds nothing to it.
        auto loaded = agent_disk_t::bootstrap_t{*agents_[pool_idx], boot}.load(table_oid,
                                                                               otbx_path,
                                                                               sidecar_id,
                                                                               sidecar_readable,
                                                                               std::move(catalog_columns),
                                                                               is_computed);
        if (loaded.has_error()) {
            return core::error_t(
                core::error_code_t::data_corruption,
                std::pmr::string{"load_storage_disk_sync: " + otbx_path.string() + " : " + loaded.error().what.c_str(),
                                 resource()});
        }
        return core::error_t::no_error();
    }

    core::error_t verify_otbx_sidecars(const std::filesystem::path& otbx_path, std::pmr::memory_resource* resource) {
        OTB_ZONE_N("manager_disk::verify_otbx_sidecars");
        // The engine owns every name extending the table file's own; this build writes only `.wal_id`/`.tmp`.
        const auto dir = otbx_path.parent_path();
        const auto base = otbx_path.filename().string();
        const std::string wal_id_name = base + ".wal_id";
        const std::string wal_id_tmp_name = wal_id_name + ".tmp";
        auto listed = core::filesystem::list_dir(resource, dir);
        if (listed.has_error()) {
            return core::error_t(
                core::error_code_t::io_error,
                std::pmr::string{"verify_otbx_sidecars: " + std::string(listed.error().what.c_str()), resource});
        }
        for (const auto& entry : listed.value()) {
            const auto name = entry.path.filename().string();
            if (name == base || name == wal_id_name || name == wal_id_tmp_name) {
                continue;
            }
            if (name.rfind(base + ".", 0) == 0) {
                return core::error_t(
                    core::error_code_t::data_corruption,
                    std::pmr::string{"refusing to open " + otbx_path.string() + ": unexpected sidecar '" + name +
                                         "' sits next to the table file. This build (A7.5) recovers solely from "
                                         "the two-slot root inside the .otbx and writes only the .wal_id sidecar; "
                                         "a leftover backup or quarantine file from an earlier build makes the "
                                         "on-disk state ambiguous. Nothing was modified — remove or archive '" +
                                         entry.path.string() + "' and reopen.",
                                     resource});
            }
        }
        return core::error_t::no_error();
    }

    core::result_wrapper_t<wal::id_t>
    manager_disk_t::peek_checkpoint_wal_id_from_disk(const bootstrap_t& boot,
                                                     components::catalog::oid_t table_oid,
                                                     components::catalog::oid_t database_oid) {
        OTB_ZONE_N("manager_disk::peek_checkpoint_wal_id_from_disk");
        // A loaded entry carries the floor its own load read; an unreadable sidecar means an unknown floor, not 0.
        if (const auto* entry = boot_entry(boot, table_oid); entry != nullptr) {
            if (!entry->table_storage.checkpoint_wal_id_known()) {
                return core::error_t(
                    core::error_code_t::data_corruption,
                    std::pmr::string{"peek_checkpoint_wal_id_from_disk: oid " +
                                         std::to_string(static_cast<unsigned>(table_oid)) +
                                         " was loaded over a checkpoint sidecar that holds no wal id; "
                                         "its floor is unknown and replaying this table would re-apply "
                                         "records the checkpointed file already holds",
                                     resource()});
            }
            return entry->table_storage.checkpoint_wal_id();
        }
        // Not a fallback: answering 0 on every read failure would tell the replay filter "never checkpointed" wrongly.
        if (table_oid == components::catalog::INVALID_OID) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"peek_checkpoint_wal_id_from_disk: asked for the checkpoint floor "
                                                  "of INVALID_OID; there is no table to answer about",
                                                  resource()});
        }
        if (database_oid == components::catalog::INVALID_OID) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"peek_checkpoint_wal_id_from_disk: the catalog does not name the "
                                                  "namespace of oid " +
                                                      std::to_string(static_cast<unsigned>(table_oid)) +
                                                      ", so its sidecar cannot be located — which is not the same as "
                                                      "no sidecar existing",
                                                  resource()});
        }
        auto sidecar = config_.path / std::to_string(static_cast<unsigned>(database_oid)) /
                       std::to_string(static_cast<unsigned>(table_oid)) / "table.otbx.wal_id";
        std::error_code exists_ec;
        const bool present = std::filesystem::exists(sidecar, exists_ec);
        if (exists_ec) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"peek_checkpoint_wal_id_from_disk: cannot stat " + sidecar.string() +
                                                      ": " + exists_ec.message(),
                                                  resource()});
        }
        if (!present) {
            return wal::id_t{0};
        }
        std::ifstream f(sidecar, std::ios::binary);
        uint64_t v = 0;
        if (f && f.read(reinterpret_cast<char*>(&v), sizeof(v)) &&
            static_cast<std::streamsize>(sizeof(v)) == f.gcount()) {
            return wal::id_t{v};
        }
        return core::error_t(core::error_code_t::data_corruption,
                             std::pmr::string{"peek_checkpoint_wal_id_from_disk: the checkpoint sidecar " +
                                                  sidecar.string() +
                                                  " exists but does not hold a wal id; its checkpoint floor is "
                                                  "unknown and replaying this table would re-apply records the "
                                                  "checkpointed file already holds",
                                              resource()});
    }

    core::error_t manager_disk_t::load_storage_for_wal_replay_sync(const bootstrap_t& boot,
                                                                   components::catalog::oid_t table_oid,
                                                                   components::catalog::oid_t database_oid) {
        if (has_storage(boot, table_oid) || table_oid == components::catalog::INVALID_OID ||
            database_oid == components::catalog::INVALID_OID) {
            return core::error_t::no_error();
        }
        auto otbx_path = config_.path / std::to_string(static_cast<unsigned>(database_oid)) /
                         std::to_string(static_cast<unsigned>(table_oid)) / "table.otbx";
        std::error_code otbx_ec;
        const bool otbx_present = std::filesystem::exists(otbx_path, otbx_ec);
        if (otbx_ec) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"load_storage_for_wal_replay_sync: cannot stat " +
                                                      otbx_path.string() + ": " + otbx_ec.message(),
                                                  resource()});
        }
        if (!otbx_present) {
            // Legal here: replay can run ahead of a checkpoint, synthesising the storage from the chunk instead.
            return core::error_t::no_error();
        }
        // Must not be swallowed into a warn, or replay would synthesise over unreachable committed rows.
        if (auto err = load_storage_disk_sync(boot, table_oid, database_oid, otbx_path, {}); err.contains_error()) {
            error(log_,
                  "load_storage_for_wal_replay_sync: failed to load {}: {}",
                  otbx_path.string(),
                  err.what.c_str());
            return err;
        }
        return core::error_t::no_error();
    }

} // namespace services::disk
