#include "catalog_template.hpp"
#include "manager_disk_impl.hpp"
#include "oid_reservation.hpp"

#include <components/casts/cast_registry.hpp>
#include <components/casts/default_casts.hpp>
#include <components/catalog/ddl_metadata_builder.hpp>
#include <components/catalog/information_schema.hpp>
#include <components/vector/vector_operations.hpp>
#include <core/file/list_dir.hpp>
#include <core/file/local_file_system.hpp>
#include <core/tracy/tracy.hpp>

#include <algorithm>

#include <cassert>
#include <charconv>

namespace services::disk {

    using namespace core::filesystem;
    namespace catalog = components::catalog;
    using namespace detail;

    namespace {
        namespace wk = components::catalog::well_known_oid;

        // Present while a fresh catalog is being created: its files are not durable yet, so an open that finds it
        // discards the directory and creates the catalog again.
        constexpr const char* catalog_creating_marker = "catalog.creating";

        [[nodiscard]] core::error_t sync_directory(std::pmr::memory_resource* resource,
                                                   const std::filesystem::path& directory) {
            local_file_system_t fs;
            auto handle = open_file(fs, directory, file_flags::READ);
            if (handle == nullptr || !file_sync(fs, *handle)) {
                return core::error_t(core::error_code_t::io_error,
                                     std::pmr::string{"bootstrap REFUSED , the directory " + directory.string() +
                                                          " could not be fsynced",
                                                      resource});
            }
            return core::error_t::no_error();
        }

        [[nodiscard]] core::error_t create_durable_marker(std::pmr::memory_resource* resource,
                                                          const std::filesystem::path& marker) {
            local_file_system_t fs;
            auto handle = open_file(fs, marker, file_flags::WRITE | file_flags::FILE_CREATE_NEW);
            if (handle == nullptr || !file_sync(fs, *handle)) {
                return core::error_t(
                    core::error_code_t::io_error,
                    std::pmr::string{"bootstrap REFUSED , the marker " + marker.string() + " could not be created",
                                     resource});
            }
            handle.reset();
            RETURN_IF_ERROR(sync_directory(resource, marker.parent_path()));
            return sync_directory(resource, marker.parent_path().parent_path());
        }

        // The chunk a scan of `col_indices` fills: data[i] holds col_indices[i].
        std::pmr::vector<components::types::complex_logical_type>
        read_types(const components::table::data_table_t& table,
                   const std::vector<components::table::storage_index_t>& col_indices,
                   std::pmr::memory_resource* resource) {
            std::pmr::vector<components::types::complex_logical_type> types(resource);
            types.reserve(col_indices.size());
            for (const auto& column : col_indices) {
                types.push_back(table.columns()[column.primary_index()].type());
            }
            return types;
        }

        // The on-disk checkpoint floor (`<otbx>.wal_id`) the agent's checkpoint writes; the catch-up writes it
        // itself because it checkpoints outside the agent. Staged, fsynced and renamed over the live sidecar.
        std::filesystem::path checkpoint_sidecar_path(const std::filesystem::path& otbx_path) {
            auto p = otbx_path;
            p += ".wal_id";
            return p;
        }

        std::filesystem::path checkpoint_sidecar_staging_path(const std::filesystem::path& otbx_path) {
            auto p = checkpoint_sidecar_path(otbx_path);
            p += ".tmp";
            return p;
        }

        core::error_t write_checkpoint_sidecar(std::pmr::memory_resource* resource,
                                               const std::filesystem::path& otbx_path,
                                               wal::id_t wal_id) {
            const auto sidecar_path = checkpoint_sidecar_path(otbx_path);
            const auto tmp_path = checkpoint_sidecar_staging_path(otbx_path);
            core::filesystem::local_file_system_t fs;
            std::error_code rm_ec;
            std::filesystem::remove(tmp_path, rm_ec);
            auto tmp = core::filesystem::open_file(fs,
                                                   tmp_path,
                                                   core::filesystem::file_flags::WRITE |
                                                       core::filesystem::file_flags::FILE_CREATE_NEW);
            if (tmp == nullptr) {
                return core::error_t(
                    core::error_code_t::io_error,
                    std::pmr::string{"write_checkpoint_sidecar: could not open " + tmp_path.string(), resource});
            }
            auto v = static_cast<std::uint64_t>(wal_id);
            const auto written = tmp->write(&v, sizeof(v));
            if (!written.complete || written.bytes_written != sizeof(v) || !tmp->sync()) {
                tmp.reset();
                std::filesystem::remove(tmp_path, rm_ec);
                return core::error_t(
                    core::error_code_t::io_error,
                    std::pmr::string{"write_checkpoint_sidecar: " + sidecar_path.string() + " was NOT updated",
                                     resource});
            }
            tmp.reset();
            if (!core::filesystem::move_files(fs, tmp_path, sidecar_path)) {
                std::filesystem::remove(tmp_path, rm_ec);
                return core::error_t(core::error_code_t::io_error,
                                     std::pmr::string{"write_checkpoint_sidecar: the rename over " +
                                                          sidecar_path.string() + " was refused",
                                                      resource});
            }
            return core::error_t::no_error();
        }

        struct ns_seed_row_t {
            components::catalog::oid_t oid;
            std::string_view name;
        };
        struct type_seed_row_t {
            components::catalog::oid_t oid;
            std::string_view name;
            components::types::logical_type type;
        };
        struct pseudo_type_seed_row_t {
            components::catalog::oid_t oid;
            std::string_view name;
            std::int16_t typlen;
        };

        ns_seed_row_t builtin_database_row() { return {wk::main_database, wk::main_database_name}; }

        std::vector<ns_seed_row_t> builtin_namespace_rows() {
            return {
                {wk::pg_catalog_namespace, "pg_catalog"},
                {wk::public_namespace, "public"},
                {wk::information_schema_namespace, "information_schema"},
            };
        }

        std::vector<type_seed_row_t> builtin_type_rows() {
            using LT = components::types::logical_type;
            return {
                {wk::boolean_type, "bool", LT::BOOLEAN},
                {wk::blob_type, "bytea", LT::BLOB},
                {wk::int64_type, "int8", LT::BIGINT},
                {wk::int16_type, "int2", LT::SMALLINT},
                {wk::int32_type, "int4", LT::INTEGER},
                {wk::string_type, "text", LT::TEXT},
                {wk::oid_type, "oid", LT::OID},
                {wk::regclass_type, "regclass", LT::REGCLASS},
                {wk::regtype_type, "regtype", LT::REGTYPE},
                {wk::regnamespace_type, "regnamespace", LT::REGNAMESPACE},
                {wk::regrole_type, "regrole", LT::REGROLE},
                {wk::regproc_type, "regproc", LT::REGPROC},
                {wk::regprocedure_type, "regprocedure", LT::REGPROCEDURE},
                {wk::float32_type, "float4", LT::FLOAT},
                {wk::float64_type, "float8", LT::DOUBLE},
                {wk::date_type, "date", LT::DATE},
                {wk::time_type, "time", LT::TIME},
                {wk::timestamp_type, "timestamp", LT::TIMESTAMP},
                {wk::timestamp_tz_type, "timestamptz", LT::TIMESTAMP_TZ},
                {wk::interval_type, "interval", LT::INTERVAL},
                {wk::time_tz_type, "timetz", LT::TIME_TZ},
                {wk::numeric_type, "numeric", LT::DECIMAL},
                {wk::uuid_type, "uuid", LT::UUID},
                {wk::int8_type, "int1", LT::TINYINT},
                {wk::uint8_type, "uint1", LT::UTINYINT},
                {wk::uint16_type, "uint2", LT::USMALLINT},
                {wk::uint32_type, "uint4", LT::UINTEGER},
                {wk::uint64_type, "uint8", LT::UBIGINT},
                {wk::int128_type, "int16", LT::HUGEINT},
                {wk::uint128_type, "uint16", LT::UHUGEINT},
            };
        }

        struct cast_seed_row_t {
            components::catalog::oid_t source;
            components::catalog::oid_t target;
            char castcontext;
        };

        components::catalog::oid_t cast_type_oid(const components::types::complex_logical_type& type) {
            using LT = components::types::logical_type;
            if (type.type() == LT::TEXT || type.type() == LT::STRING_LITERAL) {
                return components::catalog::INVALID_OID;
            }
            const auto identity = components::catalog::pg_attribute_type_of(type, components::catalog::INVALID_OID);
            return identity.attndims == 0 ? identity.atttypid : components::catalog::INVALID_OID;
        }

        std::vector<cast_seed_row_t> builtin_cast_rows(std::pmr::memory_resource* resource) {
            components::casts::cast_registry_t registry(resource);
            components::casts::register_default_casts(registry);
            std::vector<cast_seed_row_t> rows;
            registry.for_each_simple_cast([&rows](const components::types::complex_logical_type& source,
                                                  const components::types::complex_logical_type& target,
                                                  const components::casts::cast_entry& entry) {
                const auto source_oid = cast_type_oid(source);
                const auto target_oid = cast_type_oid(target);
                if (source_oid != components::catalog::INVALID_OID && target_oid != components::catalog::INVALID_OID) {
                    rows.push_back({source_oid, target_oid, components::casts::castcontext_of(entry.level)});
                }
            });
            std::sort(rows.begin(), rows.end(), [](const cast_seed_row_t& left, const cast_seed_row_t& right) {
                return left.source != right.source ? left.source < right.source : left.target < right.target;
            });
            return rows;
        }

        // The pseudo-types a built-in's pg_proc rows name (proc_arguments.hpp), as PostgreSQL 18 pg_type.dat has them.
        std::vector<pseudo_type_seed_row_t> pseudo_type_rows() {
            return {
                {wk::any_pseudo_type, "any", 4},
                {wk::anyarray_pseudo_type, "anyarray", -1},
                {wk::anyelement_pseudo_type, "anyelement", 4},
                {wk::anyenum_pseudo_type, "anyenum", 4},
                {wk::anycompatible_pseudo_type, "anycompatible", 4},
                {wk::anycompatiblearray_pseudo_type, "anycompatiblearray", -1},
            };
        }
    } // namespace

    core::error_t manager_disk_t::bootstrap_system_tables_sync(const bootstrap_t& boot) {
        OTB_ZONE_N("disk::bootstrap::system_tables");
        const auto sys_db_oid = catalog::well_known_oid::main_database;
        const std::filesystem::path sys_dir = config_.path / std::to_string(static_cast<unsigned>(sys_db_oid));
        const std::filesystem::path marker = sys_dir / catalog_creating_marker;
        std::error_code probe_ec;
        if (std::filesystem::exists(marker, probe_ec)) {
            warn(log_, "bootstrap: the creation of {} was interrupted; creating the catalog again", sys_dir.string());
            std::filesystem::remove_all(sys_dir, probe_ec);
        }
#ifdef DEV_MODE
        if (!probe_ec && !std::filesystem::exists(sys_dir, probe_ec) && !probe_ec &&
            restore_catalog_template(sys_dir)) {
            trace(log_, "bootstrap: {} copied from the catalog template", sys_dir.string());
        }
#endif
        // A fresh catalog is written with its syncs deferred: every file once, then one fsync each.
        const bool fresh = !probe_ec && !std::filesystem::exists(sys_dir, probe_ec) && !probe_ec;
        if (probe_ec) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"bootstrap REFUSED , the pg_catalog directory " + sys_dir.string() +
                                                      " could not be examined: " + probe_ec.message(),
                                                  resource()});
        }
        std::error_code dir_ec;
        std::filesystem::create_directories(sys_dir, dir_ec);
        if (dir_ec) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"bootstrap REFUSED , the pg_catalog directory " + sys_dir.string() +
                                                      " could not be created: " + dir_ec.message(),
                                                  resource()});
        }
        struct create_sync_mode_scope_t {
            manager_disk_t& manager;
            const bootstrap_t& boot;
            void set(components::table::storage::sync_mode_t mode) {
                for (auto& agent : manager.agents_) {
                    agent_disk_t::bootstrap_t{*agent, boot}.set_create_sync_mode(mode);
                }
            }
            ~create_sync_mode_scope_t() { set(components::table::storage::sync_mode_t::immediate); }
        } create_sync_mode{*this, boot};
        if (fresh) {
            RETURN_IF_ERROR(create_durable_marker(resource(), marker));
            create_sync_mode.set(components::table::storage::sync_mode_t::deferred);
        }

        auto has_builtin_seed_rows = [](catalog::oid_t tbl_oid) {
            return tbl_oid == catalog::well_known_oid::pg_settings_table || tbl_oid == pg_database_oid ||
                   tbl_oid == pg_namespace_oid_tbl || tbl_oid == pg_type_oid || tbl_oid == pg_proc_oid ||
                   tbl_oid == pg_cast_oid || tbl_oid == wk::pg_authid_table;
        };

        auto rows_in_sync = [&](catalog::oid_t tbl_oid) -> std::uint64_t {
            auto* entry = boot_entry(boot, tbl_oid);
            if (entry == nullptr) {
                return 0;
            }
            return entry->table_storage.table().calculate_size();
        };

        auto bootstrap_one = [&](const components::catalog::system_table_def_t& def) -> core::result_wrapper_t<bool> {
            const auto tbl_oid = def.relation_oid;
            OTB_ZONE_N("disk::bootstrap::system_table");
            OTB_ZONE_VALUE(static_cast<unsigned>(tbl_oid));
            if (boot_entry(boot, tbl_oid) != nullptr) {
                return false;
            }
            bool needs_seeding = false;
            const auto otbx = table_otbx_path(config_.path, sys_db_oid, tbl_oid);
            {
                std::error_code table_dir_ec;
                std::filesystem::create_directories(otbx.parent_path(), table_dir_ec);
                if (table_dir_ec) {
                    return core::error_t(core::error_code_t::io_error,
                                         std::pmr::string{"bootstrap REFUSED , the directory of system table " +
                                                              std::string(def.name) +
                                                              " could not be created: " + table_dir_ec.message(),
                                                          resource()});
                }
                std::error_code exists_ec;
                if (std::filesystem::exists(otbx, exists_ec)) {
                    trace(log_,
                          "manager_disk_t::bootstrap_system_tables_sync loading : {} oid={}",
                          std::string(def.name),
                          static_cast<unsigned>(tbl_oid));
                    if (auto err = load_storage_disk_sync(boot, tbl_oid, otbx, def.columns, /*is_computed=*/false);
                        err.contains_error()) {
                        error(log_,
                              "bootstrap REFUSED , system table {} oid={} could not be opened: {}",
                              std::string(def.name),
                              static_cast<unsigned>(tbl_oid),
                              err.what.c_str());
                        return core::error_t(core::error_code_t::io_error,
                                             std::pmr::string{"a pg_catalog system table could not be opened, "
                                                              "refusing to start: " +
                                                                  std::string(err.what.c_str()),
                                                              resource()});
                    }
                    // A crash before first-checkpoint leaves an empty file treated as fresh for the 5 builtin tables.
                    needs_seeding = has_builtin_seed_rows(tbl_oid) && rows_in_sync(tbl_oid) == 0;
                } else {
                    trace(log_,
                          "manager_disk_t::bootstrap_system_tables_sync creating disk : {} oid={}",
                          std::string(def.name),
                          static_cast<unsigned>(tbl_oid));
                    if (auto create_err =
                            create_storage_disk_sync(boot, tbl_oid, def.columns, otbx, /*is_computed=*/false);
                        create_err.contains_error()) {
                        error(log_,
                              "bootstrap REFUSED , system table {} oid={} could not be created: {}",
                              std::string(def.name),
                              static_cast<unsigned>(tbl_oid),
                              create_err.what.c_str());
                        return core::error_t(core::error_code_t::io_error,
                                             std::pmr::string{"a pg_catalog system table could not be created, "
                                                              "refusing to start: " +
                                                                  std::string(create_err.what.c_str()),
                                                              resource()});
                    }
                    needs_seeding = true;
                }
            }
            return needs_seeding;
        };

        // Builtin rows gather here per table and land a chunk at a time: an append costs far more than a row.
        std::pmr::unordered_map<catalog::oid_t, data_chunk_t> pending_seeds{resource()};

        // txn 0: a builtin row is committed the moment it lands, so it needs no commit stamp.
        auto append_pending = [&](catalog::oid_t tbl_oid, std::string_view tbl_name) {
            auto pending = pending_seeds.find(tbl_oid);
            if (pending == pending_seeds.end()) {
                return;
            }
            if (auto seeded = apply_journalled_append(resource(),
                                                      boot_entry(boot, tbl_oid),
                                                      tbl_oid,
                                                      catalog::system_column_attoids(resource(), tbl_oid),
                                                      pending->second,
                                                      components::table::transaction_data::committed());
                seeded.has_error()) {
                error(log_,
                      "bootstrap , builtin rows for system table {} oid={} were not written: {}",
                      std::string(tbl_name),
                      static_cast<unsigned>(tbl_oid),
                      seeded.error().what.c_str());
            }
            pending_seeds.erase(pending);
        };

        // The rows reach the table by the require_seeded that counts them.
        auto seed_row = [&](catalog::oid_t tbl_oid, std::string_view tbl_name, const data_chunk_t& rows) {
            constexpr auto capacity = components::vector::DEFAULT_VECTOR_CAPACITY;
            if (auto full = pending_seeds.find(tbl_oid);
                full != pending_seeds.end() && full->second.size() + rows.size() > capacity) {
                append_pending(tbl_oid, tbl_name);
            }
            auto& pending = pending_seeds.try_emplace(tbl_oid, resource(), rows.types(), capacity).first->second;
            for (uint64_t column = 0; column < rows.column_count(); ++column) {
                components::vector::vector_ops::copy(rows.data[column],
                                                     pending.data[column],
                                                     rows.size(),
                                                     0,
                                                     pending.size());
            }
            pending.set_cardinality(pending.size() + rows.size());
        };

        auto require_seeded =
            [&](catalog::oid_t tbl_oid, std::string_view tbl_name, std::uint64_t expected) -> core::error_t {
            append_pending(tbl_oid, tbl_name);
            const auto seeded = rows_in_sync(tbl_oid);
            if (seeded != expected) {
                error(log_,
                      "bootstrap REFUSED , system table {} oid={} kept {} of the {} builtin rows it was seeded with",
                      std::string(tbl_name),
                      static_cast<unsigned>(tbl_oid),
                      seeded,
                      expected);
                return core::error_t(core::error_code_t::io_error,
                                     std::pmr::string{"a pg_catalog system table could not be seeded, refusing to "
                                                      "start: " +
                                                          std::string(tbl_name),
                                                      resource()});
            }
            return core::error_t::no_error();
        };

        std::unordered_set<catalog::oid_t> freshly_created;

        // pg_settings must bootstrap first — seeding elsewhere reads the timezone via append_sync.
        if (const auto* settings_def = catalog::find_system_table(pg_settings_oid)) {
            VALUE_OR_RETURN(const bool settings_fresh, bootstrap_one(*settings_def));
            if (settings_fresh) {
                freshly_created.insert(catalog::well_known_oid::pg_settings_table);
                catalog::session_catalog_t defaults;
                for (const auto& def : catalog::all_settings()) {
                    auto value = catalog::current_setting_value(defaults, def.id, resource());
                    auto canonical = catalog::canonical_setting_value(def.id, value, resource());
                    assert(!canonical.has_error() && "a built-in default that the setting itself refuses");
                    auto row = make_row(resource(), settings_def->columns, [&](data_chunk_t& chunk, auto*) {
                        chunk.set_value(0, 0, def.catalog_name);
                        chunk.set_value(1, 0, std::string_view(canonical.value().data(), canonical.value().size()));
                    });
                    seed_row(catalog::well_known_oid::pg_settings_table, settings_def->name, row);
                }
                RETURN_IF_ERROR(require_seeded(catalog::well_known_oid::pg_settings_table,
                                               settings_def->name,
                                               catalog::all_settings().size()));
            }
            // pg_settings is append-only, so this reads what SET last wrote, or the seed.
            for (const auto& def : catalog::all_settings()) {
                VALUE_OR_RETURN(auto stored, read_setting_sync(boot, def.catalog_name));
                if (stored.empty()) {
                    continue;
                }
                if (auto err = catalog::set_setting(stored_catalog_, def.id, stored, resource());
                    err.contains_error()) {
                    warn(log_, "bootstrap: stored catalog refused {} = '{}': {}", def.sql_name, stored, err.what);
                }
            }
        }

        for (const auto& def : components::catalog::all_system_tables()) {
            VALUE_OR_RETURN(const bool fresh, bootstrap_one(def));
            if (fresh) {
                freshly_created.insert(def.relation_oid);
            }
        }

        {
            const bool self_rows_missing = [&] {
                if (freshly_created.count(pg_class_oid) != 0) {
                    return true;
                }
                auto classes = read_pg_class_sync(boot);
                return !classes.has_error() && classes.value().relkind_of(pg_class_oid) == '\0';
            }();
            const bool self_rows_catch_up = self_rows_missing && freshly_created.count(pg_class_oid) == 0;
            if (self_rows_missing) {
                if (const auto* cls_def = catalog::find_system_table(pg_class_oid)) {
                    const auto before = rows_in_sync(pg_class_oid);
                    std::uint64_t written = 0;
                    for (const auto& def : catalog::all_system_tables()) {
                        const char relkind_ch = def.relkind;
                        auto row = make_row(resource(), cls_def->columns, [&](data_chunk_t& chunk, auto*) {
                            chunk.set_value(0, 0, def.relation_oid);
                            chunk.set_value(1, 0, def.name);
                            chunk.set_value(2, 0, def.namespace_oid);
                            chunk.set_value(3, 0, std::string_view{&relkind_ch, 1});
                            chunk.set_value(4, 0, std::string_view{"d"}); // disk-backed
                            chunk.set_value(catalog::pg_class_col::reltype, 0, def.row_type_oid);
                            chunk.set_value(catalog::pg_class_col::relispartition, 0, false);
                        });
                        seed_row(pg_class_oid, cls_def->name, row);
                        ++written;
                    }
                    RETURN_IF_ERROR(require_seeded(pg_class_oid, cls_def->name, before + written));
                }
                if (const auto* att_def = catalog::find_system_table(pg_attribute_oid)) {
                    const auto before = rows_in_sync(pg_attribute_oid);
                    std::uint64_t written = 0;
                    for (const auto& def : catalog::all_system_tables()) {
                        std::int32_t attnum = 0;
                        for (const auto& col : def.columns) {
                            ++attnum;
                            // The attoid storage numbers the column by (all_system_tables).
                            const catalog::oid_t attoid = col.attoid();
                            const auto att_type = catalog::pg_attribute_type_of(col.type(), catalog::INVALID_OID);
                            const std::string typspec = catalog::encode_type_spec(col.type());
                            auto row = make_row(resource(), att_def->columns, [&](data_chunk_t& chunk, auto*) {
                                namespace att = catalog::pg_attribute_col;
                                chunk.set_value(att::attoid, 0, attoid);
                                chunk.set_value(att::attrelid, 0, def.relation_oid);
                                chunk.set_value(att::attname, 0, std::string_view{col.name()});
                                chunk.set_value(att::atttypid, 0, att_type.atttypid);
                                chunk.set_value(att::attnum, 0, attnum);
                                chunk.set_value(att::attnotnull, 0, col.is_not_null());
                                chunk.set_value(att::atthasdefault, 0, false); // system columns carry none
                                chunk.set_value(att::attisdropped, 0, false);
                                chunk.set_value(att::atttypspec, 0, std::string_view{typspec});
                                chunk.set_value(att::added_at_commit_id, 0, std::int64_t{0});
                                chunk.set_value(att::dropped_at_commit_id, 0, std::int64_t{0});
                                chunk.set_value(att::atttypmod, 0, att_type.atttypmod);
                                chunk.set_value(att::attndims, 0, att_type.attndims);
                            });
                            seed_row(pg_attribute_oid, att_def->name, row);
                            ++written;
                        }
                    }
                    RETURN_IF_ERROR(require_seeded(pg_attribute_oid, att_def->name, before + written));
                }
            }
            if (self_rows_catch_up) {
                for (const auto tbl_oid : {pg_class_oid, pg_attribute_oid}) {
                    auto* entry = boot_entry(boot, tbl_oid);
                    if (entry != nullptr) {
                        auto cp_r = entry->table_storage.checkpoint();
                        if (cp_r.has_error()) {
                            error(log_,
                                  "manager_disk bootstrap: catalog self-row checkpoint failed for oid={}",
                                  static_cast<unsigned>(tbl_oid));
                            return cp_r.error();
                        }
                    }
                }
            }
        }

        // main's information_schema views a catalog bootstrapped by an older otterbrix lacks (a view appended to
        // system_views() since): written as a fresh catalog writes them, under the same OIDs, then checkpointed.
        if (freshly_created.count(pg_namespace_oid_tbl) == 0) {
            // A catalog older than information_schema has no row for its namespace: write it before the views,
            // which are rows of that namespace (a fresh bootstrap writes it too).
            bool namespace_read_failed = false;
            const bool namespace_present = [&] {
                auto* entry = boot_entry(boot, pg_namespace_oid_tbl);
                if (entry == nullptr) {
                    return false;
                }
                auto& table = entry->table_storage.table();
                if (table.column_count() == 0 || table.calculate_size() == 0) {
                    return false;
                }
                core::pmr::otterbrix_resource scan_resource;
                std::vector<components::table::storage_index_t> col_indices;
                col_indices.emplace_back(static_cast<int64_t>(0));
                components::table::table_scan_state scan_state(&scan_resource);
                table.initialize_scan(scan_state, col_indices, components::table::transaction_data::committed());
                auto chunk_types = read_types(table, col_indices, &scan_resource);
                while (true) {
                    components::vector::data_chunk_t chunk(&scan_resource,
                                                           chunk_types,
                                                           components::vector::DEFAULT_VECTOR_CAPACITY);
                    table.scan(chunk, scan_state);
                    if (scan_state.table_state.has_error()) {
                        namespace_read_failed = true;
                        return false;
                    }
                    if (chunk.size() == 0) {
                        break;
                    }
                    for (uint64_t i = 0; i < chunk.size(); ++i) {
                        if (!chunk.is_null(0, i) &&
                            chunk.get_value<catalog::oid_t>(0, i) == wk::information_schema_namespace) {
                            return true;
                        }
                    }
                }
                return false;
            }();
            if (namespace_read_failed) {
                warn(log_, "bootstrap , main information_schema catch-up skipped , pg_namespace could not be read");
            } else {
                if (!namespace_present) {
                    auto writes = catalog::build_create_namespace_writes(resource(),
                                                                         "information_schema",
                                                                         wk::information_schema_namespace,
                                                                         wk::main_database);
                    std::unordered_map<catalog::oid_t, std::uint64_t> expected;
                    for (auto& write : writes) {
                        auto& rows = expected.try_emplace(write.table_oid, rows_in_sync(write.table_oid)).first->second;
                        rows += write.row.size();
                        seed_row(write.table_oid, catalog::find_system_table(write.table_oid)->name, write.row);
                    }
                    for (const auto& [table_oid, rows] : expected) {
                        RETURN_IF_ERROR(require_seeded(table_oid, catalog::find_system_table(table_oid)->name, rows));
                        if (auto* entry = boot_entry(boot, table_oid); entry != nullptr) {
                            auto cp_r = entry->table_storage.checkpoint();
                            if (cp_r.has_error()) {
                                error(
                                    log_,
                                    "manager_disk bootstrap: information_schema namespace checkpoint failed for oid={}",
                                    static_cast<unsigned>(table_oid));
                                return cp_r.error();
                            }
                        }
                    }
                }
                const auto views = catalog::information_schema_views();
                std::vector<bool> missing;
                missing.reserve(views.size());
                bool any_missing = false;
                const auto classes = read_pg_class_sync(boot);
                for (const auto& view : views) {
                    const catalog::oid_t view_oid{static_cast<unsigned>(catalog::FIRST_INFORMATION_SCHEMA_OID) +
                                                  static_cast<std::uint32_t>(view.oid_offset)};
                    const bool absent = !classes.has_error() && classes.value().relkind_of(view_oid) == '\0';
                    missing.push_back(absent);
                    any_missing = any_missing || absent;
                }
                for (std::size_t index = 0; index < views.size(); ++index) {
                    if (missing[index]) {
                        continue;
                    }
                    const catalog::oid_t view_oid{static_cast<unsigned>(catalog::FIRST_INFORMATION_SCHEMA_OID) +
                                                  static_cast<std::uint32_t>(views[index].oid_offset)};
                    RETURN_IF_ERROR(refresh_information_schema_view_sync(boot,
                                                                         wk::main_database_name,
                                                                         wk::main_database,
                                                                         views[index].name,
                                                                         view_oid));
                }
                if (auto* rewrite_entry = boot_entry(boot, wk::pg_rewrite_table); rewrite_entry != nullptr) {
                    auto cp_r = rewrite_entry->table_storage.checkpoint();
                    if (cp_r.has_error()) {
                        error(
                            log_,
                            "manager_disk bootstrap: information_schema body refresh checkpoint failed for pg_rewrite");
                        return cp_r.error();
                    }
                }
                if (any_missing) {
                    const auto demand = catalog::information_schema_oid_demand();
                    std::vector<catalog::oid_t> view_oids;
                    view_oids.reserve(demand);
                    for (std::size_t index = 0; index < demand; ++index) {
                        view_oids.push_back(
                            catalog::oid_t{static_cast<unsigned>(catalog::FIRST_INFORMATION_SCHEMA_OID) +
                                           static_cast<std::uint32_t>(index)});
                    }
                    VALUE_OR_RETURN(auto view_batch,
                                    catalog::oid_batch_t::make(resource(), std::move(view_oids), demand));
                    VALUE_OR_RETURN(auto writes,
                                    catalog::build_information_schema_writes(resource(),
                                                                             wk::main_database_name,
                                                                             wk::main_database,
                                                                             wk::information_schema_namespace,
                                                                             view_batch,
                                                                             missing));
                    std::unordered_map<catalog::oid_t, std::uint64_t> expected;
                    for (auto& write : writes) {
                        auto& rows = expected.try_emplace(write.table_oid, rows_in_sync(write.table_oid)).first->second;
                        rows += write.row.size();
                        seed_row(write.table_oid, catalog::find_system_table(write.table_oid)->name, write.row);
                    }
                    for (const auto& [table_oid, rows] : expected) {
                        RETURN_IF_ERROR(require_seeded(table_oid, catalog::find_system_table(table_oid)->name, rows));
                        if (auto* entry = boot_entry(boot, table_oid); entry != nullptr) {
                            auto cp_r = entry->table_storage.checkpoint();
                            if (cp_r.has_error()) {
                                error(
                                    log_,
                                    "manager_disk bootstrap: information_schema catch-up checkpoint failed for oid={}",
                                    static_cast<unsigned>(table_oid));
                                return cp_r.error();
                            }
                        }
                    }
                }
            }
        }

        // pg_catalog PostgreSQL compatibility views (pg_tables / pg_views / pg_matviews). Built like the
        // information_schema views, and the same startup path adds them to older catalogs.
        auto catch_up_pg_catalog_views = [&]() -> core::error_t {
            const auto views = catalog::pg_catalog_views();
            std::vector<bool> missing;
            missing.reserve(views.size());
            bool any_missing = false;
            const auto classes = read_pg_class_sync(boot);
            for (const auto& view : views) {
                const catalog::oid_t view_oid{static_cast<unsigned>(catalog::FIRST_PG_CATALOG_VIEW_OID) +
                                              static_cast<std::uint32_t>(view.oid_offset)};
                const bool absent = !classes.has_error() && classes.value().relkind_of(view_oid) == '\0';
                missing.push_back(absent);
                any_missing = any_missing || absent;
            }
            if (any_missing) {
                const auto demand = catalog::pg_catalog_view_oid_demand();
                std::vector<catalog::oid_t> view_oids;
                view_oids.reserve(demand);
                for (std::size_t index = 0; index < demand; ++index) {
                    view_oids.push_back(catalog::oid_t{static_cast<unsigned>(catalog::FIRST_PG_CATALOG_VIEW_OID) +
                                                       static_cast<std::uint32_t>(index)});
                }
                VALUE_OR_RETURN(auto view_batch, catalog::oid_batch_t::make(resource(), std::move(view_oids), demand));
                VALUE_OR_RETURN(auto writes,
                                catalog::build_pg_catalog_views_writes(resource(),
                                                                       catalog::well_known_oid::pg_catalog_namespace,
                                                                       view_batch,
                                                                       missing));
                std::unordered_map<catalog::oid_t, std::uint64_t> expected;
                for (auto& write : writes) {
                    auto& rows = expected.try_emplace(write.table_oid, rows_in_sync(write.table_oid)).first->second;
                    rows += write.row.size();
                    seed_row(write.table_oid, catalog::find_system_table(write.table_oid)->name, write.row);
                }
                for (const auto& [table_oid, rows] : expected) {
                    RETURN_IF_ERROR(require_seeded(table_oid, catalog::find_system_table(table_oid)->name, rows));
                    if (auto* entry = boot_entry(boot, table_oid); entry != nullptr) {
                        if (auto cp_r = entry->table_storage.checkpoint(); cp_r.has_error()) {
                            return cp_r.error();
                        }
                    }
                }
            }

            return core::error_t::no_error();
        };

        if (freshly_created.empty() ||
            freshly_created == std::unordered_set<catalog::oid_t>{catalog::well_known_oid::pg_settings_table}) {
            if (freshly_created.count(catalog::well_known_oid::pg_settings_table)) {
                constexpr auto settings_oid = catalog::well_known_oid::pg_settings_table;
                auto* entry = boot_entry(boot, settings_oid);
                if (entry != nullptr) {
                    auto cp_r = entry->table_storage.checkpoint();
                    if (cp_r.has_error()) {
                        error(log_, "manager_disk bootstrap: pg_settings checkpoint failed (rules 2/9)");
                        return cp_r.error();
                    }
                }
            }
            if (freshly_created.size() <= 1) {
                RETURN_IF_ERROR(catch_up_pg_catalog_views());
                return core::error_t::no_error();
            }
        }

        trace(log_,
              "manager_disk_t::bootstrap_system_tables_sync : seeding well-known rows for {} fresh tables",
              freshly_created.size());

        const auto pg_catalog_ns_oid = catalog::well_known_oid::pg_catalog_namespace;

        if (freshly_created.count(pg_database_oid)) {
            if (auto* def = catalog::find_system_table(pg_database_oid)) {
                const auto db = builtin_database_row();
                auto row = make_row(resource(), def->columns, [&](data_chunk_t& chunk, auto*) {
                    chunk.set_value(0, 0, db.oid);
                    chunk.set_value(1, 0, db.name);
                    chunk.set_value(2, 0, std::string_view{});
                });
                seed_row(pg_database_oid, def->name, row);
                RETURN_IF_ERROR(require_seeded(pg_database_oid, def->name, 1));
            }
        }

        // PostgreSQL's bootstrap superuser: every attribute but the connection limit.
        if (freshly_created.count(wk::pg_authid_table)) {
            const catalog::role_attributes_t superuser{true, true, true, true, true, true, true, -1};
            auto row = catalog::make_pg_authid_row(resource(), wk::bootstrap_role, wk::default_role_name, superuser);
            const auto* def = catalog::find_system_table(wk::pg_authid_table);
            seed_row(wk::pg_authid_table, def->name, row);
            RETURN_IF_ERROR(require_seeded(wk::pg_authid_table, def->name, 1));
        }

        if (freshly_created.count(pg_namespace_oid_tbl)) {
            if (auto* def = catalog::find_system_table(pg_namespace_oid_tbl)) {
                std::uint64_t written = 0;
                for (const auto& nrow : builtin_namespace_rows()) {
                    auto row = make_row(resource(), def->columns, [&](data_chunk_t& chunk, auto*) {
                        chunk.set_value(0, 0, nrow.oid);
                        chunk.set_value(1, 0, nrow.name);
                        chunk.set_value(2, 0, wk::main_database);
                    });
                    seed_row(pg_namespace_oid_tbl, def->name, row);
                    ++written;
                }
                RETURN_IF_ERROR(require_seeded(pg_namespace_oid_tbl, def->name, written));
            }
        }

        if (freshly_created.count(pg_type_oid)) {
            if (auto* def = catalog::find_system_table(pg_type_oid)) {
                std::uint64_t written = 0;
                for (const auto& trow : builtin_type_rows()) {
                    const auto attributes = catalog::pg_type_attributes_of(trow.type, catalog::INVALID_OID);
                    auto row =
                        catalog::make_pg_type_row(resource(), trow.oid, trow.name, pg_catalog_ns_oid, {}, attributes);
                    seed_row(pg_type_oid, def->name, row);
                    ++written;
                    const std::string array_name = "_" + std::string{trow.name};
                    auto array_row = catalog::make_pg_type_row(resource(),
                                                               attributes.typarray,
                                                               array_name,
                                                               pg_catalog_ns_oid,
                                                               {},
                                                               catalog::array_pg_type_attributes(trow.oid));
                    seed_row(pg_type_oid, def->name, array_row);
                    ++written;
                }
                for (const auto& pseudo : pseudo_type_rows()) {
                    const catalog::pg_type_attributes_t attributes{pseudo.typlen,
                                                                   pseudo.typlen > 0,
                                                                   'p',
                                                                   'P',
                                                                   catalog::INVALID_OID,
                                                                   catalog::INVALID_OID,
                                                                   catalog::INVALID_OID};
                    auto row = catalog::make_pg_type_row(resource(),
                                                         pseudo.oid,
                                                         std::string{pseudo.name},
                                                         pg_catalog_ns_oid,
                                                         {},
                                                         attributes);
                    seed_row(pg_type_oid, def->name, row);
                    ++written;
                }
                // Every system table's row type, as PostgreSQL has one for each catalog.
                for (const auto& table : catalog::all_system_tables()) {
                    auto attributes =
                        catalog::pg_type_attributes_of(components::types::logical_type::STRUCT, table.relation_oid);
                    attributes.typarray = table.row_array_oid;
                    const std::string relname{table.name};
                    auto row = catalog::make_pg_type_row(resource(),
                                                         table.row_type_oid,
                                                         relname,
                                                         pg_catalog_ns_oid,
                                                         {},
                                                         attributes);
                    seed_row(pg_type_oid, def->name, row);
                    auto array_row = catalog::make_pg_type_row(resource(),
                                                               table.row_array_oid,
                                                               "_" + relname,
                                                               pg_catalog_ns_oid,
                                                               {},
                                                               catalog::array_pg_type_attributes(table.row_type_oid));
                    seed_row(pg_type_oid, def->name, array_row);
                    written += 2;
                }
                RETURN_IF_ERROR(require_seeded(pg_type_oid, def->name, written));
            }
        }

        if (freshly_created.count(pg_proc_oid)) {
            if (auto* def = catalog::find_system_table(pg_proc_oid)) {
                VALUE_OR_RETURN(const auto procs, catalog::builtin_procs(resource()));
                std::uint64_t written = 0;
                for (const auto& proc : procs) {
                    for (const auto& proc_row : proc.rows) {
                        // test_proc_arguments pins that every built-in row stays below FIRST_USER_OID.
                        const catalog::oid_t oid{static_cast<unsigned>(catalog::FIRST_BUILTIN_PROC_OID) +
                                                 static_cast<std::uint32_t>(written)};
                        auto row = catalog::make_pg_proc_row(
                            resource(),
                            catalog::pg_proc_row_t{oid, proc.name, pg_catalog_ns_oid, -1, &proc_row});
                        seed_row(pg_proc_oid, def->name, row);
                        ++written;
                    }
                }
                RETURN_IF_ERROR(require_seeded(pg_proc_oid, def->name, written));
            }
        }

        if (freshly_created.count(pg_cast_oid)) {
            if (auto* def = catalog::find_system_table(pg_cast_oid)) {
                const auto casts = builtin_cast_rows(resource());
                for (std::size_t i = 0; i < casts.size(); ++i) {
                    auto row = catalog::make_pg_cast_row(
                        resource(),
                        catalog::oid_t{static_cast<unsigned>(catalog::FIRST_BUILTIN_CAST_OID) +
                                       static_cast<std::uint32_t>(i)},
                        casts[i].source,
                        casts[i].target,
                        casts[i].castcontext,
                        catalog::castmethod::function);
                    seed_row(pg_cast_oid, def->name, row);
                }
                RETURN_IF_ERROR(require_seeded(pg_cast_oid, def->name, casts.size()));
            }
        }

        // main's information_schema views, with the namespace that holds them; after the tables whose rows they add
        // to have been seeded.
        if (freshly_created.count(pg_namespace_oid_tbl)) {
            const auto demand = catalog::information_schema_oid_demand();
            std::vector<catalog::oid_t> view_oids;
            view_oids.reserve(demand);
            for (std::size_t index = 0; index < demand; ++index) {
                view_oids.push_back(catalog::oid_t{static_cast<unsigned>(catalog::FIRST_INFORMATION_SCHEMA_OID) +
                                                   static_cast<std::uint32_t>(index)});
            }
            VALUE_OR_RETURN(auto view_batch, catalog::oid_batch_t::make(resource(), std::move(view_oids), demand));
            auto writes = catalog::build_information_schema_writes(resource(),
                                                                   wk::main_database_name,
                                                                   wk::main_database,
                                                                   wk::information_schema_namespace,
                                                                   view_batch);
            std::unordered_map<catalog::oid_t, std::uint64_t> expected;
            for (auto& write : writes) {
                auto& rows = expected.try_emplace(write.table_oid, rows_in_sync(write.table_oid)).first->second;
                rows += write.row.size();
                seed_row(write.table_oid, catalog::find_system_table(write.table_oid)->name, write.row);
            }
            for (const auto& [table_oid, rows] : expected) {
                RETURN_IF_ERROR(require_seeded(table_oid, catalog::find_system_table(table_oid)->name, rows));
            }
        }

        RETURN_IF_ERROR(catch_up_pg_catalog_views());

        for (auto tbl_oid : freshly_created) {
            auto* entry = boot_entry(boot, tbl_oid);
            if (entry != nullptr) {
                auto cp_r = entry->table_storage.checkpoint();
                if (cp_r.has_error()) {
                    error(log_,
                          "manager_disk bootstrap: catalog table oid={} checkpoint failed (rules 2/9)",
                          static_cast<unsigned>(tbl_oid));
                    return cp_r.error();
                }
            }
        }
        if (fresh) {
            for (auto& agent : agents_) {
                RETURN_IF_ERROR(agent_disk_t::bootstrap_t{*agent, boot}.make_durable());
            }
            for (auto tbl_oid : freshly_created) {
                RETURN_IF_ERROR(sync_directory(resource(), sys_dir / std::to_string(static_cast<unsigned>(tbl_oid))));
            }
            RETURN_IF_ERROR(sync_directory(resource(), sys_dir));
            std::error_code remove_ec;
            if (!std::filesystem::remove(marker, remove_ec) || remove_ec) {
                return core::error_t(
                    core::error_code_t::io_error,
                    std::pmr::string{"bootstrap REFUSED , the marker " + marker.string() + " could not be removed",
                                     resource()});
            }
            RETURN_IF_ERROR(sync_directory(resource(), sys_dir));
#ifdef DEV_MODE
            publish_catalog_template(sys_dir);
#endif
        }
        return core::error_t::no_error();
    }

    core::error_t manager_disk_t::restore_oid_generator_sync(const bootstrap_t& boot) {
        OTB_ZONE_N("disk::bootstrap::restore_oid_generator");
        // agents_[0] (catalog agent) owns all catalog SFBM entries; scans below run pre-scheduler, single-threaded.
        if (agents_.empty()) {
            trace(log_, "manager_disk_t::restore_oid_generator_sync : no catalog agent, skipping");
            return core::error_t::no_error();
        }

        components::catalog::oid_t high_water{static_cast<unsigned>(components::catalog::FIRST_USER_OID) - 1};
        core::pmr::otterbrix_resource scan_resource;

        for (const auto& tbl : catalog::all_system_tables()) {
            const auto tbl_oid = tbl.relation_oid;
            auto* entry = boot_entry(boot, tbl_oid);
            if (entry == nullptr) {
                continue;
            }
            auto& table = entry->table_storage.table();
            if (table.column_count() == 0 || table.calculate_size() == 0) {
                continue;
            }
            // OID guards pg_settings, whose id_col 0 is a name string, not an oid.
            const std::uint64_t id_col = (tbl_oid == catalog::well_known_oid::pg_computed_column_table)
                                             ? catalog::pg_computed_column_col::attoid
                                             : 0;
            if (table.columns()[id_col].type().type() != components::types::logical_type::OID) {
                continue;
            }
            std::vector<components::table::storage_index_t> col_indices;
            col_indices.emplace_back(static_cast<int64_t>(id_col));
            components::table::table_scan_state scan_state(&scan_resource);
            table.initialize_scan(scan_state, col_indices, components::table::transaction_data::committed());
            auto chunk_types = read_types(table, col_indices, &scan_resource);

            while (true) {
                components::vector::data_chunk_t chunk(&scan_resource,
                                                       chunk_types,
                                                       components::vector::DEFAULT_VECTOR_CAPACITY);
                table.scan(chunk, scan_state);
                if (chunk.size() == 0) {
                    break;
                }
                for (uint64_t i = 0; i < chunk.size(); i++) {
                    if (chunk.is_null(0, i)) {
                        continue;
                    }
                    const auto seen = chunk.get_value<components::catalog::oid_t>(0, i);
                    if (seen > high_water) {
                        high_water = seen;
                    }
                }
            }
        }

        auto reserved = read_oid_reservation(resource(), config_.path);
        if (reserved.has_error()) {
            return core::error_t(
                reserved.error().type,
                std::pmr::string{"refusing to start: " + std::string{reserved.error().what.c_str()}, resource()});
        }
        oid_reserved_until_ = reserved.value();
        // The last oid a reservation handed out is one below where it ends.
        if (oid_reserved_until_ != components::catalog::INVALID_OID) {
            const components::catalog::oid_t reserved_last{static_cast<unsigned>(oid_reserved_until_) - 1};
            if (reserved_last > high_water) {
                high_water = reserved_last;
            }
        }
        oid_gen_.seed(high_water);
        trace(log_, "manager_disk_t::restore_oid_generator_sync : seeded high_water={}", high_water);

        auto free_set = read_oid_free_set(resource(), config_.path);
        if (free_set.has_error()) {
            return core::error_t(
                free_set.error().type,
                std::pmr::string{"refusing to start: " + std::string{free_set.error().what.c_str()}, resource()});
        }
        oid_free_.assign(std::move(free_set.value()));
        return core::error_t::no_error();
    }

    core::error_t manager_disk_t::refresh_information_schema_view_sync(const bootstrap_t& boot,
                                                                       const std::string& database,
                                                                       catalog::oid_t database_oid,
                                                                       std::string_view view_name,
                                                                       catalog::oid_t view_oid) {
        const auto expected = catalog::information_schema_view_body(database, database_oid, view_name);
        if (expected.empty()) {
            return core::error_t::no_error();
        }
        auto* entry = boot_entry(boot, wk::pg_rewrite_table);
        if (entry == nullptr || entry->table_storage.table().column_count() < 5 ||
            entry->table_storage.table().calculate_size() == 0) {
            return core::error_t::no_error();
        }
        core::pmr::otterbrix_resource scan_resource;
        std::vector<components::table::storage_index_t> col_indices;
        col_indices.emplace_back(static_cast<int64_t>(catalog::pg_rewrite_col::oid));
        col_indices.emplace_back(static_cast<int64_t>(catalog::pg_rewrite_col::ev_class));
        col_indices.emplace_back(static_cast<int64_t>(catalog::pg_rewrite_col::ev_action));
        components::table::table_scan_state scan_state(&scan_resource);
        entry->table_storage.table().initialize_scan(scan_state,
                                                     col_indices,
                                                     components::table::transaction_data::committed());
        auto chunk_types = read_types(entry->table_storage.table(), col_indices, &scan_resource);
        std::pmr::vector<std::int64_t> row_ids(resource());
        catalog::oid_t first_rule_oid = catalog::INVALID_OID;
        bool differs = false;
        while (true) {
            components::vector::data_chunk_t chunk(&scan_resource,
                                                   chunk_types,
                                                   components::vector::DEFAULT_VECTOR_CAPACITY);
            entry->table_storage.table().scan(chunk, scan_state);
            if (chunk.size() == 0) {
                break;
            }
            for (uint64_t i = 0; i < chunk.size(); ++i) {
                if (chunk.is_null(0, i) || chunk.is_null(1, i) || chunk.is_null(2, i)) {
                    continue;
                }
                if (chunk.get_value<catalog::oid_t>(1, i) != view_oid) {
                    continue;
                }
                if (first_rule_oid == catalog::INVALID_OID) {
                    first_rule_oid = chunk.get_value<catalog::oid_t>(0, i);
                }
                const auto body = chunk.get_value<std::string_view>(2, i);
                if (body != expected) {
                    differs = true;
                }
                row_ids.push_back(chunk.row_ids.data<std::int64_t>()[i]);
            }
        }
        if (!differs || row_ids.empty() || first_rule_oid == catalog::INVALID_OID) {
            return core::error_t::no_error();
        }
        RETURN_IF_ERROR(apply_journalled_delete(resource(),
                                                entry,
                                                wk::pg_rewrite_table,
                                                row_ids,
                                                static_cast<uint64_t>(row_ids.size()),
                                                components::table::transaction_data::committed()));
        auto row = catalog::build_view_rewrite_row(resource(),
                                                   first_rule_oid,
                                                   std::string{view_name},
                                                   view_oid,
                                                   catalog::relkind::view,
                                                   expected);
        auto appended = apply_journalled_append(resource(),
                                                entry,
                                                wk::pg_rewrite_table,
                                                catalog::system_column_attoids(resource(), wk::pg_rewrite_table),
                                                row.row,
                                                components::table::transaction_data::committed());
        if (appended.has_error()) {
            return appended.error();
        }
        return core::error_t::no_error();
    }

    core::error_t manager_disk_t::bootstrap_missing_information_schema_views_sync(const bootstrap_t& boot,
                                                                                  wal::id_t checkpoint_wal_id) {
        OTB_ZONE_N("disk::bootstrap::information_schema_views");
        const auto scan_table =
            [&](catalog::oid_t table_oid, const std::vector<std::uint64_t>& columns, auto&& read) -> core::error_t {
            auto* entry = boot_entry(boot, table_oid);
            if (entry == nullptr) {
                return core::error_t::no_error();
            }
            auto& table = entry->table_storage.table();
            if (table.column_count() <= *std::max_element(columns.begin(), columns.end()) ||
                table.calculate_size() == 0) {
                return core::error_t::no_error();
            }
            core::pmr::otterbrix_resource scan_resource;
            std::vector<components::table::storage_index_t> col_indices;
            col_indices.reserve(columns.size());
            for (const auto column : columns) {
                col_indices.emplace_back(static_cast<int64_t>(column));
            }
            components::table::table_scan_state scan_state(&scan_resource);
            table.initialize_scan(scan_state, col_indices, components::table::transaction_data::committed());
            auto chunk_types = read_types(table, col_indices, &scan_resource);
            while (true) {
                components::vector::data_chunk_t chunk(&scan_resource,
                                                       chunk_types,
                                                       components::vector::DEFAULT_VECTOR_CAPACITY);
                table.scan(chunk, scan_state);
                if (scan_state.table_state.has_error()) {
                    return scan_state.table_state.scan_error;
                }
                if (chunk.size() == 0) {
                    break;
                }
                for (uint64_t i = 0; i < chunk.size(); ++i) {
                    read(chunk, i);
                }
            }
            return core::error_t::no_error();
        };

        struct database_row_t {
            catalog::oid_t oid;
            std::string name;
        };
        std::vector<database_row_t> databases;
        if (auto read = scan_table(
                wk::pg_database_table,
                {0, 1, 2},
                [&](const auto& chunk, uint64_t row) {
                    if (chunk.is_null(0, row) || chunk.is_null(1, row) || chunk.is_null(2, row)) {
                        return;
                    }
                    if (!chunk.template get_value<std::string_view>(2, row).empty()) {
                        return; // a connection's database has no information_schema of its own
                    }
                    const auto oid = chunk.template get_value<catalog::oid_t>(0, row);
                    if (oid == wk::main_database) {
                        return;
                    }
                    databases.push_back({oid, std::string{chunk.template get_value<std::string_view>(1, row)}});
                });
            read.contains_error()) {
            // A failed catalog read is not "there is nothing to catch up": start as before this step.
            warn(log_,
                 "bootstrap , information_schema catch-up skipped , pg_database could not be read: {}",
                 read.what.c_str());
            return core::error_t::no_error();
        }
        for (const auto& database : databases) {
            catalog::oid_t namespace_oid = catalog::INVALID_OID;
            if (auto read =
                    scan_table(wk::pg_namespace_table,
                               {0, 1, 2},
                               [&](const auto& chunk, uint64_t row) {
                                   if (namespace_oid != catalog::INVALID_OID || chunk.is_null(0, row) ||
                                       chunk.is_null(1, row) || chunk.is_null(2, row)) {
                                       return;
                                   }
                                   if (chunk.template get_value<catalog::oid_t>(2, row) != database.oid) {
                                       return;
                                   }
                                   if (chunk.template get_value<std::string_view>(1, row) != "information_schema") {
                                       return;
                                   }
                                   namespace_oid = chunk.template get_value<catalog::oid_t>(0, row);
                               });
                read.contains_error()) {
                warn(log_,
                     "bootstrap , information_schema catch-up for database {} skipped , pg_namespace could not be "
                     "read: {}",
                     database.name,
                     read.what.c_str());
                continue;
            }
            if (namespace_oid == catalog::INVALID_OID) {
                continue;
            }
            std::vector<std::string> existing_views;
            if (auto read =
                    scan_table(wk::pg_class_table,
                               {2, 1, 3},
                               [&](const auto& chunk, uint64_t row) {
                                   if (chunk.is_null(0, row) || chunk.is_null(1, row) || chunk.is_null(2, row)) {
                                       return;
                                   }
                                   if (chunk.template get_value<catalog::oid_t>(0, row) != namespace_oid) {
                                       return;
                                   }
                                   const auto kind = chunk.template get_value<std::string_view>(2, row);
                                   if (kind.size() != 1 || kind.front() != 'v') {
                                       return;
                                   }
                                   existing_views.emplace_back(chunk.template get_value<std::string_view>(1, row));
                               });
                read.contains_error()) {
                warn(log_,
                     "bootstrap , information_schema catch-up for database {} skipped , pg_class could not be read: {}",
                     database.name,
                     read.what.c_str());
                continue;
            }
            const auto views = catalog::information_schema_views();
            bool touched_rewrite = false;
            std::vector<bool> include;
            include.reserve(views.size());
            bool any_missing = false;
            for (const auto& view : views) {
                const bool absent =
                    std::find(existing_views.begin(), existing_views.end(), view.name) == existing_views.end();
                include.push_back(absent);
                any_missing = any_missing || absent;
            }
            // The views that exist keep their OIDs; their stored bodies may predate a body change.
            for (const auto& view : views) {
                bool present =
                    std::find(existing_views.begin(), existing_views.end(), view.name) != existing_views.end();
                if (!present) {
                    continue;
                }
                // The existing view's OID is its pg_class row for (namespace_oid, relname).
                catalog::oid_t view_oid = catalog::INVALID_OID;
                RETURN_IF_ERROR(scan_table(wk::pg_class_table, {1, 2, 0}, [&](const auto& chunk, uint64_t row) {
                    if (chunk.is_null(0, row) || chunk.is_null(1, row) || chunk.is_null(2, row)) {
                        return;
                    }
                    if (chunk.template get_value<catalog::oid_t>(1, row) != namespace_oid) {
                        return;
                    }
                    if (chunk.template get_value<std::string_view>(0, row) != view.name) {
                        return;
                    }
                    view_oid = chunk.template get_value<catalog::oid_t>(2, row);
                }));
                if (view_oid == catalog::INVALID_OID) {
                    continue;
                }
                RETURN_IF_ERROR(
                    refresh_information_schema_view_sync(boot, database.name, database.oid, view.name, view_oid));
                touched_rewrite = true;
            }
            if (!any_missing) {
                if (!touched_rewrite) {
                    continue;
                }
            }
            std::vector<catalog::catalog_write_t> writes;
            if (any_missing) {
                const auto demand = catalog::information_schema_oid_demand();
                std::vector<catalog::oid_t> oids;
                oids.reserve(demand);
                while (oids.size() < demand) {
                    const auto oid = oid_gen_.allocate();
                    if (oid == catalog::INVALID_OID) {
                        break;
                    }
                    oids.push_back(oid);
                }
                if (oids.size() < demand) {
                    // Refusing the start would leave no way to run the VACUUM that frees oids.
                    warn(log_,
                         "bootstrap , missing information_schema views of database {} not added , the oid space is "
                         "exhausted",
                         database.name);
                } else {
                    VALUE_OR_RETURN(auto batch, catalog::oid_batch_t::make(resource(), std::move(oids), demand));
                    VALUE_OR_RETURN(writes,
                                    catalog::build_information_schema_writes(resource(),
                                                                             database.name,
                                                                             database.oid,
                                                                             namespace_oid,
                                                                             batch,
                                                                             include));
                }
            }
            std::unordered_map<catalog::oid_t, bool> touched;
            if (touched_rewrite) {
                touched[wk::pg_rewrite_table] = true;
            }
            for (auto& write : writes) {
                auto appended = apply_journalled_append(resource(),
                                                        boot_entry(boot, write.table_oid),
                                                        write.table_oid,
                                                        catalog::system_column_attoids(resource(), write.table_oid),
                                                        write.row,
                                                        components::table::transaction_data::committed());
                if (appended.has_error()) {
                    error(log_,
                          "manager_disk bootstrap: information_schema row for database oid={} was not written: {}",
                          static_cast<unsigned>(database.oid),
                          appended.error().what);
                    return appended.error();
                }
                touched[write.table_oid] = true;
            }
            for (const auto& [table_oid, seen] : touched) {
                static_cast<void>(seen);
                if (auto* entry = boot_entry(boot, table_oid); entry != nullptr) {
                    // The rows were written after replay, so the file already holds every replayed record up to
                    // checkpoint_wal_id: the floor must say so, or the next start replays them again. Never lower
                    // the floor, and write it to the sidecar a restart reads (checkpoint() sets it in memory only).
                    const auto floor = std::max(entry->table_storage.checkpoint_wal_id(), checkpoint_wal_id);
                    auto checkpoint = checkpoint_wal_id > 0 ? entry->table_storage.checkpoint(floor)
                                                            : entry->table_storage.checkpoint();
                    if (checkpoint.has_error()) {
                        error(log_,
                              "manager_disk bootstrap: information_schema catch-up checkpoint failed for oid={}",
                              static_cast<unsigned>(table_oid));
                        return checkpoint.error();
                    }
                    if (checkpoint_wal_id > 0) {
                        RETURN_IF_ERROR(write_checkpoint_sidecar(resource(), entry->otbx_path, floor));
                    }
                }
            }
        }
        return core::error_t::no_error();
    }

    core::result_wrapper_t<std::uint64_t> manager_disk_t::max_persisted_commit_id_sync(const bootstrap_t& boot) {
        OTB_ZONE_N("disk::bootstrap::max_persisted_commit_id");
        // pg_attribute is the only system table carrying commit-id columns.
        constexpr std::size_t kAddedAtCol = catalog::pg_attribute_col::added_at_commit_id;
        constexpr std::size_t kDroppedAtCol = catalog::pg_attribute_col::dropped_at_commit_id;

        auto* entry = boot_entry(boot, pg_attribute_oid);
        if (entry == nullptr || entry->storage == nullptr) {
            return std::uint64_t{0};
        }
        auto& storage = *entry->storage;
        const auto total = storage.total_rows();
        if (total == 0) {
            return std::uint64_t{0};
        }
        auto types = storage.types();
        if (types.size() <= kDroppedAtCol) {
            return std::uint64_t{0};
        }

        core::pmr::otterbrix_resource scan_resource;
        // Reads via the same default-transaction_data path resolve_table takes, folding the backfill's MVCC UPDATE.
        std::pmr::vector<components::vector::data_chunk_t> batches(&scan_resource);
        auto scanned = storage.scan_batched(batches,
                                            /*filter=*/nullptr,
                                            /*limit=*/-1,
                                            /*projected_cols=*/nullptr,
                                            components::table::transaction_data::committed());
        if (scanned.has_error()) {
            return scanned.convert_error<std::uint64_t>();
        }

        std::uint64_t max_commit_id = 0;
        for (const auto& chunk : batches) {
            for (uint64_t i = 0; i < chunk.size(); ++i) {
                if (!chunk.is_null(kAddedAtCol, i)) {
                    const auto v = chunk.get_value<std::int64_t>(kAddedAtCol, i);
                    if (v > 0 && static_cast<std::uint64_t>(v) > max_commit_id) {
                        max_commit_id = static_cast<std::uint64_t>(v);
                    }
                }
                if (!chunk.is_null(kDroppedAtCol, i)) {
                    const auto v = chunk.get_value<std::int64_t>(kDroppedAtCol, i);
                    if (v > 0 && static_cast<std::uint64_t>(v) > max_commit_id) {
                        max_commit_id = static_cast<std::uint64_t>(v);
                    }
                }
            }
        }

        return max_commit_id;
    }

    core::error_t manager_disk_t::load_user_table_storages_sync(const bootstrap_t& boot,
                                                                const pg_class_view_t& classes) {
        OTB_ZONE_N("disk::bootstrap::load_user_table_storages");
        const auto listing_refused = [this](const core::error_t& why) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"load_user_table_storages_sync: the tables under " +
                                                      config_.path.string() +
                                                      " cannot be loaded: " + std::string(why.what.c_str()),
                                                  resource()});
        };
        std::error_code ec;
        if (!std::filesystem::exists(config_.path, ec)) {
            if (ec) {
                return listing_refused(core::error_t(
                    core::error_code_t::io_error,
                    std::pmr::string{"the directory could not be examined: " + ec.message(), resource()}));
            }
            return core::error_t::no_error();
        }
        // Layout: ${config_.path}/${database_oid}/${table_oid}/table.otbx; system tables are already loaded here.
        struct table_file_t {
            catalog::oid_t oid;
            catalog::oid_t database_oid;
            std::filesystem::path otbx;
        };
        std::vector<table_file_t> files;
        auto databases = core::filesystem::list_dir(resource(), config_.path);
        if (databases.has_error()) {
            return listing_refused(databases.error());
        }
        for (const auto& db_entry : databases.value()) {
            if (db_entry.kind != std::filesystem::file_type::directory)
                continue;
            const auto db_name = db_entry.path.filename().string();
            std::uint32_t db_oid_raw = 0;
            {
                auto [ptr, parse_ec] = std::from_chars(db_name.data(), db_name.data() + db_name.size(), db_oid_raw);
                if (parse_ec != std::errc{})
                    continue; // non-numeric (e.g. wal segment dirs at the same level)
            }
            const auto db_oid = static_cast<catalog::oid_t>(db_oid_raw);
            auto tables = core::filesystem::list_dir(resource(), db_entry.path);
            if (tables.has_error()) {
                return listing_refused(tables.error());
            }
            for (const auto& tbl_entry : tables.value()) {
                if (tbl_entry.kind != std::filesystem::file_type::directory)
                    continue;
                const auto tbl_name = tbl_entry.path.filename().string();
                std::uint32_t tbl_oid_raw = 0;
                {
                    auto [ptr, parse_ec] =
                        std::from_chars(tbl_name.data(), tbl_name.data() + tbl_name.size(), tbl_oid_raw);
                    if (parse_ec != std::errc{})
                        continue;
                }
                const auto tbl_oid = static_cast<catalog::oid_t>(tbl_oid_raw);
                if (tbl_oid < catalog::FIRST_USER_OID)
                    continue;
                if (has_storage(boot, tbl_oid))
                    continue;
                auto otbx = tbl_entry.path / "table.otbx";
                std::error_code exists_ec;
                if (!std::filesystem::exists(otbx, exists_ec)) {
                    if (exists_ec) {
                        return listing_refused(
                            core::error_t(core::error_code_t::io_error,
                                          std::pmr::string{"the file " + otbx.string() +
                                                               " could not be examined: " + exists_ec.message(),
                                                           resource()}));
                    }
                    continue;
                }
                files.push_back(table_file_t{tbl_oid, db_oid, std::move(otbx)});
            }
        }
        if (files.empty()) {
            return core::error_t::no_error();
        }

        // One pg_attribute read for every file found, not one per file.
        std::unordered_set<catalog::oid_t> wanted;
        wanted.reserve(files.size());
        for (const auto& file : files) {
            wanted.insert(file.oid);
        }
        auto cols_by_relid = collect_catalog_columns_sync(boot, wanted);
        for (auto& file : files) {
            trace(log_,
                  "manager_disk_t::load_user_table_storages_sync : oid={} db_oid={}",
                  static_cast<unsigned>(file.oid),
                  static_cast<unsigned>(file.database_oid));
            std::vector<components::table::column_definition_t> columns;
            if (auto found = cols_by_relid.find(file.oid); found != cols_by_relid.end()) {
                columns = std::move(found->second);
            }
            // Computed (relkind='g') tables have a legitimately empty schema; the relkind opens a young one schema-less.
            const bool is_computed = columns.empty() && classes.relkind_of(file.oid) == catalog::relkind::computed;
            // A never-checkpointed .otbx whose rows are still in the WAL is deferred there, not an error;
            // any other refusal stops the start of the whole database.
            if (auto err = load_storage_disk_sync(boot, file.oid, file.otbx, std::move(columns), is_computed);
                err.contains_error()) {
                error(log_,
                      "load_user_table_storages_sync: oid={} did not load, the start is refused: {}",
                      static_cast<unsigned>(file.oid),
                      err.what.c_str());
                return err;
            }
        }
        return core::error_t::no_error();
    }

    core::result_wrapper_t<std::size_t>
    manager_disk_t::rehydrate_missing_user_storages_sync(const bootstrap_t& boot, const pg_class_view_t& classes) {
        OTB_ZONE_N("disk::bootstrap::rehydrate_missing_storages");
        // The early returns below use error_t, not 0 — 0 is also what a healthy, empty database answers.
        std::size_t unclosed = 0;

        struct lost_table_t {
            catalog::oid_t oid;
            catalog::oid_t namespace_oid;
        };
        std::vector<lost_table_t> need_oids;
        for (const auto& [oid, row] : classes.rows) {
            if (oid < catalog::FIRST_USER_OID || !row.alive || has_storage(boot, oid)) {
                continue;
            }
            const char relkind = row.relkind == '\0' ? catalog::relkind::regular : row.relkind;
            // Only relkinds with physical row storage; views, computed tables, sequences etc. have none.
            if (relkind != catalog::relkind::regular && relkind != catalog::relkind::materialized_view) {
                continue;
            }
            if (row.namespace_oid == catalog::INVALID_OID) {
                // The namespace names the directory the file must be recreated in; nothing else implies it.
                error(log_,
                      "manager_disk_t::rehydrate_missing_user_storages_sync: pg_class row oid={} "
                      "carries no relnamespace; cannot place its .otbx and refusing to guess",
                      static_cast<unsigned>(oid));
                ++unclosed;
                continue;
            }
            if (classes.remote_namespaces.contains(row.namespace_oid)) {
                continue;
            }
            need_oids.push_back(lost_table_t{oid, row.namespace_oid});
        }
        if (need_oids.empty()) {
            return unclosed;
        }
        std::sort(need_oids.begin(), need_oids.end(), [](const lost_table_t& left, const lost_table_t& right) {
            return left.oid < right.oid;
        });

        std::unordered_set<catalog::oid_t> wanted;
        wanted.reserve(need_oids.size());
        for (const auto& need : need_oids) {
            wanted.insert(need.oid);
        }
        auto cols_by_relid = collect_catalog_columns_sync(boot, wanted);

        for (const auto& [oid, ns_oid] : need_oids) {
            auto otbx = table_otbx_path(config_.path, ns_oid, oid);

            // Recreates a table whose .otbx was LOST (unfsynced dir entry after a crash) — not one PRESENT but
            // refused by the loader, which is still every byte the operator has; creating over it destroys that.
            std::error_code file_ec;
            const bool present = std::filesystem::exists(otbx, file_ec);
            if (file_ec) {
                return core::error_t(
                    core::error_code_t::io_error,
                    std::pmr::string{"rehydrate_missing_user_storages_sync: the file " + otbx.string() +
                                         " of alive table oid=" + std::to_string(static_cast<unsigned>(oid)) +
                                         " could not be examined: " + file_ec.message(),
                                     resource()});
            }
            if (present) {
                // The CREATE-time root is the on-disk signature of a never-checkpointed file, whatever its size.
                auto young =
                    components::table::storage::single_file_block_manager_t::file_is_never_checkpointed(otbx.string(),
                                                                                                        resource());
                if (!young.has_error() && young.value()) {
                    trace(log_,
                          "manager_disk_t::rehydrate_missing_user_storages_sync: oid={} has a never-checkpointed "
                          "{} — deferred to the post-replay walk, not rehydrated",
                          static_cast<unsigned>(oid),
                          otbx.string());
                    continue;
                }
                error(log_,
                      "manager_disk_t::rehydrate_missing_user_storages_sync: alive table oid={} has no storage but "
                      "its file {} is present — it did not load, and rehydrate does not create over a file that "
                      "exists. The catalog and the storage layer stay apart for this table.",
                      static_cast<unsigned>(oid),
                      otbx.string());
                ++unclosed;
                continue;
            }

            auto it = cols_by_relid.find(oid);
            if (it == cols_by_relid.end() || it->second.empty()) {
                // A zero-column storage is worse than none, so the skip is right — but it must not be silent.
                error(log_,
                      "manager_disk_t::rehydrate_missing_user_storages_sync: alive table oid={} (ns={}) has a live "
                      "pg_class row, no storage and no pg_attribute columns — its .otbx cannot be rebuilt and the "
                      "catalog still names a table this engine cannot serve",
                      static_cast<unsigned>(oid),
                      static_cast<unsigned>(ns_oid));
                ++unclosed;
                continue;
            }
            auto defs = std::move(it->second);
            trace(log_,
                  "manager_disk_t::rehydrate_missing_user_storages_sync : oid={} ns={} cols={}",
                  static_cast<unsigned>(oid),
                  static_cast<unsigned>(ns_oid),
                  defs.size());
            std::error_code dir_ec;
            std::filesystem::create_directories(otbx.parent_path(), dir_ec);
            if (dir_ec) {
                return core::error_t(core::error_code_t::io_error,
                                     std::pmr::string{"rehydrate_missing_user_storages_sync: the directory of the "
                                                      "lost .otbx of alive table oid=" +
                                                          std::to_string(static_cast<unsigned>(oid)) + " (" +
                                                          otbx.parent_path().string() +
                                                          ") could not be created: " + dir_ec.message(),
                                                      resource()});
            }
            if (auto err = create_storage_disk_sync(boot, oid, std::move(defs), otbx, /*is_computed=*/false);
                err.contains_error()) {
                error(log_,
                      "manager_disk_t::rehydrate_missing_user_storages_sync: could not recreate the lost .otbx of "
                      "alive table oid={} : {}",
                      static_cast<unsigned>(oid),
                      err.what.c_str());
                ++unclosed;
            }
        }
        return unclosed;
    }

    // Verified no-op alone: with the rebuild removed, the durable root names the same blocks after restart
    // (several columns pack per 256 KiB block), so a column must leave via table_storage_t::drop_column before
    // its blocks are armed. Compared by attoid, never name: a RENAME's catalog half is durable at the WAL commit
    // marker, its storage half only at the table's next checkpoint.
    core::error_t
    manager_disk_t::reconcile_storage_with_catalog_sync(const bootstrap_t& boot,
                                                        const pg_class_view_t& classes,
                                                        const std::unordered_set<catalog::oid_t>& recovering) {
        OTB_ZONE_N("disk::bootstrap::reconcile_with_catalog");
        auto live_oids = classes.live_user_tables();
        std::unordered_set<catalog::oid_t> wanted;
        std::pmr::vector<catalog::oid_t> ordered{resource()};
        for (auto oid : live_oids) {
            // Not an error: rehydrate already recreated everything the catalog describes and whose file was lost.
            if (!has_storage(boot, oid)) {
                continue;
            }
            // Reconciled by its recovery, once its records are replayed.
            if (recovering.contains(oid)) {
                continue;
            }
            if (wanted.insert(oid).second) {
                ordered.push_back(oid);
            }
        }
        if (ordered.empty()) {
            return core::error_t::no_error();
        }

        auto cols_by_relid = collect_catalog_columns_sync(boot, wanted);
        if (cols_by_relid.empty()) {
            error(log_,
                  "manager_disk_t::reconcile_storage_with_catalog_sync: pg_attribute resolved NO columns for "
                  "{} loaded user table(s) — refusing to treat that as a drop; blocks released by a "
                  "pre-crash ALTER stay leaked until the catalog reads again",
                  ordered.size());
            return core::error_t::no_error();
        }

        for (auto oid : ordered) {
            auto it = cols_by_relid.find(oid);
            reconcile_storage_entry(log_,
                                    oid,
                                    boot_entry(boot, oid),
                                    it == cols_by_relid.end() ? nullptr : &it->second);
        }
        return core::error_t::no_error();
    }

    void reconcile_storage_entry(log_t& log,
                                 catalog::oid_t oid,
                                 collection_storage_entry_t* owned,
                                 const std::vector<components::table::column_definition_t>* catalog_columns) {
        OTB_ZONE_N("disk::reconcile_storage_entry");
        if (owned == nullptr || owned->storage == nullptr) {
            return;
        }
        if (owned->table_storage.construction_failed()) {
            return; // the load already refused this file loudly
        }

        if (catalog_columns == nullptr || catalog_columns->empty()) {
            error(log,
                  "disk::reconcile: oid={} is a live 'r'/'m' table with "
                  "{} storage column(s) but NO live pg_attribute column — refusing to read that as a "
                  "drop; nothing was released",
                  static_cast<unsigned>(oid),
                  owned->table_storage.table().column_count());
            return;
        }

        std::size_t catalog_unidentified = 0;
        for (const auto& def : *catalog_columns) {
            if (def.attoid() == catalog::INVALID_OID) {
                ++catalog_unidentified;
            }
        }
        if (catalog_unidentified != 0) {
            error(log,
                  "disk::reconcile: oid={} has {} of {} live "
                  "pg_attribute column(s) with NO attoid — refusing to reconcile a catalog whose "
                  "columns are not identified; nothing was released",
                  static_cast<unsigned>(oid),
                  catalog_unidentified,
                  catalog_columns->size());
            return;
        }

        auto& loaded_table = owned->table_storage.table();
        const auto& layout = *catalog_columns;
        if (loaded_table.columns().size() > layout.size()) {
            error(log,
                  "disk::reconcile: oid={} holds {} storage column(s) and "
                  "its catalog {} — the storage schema is left as it loaded",
                  static_cast<unsigned>(oid),
                  loaded_table.columns().size(),
                  layout.size());
            return;
        }
        bool identities_agree = true;
        for (uint64_t position = 0; position < loaded_table.columns().size(); position++) {
            auto stored = loaded_table.columns()[position].attoid();
            if (stored != catalog::INVALID_OID && stored != layout[position].attoid()) {
                error(log,
                      "disk::reconcile: oid={} position {} holds attoid {} "
                      "in the storage and {} in the catalog — the storage schema is left as it loaded",
                      static_cast<unsigned>(oid),
                      position,
                      static_cast<unsigned>(stored),
                      static_cast<unsigned>(layout[position].attoid()));
                identities_agree = false;
                break;
            }
        }
        if (!identities_agree) {
            return;
        }

        struct storage_rename_t {
            std::string from;
            std::string to;
        };
        std::vector<storage_rename_t> to_rename;
        for (size_t position = 0; position < loaded_table.columns().size(); position++) {
            const auto& column = loaded_table.columns()[position];
            const auto& def = layout[position];
            if (column.attoid() == catalog::INVALID_OID) {
                loaded_table.stamp_column_identity(position, def.attoid());
            }
            // A NOT NULL whose storage flag a crash discarded (ALTER ... ADD PRIMARY KEY)
            if (def.is_not_null()) {
                loaded_table.adopt_column_not_null(position);
            }
            // A drop whose storage stamp a crash discarded
            if (def.dropped_at() != components::table::NOT_DELETED_ID &&
                column.dropped_at() == components::table::NOT_DELETED_ID) {
                loaded_table.stamp_column_dropped(position, def.dropped_at(), 0, 0);
                continue;
            }
            if (def.dropped_at() == components::table::NOT_DELETED_ID && def.name() != column.name()) {
                to_rename.push_back(storage_rename_t{column.name(), def.name()});
            }
        }

        // After the drop stamps: a rename looks among live columns only// name is not the one it takes.
        for (const auto& r : to_rename) {
            auto renamed = owned->rename_column(r.from, r.to);
            if (renamed.has_error()) {
                error(log,
                      "disk::reconcile: oid={} could not repair the "
                      "storage name of column '{}' to '{}': {} — the column and its data are untouched",
                      static_cast<unsigned>(oid),
                      r.from,
                      r.to,
                      renamed.error().what);
                continue;
            }
            trace(log,
                  "disk::reconcile: oid={} repaired the storage name "
                  "'{}' -> '{}' from the catalog (a RENAME whose storage half a crash discarded)",
                  static_cast<unsigned>(oid),
                  r.from,
                  r.to);
        }
    }

    std::vector<table_recovery_facts_t>
    manager_disk_t::table_recovery_facts_sync(const bootstrap_t& boot,
                                              const pg_class_view_t& classes,
                                              const std::vector<catalog::oid_t>& oids) {
        OTB_ZONE_N("disk::bootstrap::table_recovery_facts");
        std::unordered_set<catalog::oid_t> wanted(oids.begin(), oids.end());
        auto cols_by_relid = collect_catalog_columns_sync(boot, wanted);
        std::vector<table_recovery_facts_t> facts;
        facts.reserve(oids.size());
        for (auto oid : oids) {
            table_recovery_facts_t table;
            table.table_oid = oid;
            table.namespace_oid = classes.namespace_of(oid);
            if (table.namespace_oid != catalog::INVALID_OID) {
                table.otbx_path = table_otbx_path(config_.path, table.namespace_oid, oid);
            }
            table.relkind = classes.relkind_of(oid);
            if (auto found = cols_by_relid.find(oid); found != cols_by_relid.end()) {
                table.catalog_columns = std::move(found->second);
            }
            facts.push_back(std::move(table));
        }
        return facts;
    }

    std::unordered_map<components::catalog::oid_t, std::vector<components::table::column_definition_t>>
    manager_disk_t::collect_catalog_columns_sync(const bootstrap_t& boot,
                                                 const std::unordered_set<components::catalog::oid_t>& wanted) {
        OTB_ZONE_N("disk::bootstrap::collect_catalog_columns");
        // attnotnull is the storage's NOT NULL: the file's flag is only as new as its last checkpoint.
        namespace att = catalog::pg_attribute_col;
        // Uses the widest ordinal read below, not a hand-written count.
        constexpr std::uint64_t widest_read = att::dropped_at_commit_id;
        struct catalog_col_t {
            std::int32_t attnum{0};
            catalog::oid_t attoid{catalog::INVALID_OID};
            std::string name;
            components::types::complex_logical_type type;
            uint64_t added_at{0};
            uint64_t dropped_at{components::table::NOT_DELETED_ID};
            bool not_null{false};
            bool has_default{false};
            // Decoded on resource_, not the scan's local arena, since the value outlives this function.
            std::optional<components::vector::vector_t> default_value;
        };
        std::unordered_map<catalog::oid_t, std::vector<catalog_col_t>> raw_by_relid;
        std::unordered_map<catalog::oid_t, std::vector<components::table::column_definition_t>> result;
        if (wanted.empty()) {
            return result;
        }
        {
            auto* attr_entry = boot_entry(boot, pg_attribute_oid);
            if (attr_entry == nullptr) {
                return result;
            }
            auto& attr_table = attr_entry->table_storage.table();
            if (attr_table.column_count() <= widest_read || attr_table.calculate_size() == 0) {
                return result;
            }
            core::pmr::otterbrix_resource scan_resource;
            const auto& all_cols = attr_table.columns();
            std::vector<components::table::storage_index_t> col_indices;
            for (std::size_t c = 0; c < all_cols.size(); ++c) {
                col_indices.emplace_back(static_cast<int64_t>(c));
            }
            components::table::table_scan_state scan_state(&scan_resource);
            attr_table.initialize_scan(scan_state, col_indices, components::table::transaction_data::committed());
            std::pmr::vector<components::types::complex_logical_type> all_types(&scan_resource);
            all_types.reserve(all_cols.size());
            for (const auto& c : all_cols) {
                all_types.push_back(c.type());
            }
            while (true) {
                components::vector::data_chunk_t chunk(&scan_resource,
                                                       all_types,
                                                       components::vector::DEFAULT_VECTOR_CAPACITY);
                attr_table.scan(chunk, scan_state);
                if (chunk.size() == 0)
                    break;
                for (uint64_t i = 0; i < chunk.size(); ++i) {
                    if (chunk.is_null(att::attrelid, i))
                        continue;
                    const auto relid = chunk.get_value<catalog::oid_t>(att::attrelid, i);
                    if (wanted.find(relid) == wanted.end())
                        continue;
                    catalog_col_t rc;
                    // A dropped column keeps its row and its attnum
                    if (!chunk.is_null(att::added_at_commit_id, i)) {
                        rc.added_at = static_cast<uint64_t>(chunk.get_value<std::int64_t>(att::added_at_commit_id, i));
                    }
                    if (!chunk.is_null(att::attisdropped, i) && chunk.get_value<bool>(att::attisdropped, i)) {
                        rc.dropped_at =
                            chunk.is_null(att::dropped_at_commit_id, i)
                                ? 0
                                : static_cast<uint64_t>(chunk.get_value<std::int64_t>(att::dropped_at_commit_id, i));
                    }
                    rc.attoid = chunk.is_null(att::attoid, i) ? catalog::INVALID_OID
                                                              : chunk.get_value<catalog::oid_t>(att::attoid, i);
                    if (!chunk.is_null(att::attname, i)) {
                        auto attname_v = chunk.get_value<std::string_view>(att::attname, i);
                        rc.name.assign(attname_v.data(), attname_v.size());
                    }
                    rc.attnum = chunk.is_null(att::attnum, i) ? 0 : chunk.get_value<std::int32_t>(att::attnum, i);
                    rc.not_null = !chunk.is_null(att::attnotnull, i) && chunk.get_value<bool>(att::attnotnull, i);
                    rc.has_default =
                        !chunk.is_null(att::atthasdefault, i) && chunk.get_value<bool>(att::atthasdefault, i);
                    std::string typspec;
                    if (!chunk.is_null(att::atttypspec, i)) {
                        auto typspec_v = chunk.get_value<std::string_view>(att::atttypspec, i);
                        typspec.assign(typspec_v.data(), typspec_v.size());
                    }
                    if (!typspec.empty()) {
                        auto rc_type_r = catalog::decode_type_spec(resource_, typspec);
                        if (rc_type_r.has_error()) {
                            auto log = log_;
                            error(log,
                                  "manager_disk_t::collect_catalog_columns_sync: relid={} column '{}' "
                                  "atttypspec is unreadable: {}",
                                  static_cast<unsigned>(relid),
                                  rc.name,
                                  rc_type_r.error().what);
                            rc.type = components::types::complex_logical_type{components::types::logical_type::UNKNOWN};
                        } else {
                            rc.type = std::move(rc_type_r.value());
                        }
                    } else {
                        const auto atttypid = chunk.is_null(att::atttypid, i)
                                                  ? catalog::INVALID_OID
                                                  : chunk.get_value<catalog::oid_t>(att::atttypid, i);
                        rc.type = components::types::complex_logical_type(catalog::oid_to_builtin_type(atttypid));
                    }
                    if (!rc.name.empty() && !rc.type.has_alias()) {
                        rc.type.set_alias(rc.name);
                    }
                    raw_by_relid[relid].push_back(std::move(rc));
                }
            }
        }
        // The default is part of the schema: dropping it on load reads NULL until the first INSERT.
        if (auto* attrdef_entry = boot_entry(boot, catalog::well_known_oid::pg_attrdef_table);
            attrdef_entry != nullptr && attrdef_entry->table_storage.table().calculate_size() != 0) {
            namespace ad = catalog::pg_attrdef_col;
            auto& attrdef_table = attrdef_entry->table_storage.table();
            core::pmr::otterbrix_resource scan_resource;
            std::vector<components::table::storage_index_t> col_indices;
            col_indices.emplace_back(static_cast<int64_t>(ad::adrelid));
            col_indices.emplace_back(static_cast<int64_t>(ad::adnum));
            col_indices.emplace_back(static_cast<int64_t>(ad::adbin));
            components::table::table_scan_state scan_state(&scan_resource);
            attrdef_table.initialize_scan(scan_state, col_indices, components::table::transaction_data::committed());
            auto chunk_types = read_types(attrdef_table, col_indices, &scan_resource);
            while (true) {
                components::vector::data_chunk_t chunk(&scan_resource,
                                                       chunk_types,
                                                       components::vector::DEFAULT_VECTOR_CAPACITY);
                attrdef_table.scan(chunk, scan_state);
                if (chunk.size() == 0) {
                    break;
                }
                for (uint64_t i = 0; i < chunk.size(); ++i) {
                    if (chunk.is_null(0, i) || chunk.is_null(1, i) || chunk.is_null(2, i)) {
                        continue;
                    }
                    const auto relid = chunk.get_value<catalog::oid_t>(0, i);
                    auto found = raw_by_relid.find(relid);
                    if (found == raw_by_relid.end()) {
                        continue;
                    }
                    const auto adnum = chunk.get_value<std::int32_t>(1, i);
                    for (auto& rc : found->second) {
                        if (!rc.has_default || rc.attnum != adnum) {
                            continue;
                        }
                        auto decoded =
                            catalog::decode_adbin(resource_, rc.type, chunk.get_value<std::string_view>(2, i));
                        if (decoded.has_error()) {
                            auto log = log_;
                            error(log,
                                  "manager_disk_t::collect_catalog_columns_sync: relid={} column '{}' "
                                  "pg_attrdef.adbin is unreadable: {}",
                                  static_cast<unsigned>(relid),
                                  rc.name,
                                  decoded.error().what);
                            continue;
                        }
                        rc.default_value.emplace(std::move(decoded.value()));
                    }
                }
            }
        }
        for (auto& [relid, cols] : raw_by_relid) {
            std::sort(cols.begin(), cols.end(), [](const catalog_col_t& a, const catalog_col_t& b) {
                return a.attnum < b.attnum;
            });
            std::vector<components::table::column_definition_t> defs;
            defs.reserve(cols.size());
            for (auto& c : cols) {
                defs.emplace_back(c.name, c.type);
                defs.back().set_attoid(c.attoid);
                defs.back().set_default_value(std::move(c.default_value));
                defs.back().set_added_at(c.added_at);
                defs.back().set_dropped_at(c.dropped_at);
                defs.back().set_not_null(c.not_null);
            }
            result.emplace(relid, std::move(defs));
        }
        return result;
    }

    std::pmr::unordered_set<components::catalog::oid_t>
    manager_disk_t::remote_namespace_oids_sync(const bootstrap_t& boot) {
        OTB_ZONE_N("disk::bootstrap::remote_namespace_oids");
        std::pmr::unordered_set<catalog::oid_t> found{resource_};
        // Calls `visit` with the first two columns of every committed row of the catalog table `table_oid`.
        const auto scan_pairs = [this,
                                 &boot](catalog::oid_t table_oid, int64_t first, int64_t second, const auto& visit) {
            auto* entry = boot_entry(boot, table_oid);
            if (entry == nullptr) {
                return;
            }
            auto& table = entry->table_storage.table();
            if (table.calculate_size() == 0) {
                return;
            }
            core::pmr::otterbrix_resource scan_resource;
            std::vector<components::table::storage_index_t> col_indices;
            col_indices.emplace_back(first);
            col_indices.emplace_back(second);
            components::table::table_scan_state scan_state(&scan_resource);
            table.initialize_scan(scan_state, col_indices, components::table::transaction_data::committed());
            auto chunk_types = read_types(table, col_indices, &scan_resource);
            while (true) {
                components::vector::data_chunk_t chunk(&scan_resource,
                                                       chunk_types,
                                                       components::vector::DEFAULT_VECTOR_CAPACITY);
                table.scan(chunk, scan_state);
                if (chunk.size() == 0) {
                    break;
                }
                for (uint64_t i = 0; i < chunk.size(); ++i) {
                    if (!chunk.is_null(0, i) && !chunk.is_null(1, i)) {
                        visit(chunk, i);
                    }
                }
            }
        };
        std::pmr::unordered_set<catalog::oid_t> remote_databases{resource_};
        scan_pairs(pg_database_oid,
                   static_cast<int64_t>(catalog::pg_database_col::oid),
                   static_cast<int64_t>(catalog::pg_database_col::datconnection),
                   [&remote_databases](const components::vector::data_chunk_t& chunk, uint64_t i) {
                       if (!chunk.get_value<std::string_view>(1, i).empty()) {
                           remote_databases.insert(chunk.get_value<catalog::oid_t>(0, i));
                       }
                   });
        if (remote_databases.empty()) {
            return found;
        }
        scan_pairs(pg_namespace_oid_tbl,
                   static_cast<int64_t>(catalog::pg_namespace_col::oid),
                   static_cast<int64_t>(catalog::pg_namespace_col::nspdatabase),
                   [&](const components::vector::data_chunk_t& chunk, uint64_t i) {
                       if (remote_databases.contains(chunk.get_value<catalog::oid_t>(1, i))) {
                           found.insert(chunk.get_value<catalog::oid_t>(0, i));
                       }
                   });
        return found;
    }

    pg_class_view_t::pg_class_view_t(std::pmr::memory_resource* resource)
        : rows(resource)
        , remote_namespaces(resource) {}

    catalog::oid_t pg_class_view_t::namespace_of(catalog::oid_t oid) const {
        auto it = rows.find(oid);
        return it == rows.end() || !it->second.alive ? catalog::INVALID_OID : it->second.namespace_oid;
    }

    char pg_class_view_t::relkind_of(catalog::oid_t oid) const {
        auto it = rows.find(oid);
        return it == rows.end() || !it->second.alive ? '\0' : it->second.relkind;
    }

    bool pg_class_view_t::alive(catalog::oid_t oid) const {
        auto it = rows.find(oid);
        return it != rows.end() && it->second.alive;
    }

    std::pmr::vector<catalog::oid_t> pg_class_view_t::live_user_tables() const {
        std::pmr::vector<catalog::oid_t> live{rows.get_allocator().resource()};
        for (const auto& [oid, row] : rows) {
            if (oid < catalog::FIRST_USER_OID || !row.alive) {
                continue;
            }
            if (row.relkind != catalog::relkind::regular && row.relkind != catalog::relkind::materialized_view) {
                continue;
            }
            if (remote_namespaces.contains(row.namespace_oid)) {
                continue;
            }
            live.push_back(oid);
        }
        std::sort(live.begin(), live.end());
        return live;
    }

    core::result_wrapper_t<pg_class_view_t> manager_disk_t::read_pg_class_sync(const bootstrap_t& boot) {
        OTB_ZONE_N("disk::bootstrap::read_pg_class");
        auto* entry = boot_entry(boot, pg_class_oid);
        if (entry == nullptr) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"read_pg_class_sync: pg_class is not loaded; no table it names can "
                                                  "be known, nor its kind",
                                                  resource()});
        }
        auto& table = entry->table_storage.table();
        if (table.column_count() < 4) {
            return core::error_t(core::error_code_t::data_corruption,
                                 std::pmr::string{"read_pg_class_sync: pg_class carries only " +
                                                      std::to_string(table.column_count()) +
                                                      " columns and cannot hold a namespace and a relkind",
                                                  resource()});
        }
        pg_class_view_t view{resource()};
        if (table.calculate_size() == 0) {
            return view;
        }
        view.remote_namespaces = remote_namespace_oids_sync(boot);

        core::pmr::otterbrix_resource scan_resource;
        std::vector<components::table::storage_index_t> col_indices;
        col_indices.emplace_back(static_cast<int64_t>(catalog::pg_class_col::oid));
        col_indices.emplace_back(static_cast<int64_t>(catalog::pg_class_col::relnamespace));
        col_indices.emplace_back(static_cast<int64_t>(catalog::pg_class_col::relkind));
        auto chunk_types = read_types(table, col_indices, &scan_resource);
        const auto take = [&view](const components::vector::data_chunk_t& chunk, bool alive) {
            for (uint64_t position = 0; position < chunk.size(); ++position) {
                if (chunk.is_null(0, position)) {
                    continue;
                }
                pg_class_row_t row;
                row.alive = alive;
                if (!chunk.is_null(1, position)) {
                    row.namespace_oid = chunk.get_value<catalog::oid_t>(1, position);
                }
                if (!chunk.is_null(2, position)) {
                    const auto kind = chunk.get_value<std::string_view>(2, position);
                    if (kind.size() == 1) {
                        row.relkind = kind.front();
                    }
                }
                const auto oid = chunk.get_value<catalog::oid_t>(0, position);
                if (alive) {
                    view.rows.insert_or_assign(oid, row);
                } else {
                    view.rows.try_emplace(oid, row);
                }
            }
        };
        {
            components::table::table_scan_state scan_state(&scan_resource);
            table.initialize_scan(scan_state, col_indices, components::table::transaction_data::committed());
            while (true) {
                components::vector::data_chunk_t chunk(&scan_resource,
                                                       chunk_types,
                                                       components::vector::DEFAULT_VECTOR_CAPACITY);
                table.scan(chunk, scan_state);
                if (chunk.size() == 0) {
                    break;
                }
                take(chunk, true);
            }
        }
        // COMMITTED_ROWS keeps the tombstones the scan above skips: a dropped table's row, until VACUUM.
        {
            components::table::table_scan_state scan_state(&scan_resource);
            table.initialize_scan(scan_state, col_indices, components::table::transaction_data::committed());
            while (true) {
                components::vector::data_chunk_t chunk(&scan_resource,
                                                       chunk_types,
                                                       components::vector::DEFAULT_VECTOR_CAPACITY);
                if (!table.create_index_scan(scan_state, chunk, components::table::table_scan_type::COMMITTED_ROWS)) {
                    break;
                }
                take(chunk, false);
            }
        }
        return view;
    }

    core::result_wrapper_t<std::pmr::vector<pg_index_row_t>>
    manager_disk_t::scan_alive_pg_index_sync(const bootstrap_t& boot) {
        OTB_ZONE_N("disk::bootstrap::scan_alive_pg_index");
        std::pmr::vector<pg_index_row_t> result{resource_};
        auto* idx_entry = boot_entry(boot, pg_index_oid);
        if (idx_entry == nullptr) {
            return result;
        }
        auto& idx_table = idx_entry->table_storage.table();
        auto log = log_.clone();
        if (idx_table.column_count() != 5) {
            // pg_index layout: [indexrelid, indrelid, indkey, indisvalid, indtype].
            // std::runtime_error, catchable like bootstrap_one, not an uncatchable SIGABRT.
            error(log,
                  "manager_disk_t::scan_alive_pg_index_sync: pg_index has {} columns, expected 5 "
                  "(indtype missing?) — catalog is corrupt, refusing to start",
                  idx_table.column_count());
            return core::error_t(core::error_code_t::data_corruption,
                                 std::pmr::string{"pg_index has " + std::to_string(idx_table.column_count()) +
                                                      " columns, expected 5 — catalog is corrupt, refusing to start",
                                                  resource_});
        }
        if (idx_table.calculate_size() == 0) {
            return result;
        }

        std::pmr::vector<std::pmr::string> raw_indkeys{resource_};
        {
            core::pmr::otterbrix_resource scan_resource;
            std::vector<components::table::storage_index_t> col_indices;
            col_indices.emplace_back(static_cast<int64_t>(0)); // indexrelid/indrelid/indkey/indisvalid/indtype
            col_indices.emplace_back(static_cast<int64_t>(1));
            col_indices.emplace_back(static_cast<int64_t>(2));
            col_indices.emplace_back(static_cast<int64_t>(3));
            col_indices.emplace_back(static_cast<int64_t>(4));
            components::table::table_scan_state scan_state(&scan_resource);
            idx_table.initialize_scan(scan_state, col_indices, components::table::transaction_data::committed());
            std::pmr::vector<components::types::complex_logical_type> types(&scan_resource);
            for (std::size_t idx : {0u, 1u, 2u, 3u, 4u}) {
                types.push_back(idx_table.columns()[idx].type());
            }
            while (true) {
                components::vector::data_chunk_t chunk(&scan_resource,
                                                       types,
                                                       components::vector::DEFAULT_VECTOR_CAPACITY);
                idx_table.scan(chunk, scan_state);
                if (chunk.size() == 0)
                    break;
                for (uint64_t i = 0; i < chunk.size(); ++i) {
                    if (chunk.is_null(0, i) || chunk.is_null(1, i))
                        continue;
                    pg_index_row_t row{resource_};
                    row.oid = chunk.get_value<catalog::oid_t>(0, i);
                    row.table_oid = chunk.get_value<catalog::oid_t>(1, i);
                    // indisvalid → ready_since sentinel (1 = alive, 0 = skip; see pg_index_row_t).
                    const bool valid = chunk.is_null(3, i) ? false : chunk.get_value<bool>(3, i);
                    row.ready_since = valid ? std::uint64_t{1} : std::uint64_t{0};
                    // indtype is not nullable; an unknown code means the restart can't tell which backend owns it.
                    if (chunk.is_null(4, i)) {
                        error(log,
                              "manager_disk_t::scan_alive_pg_index_sync: pg_index row "
                              "(indexrelid={}, indrelid={}) has NULL indtype — catalog is corrupt, refusing to start",
                              static_cast<unsigned>(row.oid),
                              static_cast<unsigned>(row.table_oid));
                        return core::error_t(core::error_code_t::data_corruption,
                                             std::pmr::string{"pg_index row (indexrelid=" +
                                                                  std::to_string(static_cast<unsigned>(row.oid)) +
                                                                  ") has NULL indtype — catalog is corrupt, "
                                                                  "refusing to start",
                                                              resource_});
                    }
                    const auto indtype_v = chunk.get_value<std::string_view>(4, i);
                    row.type = indtype_v.size() == 1
                                   ? components::logical_plan::index_type_from_indtype_code(indtype_v.front())
                                   : components::logical_plan::index_type::no_valid;
                    if (row.type == components::logical_plan::index_type::no_valid) {
                        error(log,
                              "manager_disk_t::scan_alive_pg_index_sync: pg_index row "
                              "(indexrelid={}, indrelid={}) has unknown indtype '{}' — catalog is corrupt, "
                              "refusing to start",
                              static_cast<unsigned>(row.oid),
                              static_cast<unsigned>(row.table_oid),
                              std::string(indtype_v.data(), indtype_v.size()));
                        return core::error_t(
                            core::error_code_t::data_corruption,
                            std::pmr::string{
                                "pg_index row (indexrelid=" + std::to_string(static_cast<unsigned>(row.oid)) +
                                    ") has unknown indtype '" + std::string(indtype_v.data(), indtype_v.size()) +
                                    "' — catalog is corrupt, refusing to start",
                                resource_});
                    }
                    std::pmr::string raw_indkey{resource_};
                    if (!chunk.is_null(2, i)) {
                        auto indkey_v = chunk.get_value<std::string_view>(2, i);
                        raw_indkey.assign(indkey_v.data(), indkey_v.size());
                    }
                    raw_indkeys.push_back(std::move(raw_indkey));
                    result.push_back(std::move(row));
                }
            }
        }
        if (result.empty()) {
            return result;
        }

        std::pmr::unordered_map<catalog::oid_t, std::pmr::string> attoid_to_name{resource_};
        if (auto* attr_entry = boot_entry(boot, pg_attribute_oid)) {
            auto& attr_table = attr_entry->table_storage.table();
            if (attr_table.column_count() >= 3 && attr_table.calculate_size() > 0) {
                core::pmr::otterbrix_resource scan_resource;
                std::vector<components::table::storage_index_t> col_indices;
                col_indices.emplace_back(static_cast<int64_t>(catalog::pg_attribute_col::attoid));
                col_indices.emplace_back(static_cast<int64_t>(catalog::pg_attribute_col::attname));
                components::table::table_scan_state scan_state(&scan_resource);
                attr_table.initialize_scan(scan_state, col_indices, components::table::transaction_data::committed());
                auto chunk_types = read_types(attr_table, col_indices, &scan_resource);
                while (true) {
                    components::vector::data_chunk_t chunk(&scan_resource,
                                                           chunk_types,
                                                           components::vector::DEFAULT_VECTOR_CAPACITY);
                    attr_table.scan(chunk, scan_state);
                    if (chunk.size() == 0)
                        break;
                    for (uint64_t i = 0; i < chunk.size(); ++i) {
                        if (chunk.is_null(0, i) || chunk.is_null(1, i))
                            continue;
                        const auto att_oid = chunk.get_value<catalog::oid_t>(0, i);
                        auto sv = chunk.get_value<std::string_view>(1, i);
                        attoid_to_name.emplace(att_oid, std::pmr::string{sv.data(), sv.size(), resource_});
                    }
                }
            }
        }
        for (std::size_t i = 0; i < result.size(); ++i) {
            const auto& csv = raw_indkeys[i];
            if (csv.empty())
                continue;
            std::size_t pos = 0;
            while (pos < csv.size()) {
                std::size_t end = csv.find(',', pos);
                if (end == std::pmr::string::npos)
                    end = csv.size();
                std::uint32_t token = 0;
                auto [ptr, ec] = std::from_chars(csv.data() + pos, csv.data() + end, token);
                pos = end + 1;
                if (ec != std::errc{})
                    continue;
                const auto att_oid = static_cast<catalog::oid_t>(token);
                auto it = attoid_to_name.find(att_oid);
                if (it == attoid_to_name.end())
                    continue;
                result[i].keys.emplace_back(resource_, std::string_view{it->second.data(), it->second.size()});
            }
        }

        return result;
    }

    core::result_wrapper_t<std::string> manager_disk_t::read_setting_sync(const bootstrap_t& boot,
                                                                          std::string_view name) {
        // Empty means exactly "no row with that name" — never "not loaded" or "wrong shape", which can't occur
        // after bootstrap (which seeds pg_settings first and refuses the start otherwise).
        const auto settings_oid = catalog::well_known_oid::pg_settings_table;
        if (agents_.empty()) {
            return std::string{};
        }
        auto* entry = boot_entry(boot, settings_oid);
        assert(entry != nullptr && "read_setting_sync runs after bootstrap_system_tables_sync loaded pg_settings");
        auto& table = entry->table_storage.table();
        if (table.column_count() < 2) {
            return core::error_t(core::error_code_t::data_corruption,
                                 std::pmr::string{"read_setting_sync: pg_settings has " +
                                                      std::to_string(table.column_count()) +
                                                      " columns, expected at least 2 — catalog is corrupt, refusing "
                                                      "to answer 'setting absent'",
                                                  resource_});
        }
        if (table.calculate_size() == 0) {
            return std::string{};
        }
        core::pmr::otterbrix_resource scan_resource;
        std::vector<components::table::storage_index_t> col_indices;
        col_indices.emplace_back(static_cast<int64_t>(0)); // name column, then setting column
        col_indices.emplace_back(static_cast<int64_t>(1));
        components::table::table_scan_state scan_state(&scan_resource);
        table.initialize_scan(scan_state, col_indices, components::table::transaction_data::committed());
        std::pmr::vector<components::types::complex_logical_type> types(&scan_resource);
        types.push_back(table.columns()[0].type());
        types.push_back(table.columns()[1].type());
        // pg_settings is append-only: returns the last row, so a SET TIMEZONE append supersedes the seeded default.
        std::string last_value;
        while (true) {
            components::vector::data_chunk_t chunk(&scan_resource, types, components::vector::DEFAULT_VECTOR_CAPACITY);
            table.scan(chunk, scan_state);
            if (chunk.size() == 0) {
                break;
            }
            for (uint64_t i = 0; i < chunk.size(); i++) {
                if (chunk.is_null(0, i)) {
                    continue;
                }
                if (chunk.get_value<std::string_view>(0, i) == name) {
                    if (!chunk.is_null(1, i)) {
                        last_value = std::string{chunk.get_value<std::string_view>(1, i)};
                    }
                }
            }
        }
        return last_value;
    }

} // namespace services::disk
