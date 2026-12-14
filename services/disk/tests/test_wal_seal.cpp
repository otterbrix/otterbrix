#include <catch2/catch_test_macros.hpp>

// actor-zeta/spawn.hpp uses std::unique_ptr but does not include <memory>
#include <memory>

#include <actor-zeta/spawn.hpp>
#include <components/catalog/catalog_oids.hpp>
#include <components/context/execution_context.hpp>
#include <components/log/log.hpp>
#include <components/session/session.hpp>
#include <components/table/column_definition.hpp>
#include <components/types/types.hpp>
#include <components/vector/data_chunk.hpp>
#include <core/non_thread_scheduler/scheduler_test.hpp>
#include <services/disk/manager_disk.hpp>

#include "disk_test_helpers.hpp"

#include <algorithm>
#include <components/log/test/test_log.hpp>
#include <core/tests/wait_ready.hpp>
#include <filesystem>
#include <limits>
#include <services/disk/tests/test_directory.hpp>
#include <services/engine/bootstrap_token_def.hpp>
#include <thread>
#include <unistd.h>

// checkpoint_all's WAL floor is min(prev_checkpoint_wal_id) over every entry the agents own, so a deferred
// entry's unchanged prev pins the floor below its unpersisted records (see test_checkpoint_dirty.cpp).

using namespace services::disk;
namespace catalog = components::catalog;
using session_id_t = components::session::session_id_t;
using namespace disk_test_helpers;

namespace {
    std::string seal_dir() { return "/tmp/test_otterbrix_wal_seal_" + std::to_string(::getpid()); }

    constexpr uint64_t kRowsBeforeSeal = 3 * components::vector::DEFAULT_VECTOR_CAPACITY;
    constexpr uint64_t kRowsAfterSeal = 64;

    struct fresh_disk {
        core::pmr::otterbrix_resource resource;
        log_t log;
        core::non_thread_scheduler::scheduler_test_t* scheduler;
        configuration::config_disk disk_config;
        std::unique_ptr<manager_disk_t, actor_zeta::pmr::deleter_t> manager;
        manager_disk_t::bootstrap_t boot{*manager, services::bootstrap_token_t{}};

        explicit fresh_disk(const std::filesystem::path& path)
            : log(make_test_log())
            , scheduler(new core::non_thread_scheduler::scheduler_test_t(1, 1))
            , disk_config([&]() {
                configuration::config_disk c{path};
                c.path = path;
                return c;
            }())
            , manager(actor_zeta::spawn<manager_disk_t>(&resource,
                                                        scheduler,
                                                        scheduler,
                                                        test_directory::created(disk_config),
                                                        log,
                                                        configuration::pump_intervals_t{})) {}
        ~fresh_disk() {
            // Manager first: its dtor joins the loop thread, which may still enqueue onto the scheduler.
            manager.reset();
            scheduler->stop();
            delete scheduler;
        }

        template<typename Fn, typename... Args>
        auto invoke(Fn fn, Args&&... args) {
            auto [_, future] = actor_zeta::otterbrix::send(manager->address(), fn, std::forward<Args>(args)...);
            REQUIRE(test_helpers::wait_ready(future, scheduler));
            return std::move(future).take_ready();
        }

        services::wal::id_t checkpoint_round(services::wal::id_t wal_id) {
            return invoke(&manager_disk_t::checkpoint_all,
                          session_id_t{},
                          wal_id,
                          std::numeric_limits<uint64_t>::max());
        }
    };

    void append_rows(fresh_disk& fd, catalog::oid_t table_oid, uint64_t first, uint64_t count) {
        uint64_t written = 0;
        while (written < count) {
            const uint64_t rows = std::min<uint64_t>(components::vector::DEFAULT_VECTOR_CAPACITY, count - written);
            std::pmr::vector<components::types::complex_logical_type> types(&fd.resource);
            components::types::complex_logical_type t{components::types::logical_type::BIGINT};
            t.set_alias("value");
            types.push_back(std::move(t));
            components::vector::data_chunk_t chunk(&fd.resource, types, rows);
            chunk.set_cardinality(rows);
            for (uint64_t i = 0; i < rows; i++) {
                chunk.set_value(0, i, static_cast<std::int64_t>(first + written + i));
            }
            std::pmr::vector<components::vector::data_chunk_t> batch(&fd.resource);
            batch.emplace_back(std::move(chunk));
            components::execution_context_t append_ctx{session_id_t{},
                                                       components::table::transaction_data::committed(),
                                                       {},
                                                       table_oid};
            auto r = fd.invoke(&manager_disk_t::storage_append,
                               append_ctx,
                               table_oid,
                               std::pmr::vector<catalog::oid_t>(1, catalog::INVALID_OID, &fd.resource),
                               std::move(batch),
                               services::disk::insert_defaults_t{},
                               false);
            REQUIRE_FALSE(r.has_error());
            written += rows;
        }
    }

    catalog::oid_t make_seeded_table(fresh_disk& fd, uint64_t rows) {
        auto ns_oid = test_create_namespace(fd, "seal_ns");
        std::vector<components::table::column_definition_t> columns;
        columns.emplace_back("value", components::types::complex_logical_type{components::types::logical_type::BIGINT});
        auto table_oid = test_create_table(fd, ns_oid, "sealed", columns);
        REQUIRE(table_oid >= catalog::FIRST_USER_OID);
        REQUIRE_FALSE(
            fd.invoke(&manager_disk_t::create_storage_disk,
                      components::execution_context_t{session_id_t{}, components::table::transaction_data{0, 0}, {}},
                      table_oid,
                      catalog::well_known_oid::main_database,
                      qualified_name_t{},
                      columns,
                      /*is_computed=*/false)
                .has_error());
        append_rows(fd, table_oid, 0, rows);
        return table_oid;
    }

    uint64_t open_undrained_cursor(fresh_disk& fd, catalog::oid_t table_oid) {
        auto reply = fd.invoke(&manager_disk_t::storage_fetch_next_batch,
                               session_id_t{},
                               table_oid,
                               uint64_t{0}, // 0 == OPEN
                               int64_t{-1},
                               std::vector<size_t>{},
                               with_open_snapshot(0, 0));
        REQUIRE_FALSE(reply.has_error());
        auto batch = std::move(reply.value());
        REQUIRE(batch.batch != nullptr);
        REQUIRE(batch.batch->size() > 0);
        return batch.cursor_id;
    }
} // namespace

TEST_CASE("services::disk::wal_seal::floor_pinned_by_deferred_table") {
    auto dir = seal_dir() + "/deferred";
    std::filesystem::remove_all(dir);
    std::filesystem::create_directories(dir);

    catalog::oid_t table_oid = catalog::INVALID_OID;

    {
        fresh_disk fd(dir);
        REQUIRE_FALSE(fd.boot.bootstrap_system_tables_sync().contains_error());
        table_oid = make_seeded_table(fd, kRowsBeforeSeal);

        REQUIRE(fd.checkpoint_round(services::wal::id_t{100}) == services::wal::id_t{0});

        REQUIRE(fd.checkpoint_round(services::wal::id_t{200}) == services::wal::id_t{100});

        append_rows(fd, table_oid, kRowsBeforeSeal, kRowsAfterSeal);

        const auto cursor_id = open_undrained_cursor(fd, table_oid);
        REQUIRE(cursor_id != 0);
        REQUIRE(fd.boot.has_active_scan_for_oid_sync(table_oid));

        REQUIRE(fd.checkpoint_round(services::wal::id_t{300}) == services::wal::id_t{100});

        REQUIRE(fd.checkpoint_round(services::wal::id_t{400}) == services::wal::id_t{100});

        auto peeked = fd.boot.peek_checkpoint_wal_id_from_disk(table_oid, catalog::well_known_oid::main_database);
        REQUIRE_FALSE(peeked.has_error());
        REQUIRE(peeked.value() == services::wal::id_t{200});
    }

    // A fresh manager reopens the table from the round-2 root, so rows appended after it exist only in the WAL.
    {
        fresh_disk fd2(dir);
        REQUIRE_FALSE(fd2.boot.bootstrap_system_tables_sync().contains_error());
        REQUIRE_FALSE(fd2.boot.restore_oid_generator_sync().contains_error());
        REQUIRE_FALSE(fd2.boot.load_user_table_storages_sync(read_ok(fd2.boot.read_pg_class_sync())).contains_error());

        const auto durable_rows =
            disk_test_helpers::read_ok(fd2.invoke(&manager_disk_t::storage_total_rows, session_id_t{}, table_oid));
        REQUIRE(durable_rows == kRowsBeforeSeal);
    }

    std::filesystem::remove_all(dir);
}

// With no bootstrap, the cross-agent min stays at the sentinel; checkpoint_all must still answer 0, not it.
TEST_CASE("services::disk::wal_seal::no_seal_when_no_entry_reports_a_floor") {
    auto dir = seal_dir() + "/empty";
    std::filesystem::remove_all(dir);
    std::filesystem::create_directories(dir);

    {
        fresh_disk fd(dir);
        REQUIRE(fd.checkpoint_round(services::wal::id_t{500}) == services::wal::id_t{0});
        REQUIRE(fd.checkpoint_round(services::wal::id_t{500}) != std::numeric_limits<services::wal::id_t>::max());
    }

    std::filesystem::remove_all(dir);
}
