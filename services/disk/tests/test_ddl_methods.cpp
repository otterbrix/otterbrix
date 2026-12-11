#include <catch2/catch_test_macros.hpp>
#include <tuple>

// actor-zeta/spawn.hpp uses std::unique_ptr but does not include <memory>
#include <memory>

#include <actor-zeta/spawn.hpp>
#include <components/catalog/catalog_codes.hpp>
#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/helpers.hpp>
#include <components/context/execution_context.hpp>
#include <components/log/log.hpp>
#include <components/session/session.hpp>
#include <components/table/column_definition.hpp>
#include <components/types/types.hpp>
#include <components/vector/data_chunk.hpp>
#include <core/non_thread_scheduler/scheduler_test.hpp>
#include <services/disk/manager_disk.hpp>

#include "catalog_probe.hpp"
#include "disk_test_helpers.hpp"

#include <algorithm>
#include <components/log/test/test_log.hpp>
#include <core/tests/wait_ready.hpp>
#include <filesystem>
#include <functional>
#include <services/disk/tests/test_directory.hpp>
#include <services/engine/bootstrap_token_def.hpp>
#include <thread>
#include <unistd.h>

using namespace services::disk;
using namespace disk_test_helpers;
namespace catalog = components::catalog;
using namespace components::catalog;
using session_id_t = components::session::session_id_t;

namespace {
    std::pmr::vector<components::vector::data_chunk_t>
    to_batch(std::pmr::memory_resource* resource, std::unique_ptr<components::vector::data_chunk_t> chunk) {
        std::pmr::vector<components::vector::data_chunk_t> batch(resource);
        if (chunk) {
            batch.emplace_back(std::move(*chunk));
        }
        return batch;
    }

    // There is no whole-table storage_scan leg; the streaming leg drained to completion is the same read.
    template<typename Fx>
    size_t drain_row_count(Fx& fx, catalog::oid_t table_oid) {
        size_t total = 0;
        uint64_t cursor_id = 0; // 0 == OPEN
        while (true) {
            auto reply = fx.invoke(&manager_disk_t::storage_fetch_next_batch,
                                   session_id_t{},
                                   table_oid,
                                   cursor_id,
                                   int64_t{-1},
                                   std::vector<size_t>{},
                                   components::table::transaction_data::committed());
            REQUIRE_FALSE(reply.has_error());
            auto batch = std::move(reply.value());
            cursor_id = batch.cursor_id;
            if (!batch.batch || batch.batch->size() == 0) {
                break;
            }
            total += batch.batch->size();
        }
        return total;
    }

    std::string ddl_dir() {
        static std::string p = "/tmp/test_otterbrix_ddl_" + std::to_string(::getpid());
        return p;
    }
    void cleanup() { std::filesystem::remove_all(ddl_dir()); }

    struct fixture {
        core::pmr::otterbrix_resource resource;
        log_t log;
        core::non_thread_scheduler::scheduler_test_t* scheduler;
        configuration::config_disk disk_config;
        std::unique_ptr<manager_disk_t, actor_zeta::pmr::deleter_t> manager;
        manager_disk_t::bootstrap_t boot{*manager, services::bootstrap_token_t{}};

        fixture()
            : log(make_test_log())
            , scheduler(new core::non_thread_scheduler::scheduler_test_t(1, 1))
            , disk_config([&]() {
                configuration::config_disk c{ddl_dir()};
                c.path = ddl_dir();
                return c;
            }())
            , manager(actor_zeta::spawn<manager_disk_t>(&resource,
                                                        scheduler,
                                                        scheduler,
                                                        test_directory::created(disk_config),
                                                        log,
                                                        configuration::pump_intervals_t{})) {
            cleanup();
            std::filesystem::create_directories(ddl_dir());
            REQUIRE_FALSE(boot.bootstrap_system_tables_sync().contains_error());
        }
        ~fixture() {
            // Destroy the manager first: its dtor joins the internal loop thread, which may still
            // enqueue children onto the scheduler. Only then is it safe to stop/delete the scheduler.
            manager.reset();
            scheduler->stop();
            delete scheduler;
            cleanup();
        }

        template<typename Fn, typename... Args>
        auto invoke(Fn fn, Args&&... args) {
            auto [_, future] = actor_zeta::otterbrix::send(manager->address(), fn, std::forward<Args>(args)...);
            REQUIRE(test_helpers::wait_ready(future, scheduler));
            return std::move(future).take_ready();
        }

        components::execution_context_t ctx() {
            return components::execution_context_t{session_id_t{},
                                                   components::table::transaction_data::committed(),
                                                   {}};
        }
    };
} // namespace

TEST_CASE("services::disk::ddl::add_column_round_trip") {
    fixture fx;
    auto ns_oid = test_create_namespace(fx, "nsac");
    std::vector<components::table::column_definition_t> cols;
    cols.emplace_back("id", components::types::complex_logical_type{components::types::logical_type::BIGINT});
    auto table_oid = test_create_table(fx, ns_oid, "t", cols);
    components::table::column_definition_t new_col(
        "added",
        components::types::complex_logical_type{components::types::logical_type::INTEGER});
    auto attoid = test_add_column(fx, table_oid, std::move(new_col), 2);
    REQUIRE(attoid >= FIRST_USER_OID);
    auto rs = test_probe::probe_table(fx, fx.ctx(), ns_oid, std::string("t"));
    REQUIRE(rs.found);
    REQUIRE(rs.columns.size() == 2);
}

TEST_CASE("services::disk::ddl::computed_register_type_evolution") {
    fixture fx;
    auto ns_oid = test_create_namespace(fx, "nstype");
    auto table_oid = test_create_table(fx,
                                       ns_oid,
                                       "agg",
                                       std::vector<components::table::column_definition_t>{},
                                       catalog::relkind::computed);

    auto attoid_int = test_computed_register(fx, table_oid, "a", components::catalog::well_known_oid::int64_type);
    REQUIRE(attoid_int >= FIRST_USER_OID);

    auto attoid_text = test_computed_register(fx, table_oid, "a", components::catalog::well_known_oid::string_type);
    REQUIRE(attoid_text >= FIRST_USER_OID);
    REQUIRE(attoid_text != attoid_int);

    auto rs = test_probe::probe_table(fx, fx.ctx(), ns_oid, std::string("agg"));
    REQUIRE(rs.found);
    REQUIRE(rs.relkind == components::catalog::relkind::computed);
    REQUIRE(rs.columns.size() == 1);
    REQUIRE(rs.columns[0].attname == "a");
    REQUIRE(rs.columns[0].atttypid == components::catalog::well_known_oid::string_type);
}

TEST_CASE("services::disk::ddl::computed_append_new_field") {
    fixture fx;
    auto ns_oid = test_create_namespace(fx, "nsca");
    auto table_oid = test_create_table(fx,
                                       ns_oid,
                                       "agg",
                                       std::vector<components::table::column_definition_t>{},
                                       catalog::relkind::computed);
    auto attoid = test_computed_append_simple(fx, table_oid, "count", components::catalog::well_known_oid::int64_type);
    REQUIRE(attoid >= FIRST_USER_OID);
}

TEST_CASE("services::disk::ddl::computed_register_same_type_idempotent") {
    fixture fx;
    auto ns_oid = test_create_namespace(fx, "nsidem");
    auto table_oid = test_create_table(fx,
                                       ns_oid,
                                       "agg",
                                       std::vector<components::table::column_definition_t>{},
                                       catalog::relkind::computed);

    auto attoid1 = test_computed_register(fx, table_oid, "count", components::catalog::well_known_oid::int64_type);
    REQUIRE(attoid1 >= FIRST_USER_OID);

    auto attoid2 = test_computed_register(fx, table_oid, "count", components::catalog::well_known_oid::int64_type);
    REQUIRE(attoid2 == catalog::INVALID_OID);

    constexpr catalog::oid_t pg_cc = catalog::well_known_oid::pg_computed_column_table;
    std::pmr::vector<std::uint64_t> k1{&fx.resource};
    k1.emplace_back(components::catalog::pg_computed_column_col::relid);
    k1.emplace_back(components::catalog::pg_computed_column_col::attname);
    auto batches = disk_test_helpers::read_ok(
        fx.invoke(&manager_disk_t::read_chunks_by_key,
                  fx.ctx(),
                  pg_cc,
                  std::move(k1),
                  test_probe::test_key_chunk(&fx.resource, table_oid, std::string_view{"count"}),
                  std::pmr::vector<std::uint64_t>{&fx.resource}));
    std::uint64_t total = 0;
    for (const auto& c : batches) total += c.size();
    REQUIRE(total == 1);
    REQUIRE(batches[0].get_value<std::int64_t>(6, 0) == 1);

    auto rs = test_probe::probe_table(fx, fx.ctx(), ns_oid, std::string("agg"));
    REQUIRE(rs.found);
    REQUIRE(rs.columns.size() == 1);
}

TEST_CASE("services::disk::ddl::computed_unregister_then_resolve_hides_column") {
    fixture fx;
    auto ns_oid = test_create_namespace(fx, "nshide");
    auto table_oid = test_create_table(fx,
                                       ns_oid,
                                       "agg",
                                       std::vector<components::table::column_definition_t>{},
                                       catalog::relkind::computed);

    auto attoid = test_computed_register(fx, table_oid, "count", components::catalog::well_known_oid::int64_type);
    REQUIRE(attoid >= FIRST_USER_OID);

    auto rs_before = test_probe::probe_table(fx, fx.ctx(), ns_oid, std::string("agg"));
    REQUIRE(rs_before.found);
    REQUIRE(rs_before.columns.size() == 1);
    REQUIRE(rs_before.columns[0].attname == "count");

    REQUIRE(test_computed_unregister(fx, table_oid, "count"));

    auto rs_after = test_probe::probe_table(fx, fx.ctx(), ns_oid, std::string("agg"));
    REQUIRE(rs_after.found);
    REQUIRE(rs_after.relkind == components::catalog::relkind::computed);
    REQUIRE(rs_after.columns.empty());
}

// The live row + tombstone coexist on disk until VACUUM; read_chunks_by_key sees both.
TEST_CASE("services::disk::ddl::computed_unregister_marks_dead") {
    fixture fx;
    auto ns_oid = test_create_namespace(fx, "nstomb");
    auto table_oid = test_create_table(fx,
                                       ns_oid,
                                       "agg",
                                       std::vector<components::table::column_definition_t>{},
                                       catalog::relkind::computed);

    auto attoid = test_computed_register(fx, table_oid, "count", components::catalog::well_known_oid::int64_type);
    REQUIRE(attoid >= FIRST_USER_OID);
    REQUIRE(test_computed_unregister(fx, table_oid, "count"));

    constexpr catalog::oid_t pg_cc = catalog::well_known_oid::pg_computed_column_table;
    std::pmr::vector<std::uint64_t> k2{&fx.resource};
    k2.emplace_back(components::catalog::pg_computed_column_col::relid);
    k2.emplace_back(components::catalog::pg_computed_column_col::attname);
    auto batches = disk_test_helpers::read_ok(
        fx.invoke(&manager_disk_t::read_chunks_by_key,
                  fx.ctx(),
                  pg_cc,
                  std::move(k2),
                  test_probe::test_key_chunk(&fx.resource, table_oid, std::string_view{"count"}),
                  std::pmr::vector<std::uint64_t>{&fx.resource}));
    std::uint64_t total = 0;
    for (const auto& c : batches) total += c.size();
    REQUIRE(total == 2);

    bool found_live = false;
    bool found_tomb = false;
    std::int64_t live_v = -1;
    std::int64_t tomb_v = -1;
    for (const auto& chunk : batches) {
        REQUIRE(chunk.column_count() >= 7);
        for (std::uint64_t i = 0; i < chunk.size(); ++i) {
            const auto v = chunk.get_value<std::int64_t>(5, i);
            const auto rc = chunk.get_value<std::int64_t>(6, i);
            if (rc > 0) {
                found_live = true;
                live_v = v;
            }
            if (rc == 0) {
                found_tomb = true;
                tomb_v = v;
            }
        }
    }
    REQUIRE(found_live);
    REQUIRE(found_tomb);
    REQUIRE(tomb_v > live_v);
}

// register(a)+register(b)+unregister(b)+register(b, same type). Current behavior: same-type
// re-register short-circuits to a no-op (3 rows on disk, resolve_table sees only 'a'); a future
// revival policy is handled by the WARN-guarded branch below (4 rows, both columns visible).
TEST_CASE("services::disk::ddl::computed_field_drop_then_readd") {
    fixture fx;
    auto ns_oid = test_create_namespace(fx, "nsreadd");
    auto table_oid = test_create_table(fx,
                                       ns_oid,
                                       "foo",
                                       std::vector<components::table::column_definition_t>{},
                                       catalog::relkind::computed);

    auto attoid_a = test_computed_register(fx, table_oid, "a", components::catalog::well_known_oid::int64_type);
    auto attoid_b = test_computed_register(fx, table_oid, "b", components::catalog::well_known_oid::string_type);
    REQUIRE(attoid_a >= FIRST_USER_OID);
    REQUIRE(attoid_b >= FIRST_USER_OID);

    REQUIRE(test_computed_unregister(fx, table_oid, "b"));

    auto attoid_b2 = test_computed_register(fx, table_oid, "b", components::catalog::well_known_oid::string_type);

    constexpr catalog::oid_t pg_cc = catalog::well_known_oid::pg_computed_column_table;
    std::pmr::vector<std::uint64_t> k3{&fx.resource};
    k3.emplace_back(components::catalog::pg_computed_column_col::relid);
    auto batches = disk_test_helpers::read_ok(fx.invoke(&manager_disk_t::read_chunks_by_key,
                                                        fx.ctx(),
                                                        pg_cc,
                                                        std::move(k3),
                                                        test_probe::test_key_chunk(&fx.resource, table_oid),
                                                        std::pmr::vector<std::uint64_t>{&fx.resource}));
    std::uint64_t total_rows = 0;
    for (const auto& c : batches) total_rows += c.size();

    if (attoid_b2 == catalog::INVALID_OID) {
        REQUIRE(total_rows == 3);

        int rows_a = 0, rows_b_live = 0, rows_b_tomb = 0;
        std::int64_t b_live_v = -1;
        std::int64_t b_tomb_v = -1;
        catalog::oid_t observed_b_live_attoid = catalog::INVALID_OID;
        catalog::oid_t observed_b_tomb_attoid = catalog::INVALID_OID;
        for (const auto& chunk : batches) {
            REQUIRE(chunk.column_count() >= 7);
            for (std::uint64_t i = 0; i < chunk.size(); ++i) {
                const auto attname = std::string(chunk.get_value<std::string_view>(2, i));
                const auto v = chunk.get_value<std::int64_t>(5, i);
                const auto rc = chunk.get_value<std::int64_t>(6, i);
                if (attname == "a") {
                    ++rows_a;
                } else if (attname == "b") {
                    if (rc > 0) {
                        ++rows_b_live;
                        b_live_v = v;
                        observed_b_live_attoid = chunk.get_value<catalog::oid_t>(1, i);
                    } else {
                        ++rows_b_tomb;
                        b_tomb_v = v;
                        observed_b_tomb_attoid = chunk.get_value<catalog::oid_t>(1, i);
                    }
                }
            }
        }
        REQUIRE(rows_a == 1);
        REQUIRE(rows_b_live == 1);
        REQUIRE(rows_b_tomb == 1);
        REQUIRE(b_tomb_v > b_live_v);
        REQUIRE(observed_b_live_attoid == attoid_b);
        REQUIRE(observed_b_tomb_attoid == attoid_b);
    } else {
        WARN("operator_computed_field_register_t now allocates a fresh attoid "
             "on same-type re-register (instead of no-oping); update task "
             "#103 expectations.");
        REQUIRE(total_rows == 4);
        REQUIRE(attoid_b2 != attoid_b);
    }

    auto rs = test_probe::probe_table(fx, fx.ctx(), ns_oid, std::string("foo"));
    REQUIRE(rs.found);
    REQUIRE(rs.relkind == components::catalog::relkind::computed);

    if (attoid_b2 == catalog::INVALID_OID) {
        REQUIRE(rs.columns.size() == 1);
        REQUIRE(rs.columns[0].attname == "a");
    } else {
        REQUIRE(rs.columns.size() == 2);
        bool has_a = false;
        bool has_b = false;
        for (const auto& c : rs.columns) {
            if (c.attname == "a")
                has_a = true;
            if (c.attname == "b") {
                has_b = true;
                REQUIRE(c.atttypid == components::catalog::well_known_oid::string_type);
            }
        }
        REQUIRE(has_a);
        REQUIRE(has_b);
    }
}

// The unregister tombstone reuses its live attoid (operator_computed_field_unregister.cpp);
// deleting by attoid (operator_vacuum_t step 5) wipes BOTH rows for 'b', leaving exactly {a, c}.
TEST_CASE("services::disk::ddl::vacuum_gc_clears_dead_computed_columns") {
    fixture fx;
    auto ns_oid = test_create_namespace(fx, "nsvac");
    auto table_oid = test_create_table(fx,
                                       ns_oid,
                                       "agg",
                                       std::vector<components::table::column_definition_t>{},
                                       catalog::relkind::computed);

    auto attoid_a = test_computed_register(fx, table_oid, "a", components::catalog::well_known_oid::int64_type);
    auto attoid_b = test_computed_register(fx, table_oid, "b", components::catalog::well_known_oid::string_type);
    auto attoid_c = test_computed_register(fx, table_oid, "c", components::catalog::well_known_oid::float64_type);
    REQUIRE(attoid_a >= FIRST_USER_OID);
    REQUIRE(attoid_b >= FIRST_USER_OID);
    REQUIRE(attoid_c >= FIRST_USER_OID);

    REQUIRE(test_computed_unregister(fx, table_oid, "b"));

    constexpr catalog::oid_t pg_cc = catalog::well_known_oid::pg_computed_column_table;

    {
        std::pmr::vector<std::uint64_t> kk{&fx.resource};
        kk.emplace_back(components::catalog::pg_computed_column_col::relid);
        auto batches = disk_test_helpers::read_ok(fx.invoke(&manager_disk_t::read_chunks_by_key,
                                                            fx.ctx(),
                                                            pg_cc,
                                                            std::move(kk),
                                                            test_probe::test_key_chunk(&fx.resource, table_oid),
                                                            std::pmr::vector<std::uint64_t>{&fx.resource}));
        std::uint64_t total = 0;
        for (const auto& c : batches) total += c.size();
        REQUIRE(total == 4);
    }

    {
        std::pmr::vector<std::uint64_t> kk{&fx.resource};
        kk.emplace_back(components::catalog::pg_computed_column_col::relid);
        auto batches = disk_test_helpers::read_ok(fx.invoke(&manager_disk_t::read_chunks_by_key,
                                                            fx.ctx(),
                                                            pg_cc,
                                                            std::move(kk),
                                                            test_probe::test_key_chunk(&fx.resource, table_oid),
                                                            std::pmr::vector<std::uint64_t>{&fx.resource}));
        std::vector<catalog::oid_t> dead_attoids;
        for (const auto& chunk : batches) {
            REQUIRE(chunk.column_count() >= 7);
            for (std::uint64_t i = 0; i < chunk.size(); ++i) {
                const auto rc = chunk.get_value<std::int64_t>(6, i);
                if (rc <= 0) {
                    dead_attoids.push_back(chunk.get_value<catalog::oid_t>(1, i));
                }
            }
        }
        REQUIRE(dead_attoids.size() == 1);
        REQUIRE(dead_attoids[0] == attoid_b);

        for (const auto attoid : dead_attoids) {
            disk_test_helpers::delete_rows_ok(fx, txn_ctx(), pg_cc, std::int64_t{1}, attoid);
        }
        std::set<catalog::oid_t> deletes_local{pg_cc};
        fx.invoke(&manager_disk_t::storage_publish_deletes, txn_ctx(), std::uint64_t{1000}, std::move(deletes_local));
    }

    {
        std::pmr::vector<std::uint64_t> kk{&fx.resource};
        kk.emplace_back(components::catalog::pg_computed_column_col::relid);
        auto batches = disk_test_helpers::read_ok(fx.invoke(&manager_disk_t::read_chunks_by_key,
                                                            fx.ctx(),
                                                            pg_cc,
                                                            std::move(kk),
                                                            test_probe::test_key_chunk(&fx.resource, table_oid),
                                                            std::pmr::vector<std::uint64_t>{&fx.resource}));
        std::uint64_t total = 0;
        for (const auto& c : batches) total += c.size();
        REQUIRE(total == 2);
        std::vector<std::string> names;
        for (const auto& chunk : batches) {
            for (std::uint64_t i = 0; i < chunk.size(); ++i) {
                names.emplace_back(chunk.get_value<std::string_view>(2, i));
            }
        }
        std::sort(names.begin(), names.end());
        REQUIRE(names == std::vector<std::string>{"a", "c"});
    }

    auto rs = test_probe::probe_table(fx, fx.ctx(), ns_oid, std::string("agg"));
    REQUIRE(rs.found);
    REQUIRE(rs.relkind == components::catalog::relkind::computed);
    REQUIRE(rs.columns.size() == 2);
}

// compact_relkind_g_storage(name, live_attnames) drops every storage column NOT in live_attnames
// (table_storage_t::drop_column's data_table_t rebuild) -- the operator_vacuum step 5b call site.
TEST_CASE("services::disk::ddl::vacuum_physical_compaction_removes_dropped_columns") {
    using components::types::complex_logical_type;
    using components::types::logical_type;
    using components::vector::data_chunk_t;

    fixture fx;
    auto ns_oid = test_create_namespace(fx, "nscompact");
    auto table_oid = test_create_table(fx,
                                       ns_oid,
                                       "agg",
                                       std::vector<components::table::column_definition_t>{},
                                       catalog::relkind::computed);
    REQUIRE(table_oid >= FIRST_USER_OID);

    // relkind='g' is passed explicitly here, not inferred from the empty column list.
    REQUIRE_FALSE(
        fx.invoke(&manager_disk_t::create_storage_disk,
                  components::execution_context_t{session_id_t{}, components::table::transaction_data{0, 0}, {}},
                  table_oid,
                  catalog::well_known_oid::main_database,
                  qualified_name_t{},
                  std::vector<components::table::column_definition_t>{},
                  /*is_computed=*/true)
            .has_error());

    auto attoid_a = test_computed_register(fx, table_oid, "a", components::catalog::well_known_oid::int64_type);
    auto attoid_b = test_computed_register(fx, table_oid, "b", components::catalog::well_known_oid::int64_type);
    auto attoid_c = test_computed_register(fx, table_oid, "c", components::catalog::well_known_oid::int64_type);
    REQUIRE(attoid_a >= FIRST_USER_OID);
    REQUIRE(attoid_b >= FIRST_USER_OID);
    REQUIRE(attoid_c >= FIRST_USER_OID);

    {
        std::pmr::vector<complex_logical_type> types(&fx.resource);
        for (auto n : {"a", "b", "c"}) {
            complex_logical_type t{logical_type::BIGINT};
            t.set_alias(n);
            types.push_back(std::move(t));
        }
        auto chunk = std::make_unique<data_chunk_t>(&fx.resource, types, 1);
        chunk->set_cardinality(1);
        chunk->set_value(0, 0, std::int64_t{1});
        chunk->set_value(1, 0, std::int64_t{2});
        chunk->set_value(2, 0, std::int64_t{3});
        components::execution_context_t append_ctx{session_id_t{},
                                                   components::table::transaction_data::committed(),
                                                   {},
                                                   table_oid};
        std::ignore = fx.invoke(&manager_disk_t::storage_append,
                                append_ctx,
                                table_oid,
                                std::pmr::vector<catalog::oid_t>(&fx.resource),
                                to_batch(&fx.resource, std::move(chunk)),
                                services::disk::insert_defaults_t{},
                                false);
    }

    {
        auto types = disk_test_helpers::read_ok(fx.invoke(&manager_disk_t::storage_types, session_id_t{}, table_oid));
        REQUIRE(types.size() == 3);
    }

    REQUIRE(test_computed_unregister(fx, table_oid, "b"));
    {
        constexpr catalog::oid_t pg_cc = catalog::well_known_oid::pg_computed_column_table;
        std::pmr::vector<std::uint64_t> kk{&fx.resource};
        kk.emplace_back(components::catalog::pg_computed_column_col::relid);
        auto batches = disk_test_helpers::read_ok(fx.invoke(&manager_disk_t::read_chunks_by_key,
                                                            fx.ctx(),
                                                            pg_cc,
                                                            std::move(kk),
                                                            test_probe::test_key_chunk(&fx.resource, table_oid),
                                                            std::pmr::vector<std::uint64_t>{&fx.resource}));
        std::vector<catalog::oid_t> dead_attoids;
        for (const auto& chunk : batches) {
            for (std::uint64_t i = 0; i < chunk.size(); ++i) {
                if (chunk.get_value<std::int64_t>(6, i) <= 0) {
                    dead_attoids.push_back(chunk.get_value<catalog::oid_t>(1, i));
                }
            }
        }
        for (const auto attoid : dead_attoids) {
            disk_test_helpers::delete_rows_ok(fx, txn_ctx(), pg_cc, std::int64_t{1}, attoid);
        }
        std::set<catalog::oid_t> deletes_local{pg_cc};
        fx.invoke(&manager_disk_t::storage_publish_deletes, txn_ctx(), std::uint64_t{1000}, std::move(deletes_local));
    }

    {
        std::set<std::string> live{"a", "c"};
        auto dropped = fx.invoke(&manager_disk_t::compact_relkind_g_storage, fx.ctx(), table_oid, std::move(live));
        REQUIRE_FALSE(dropped.has_error());
        REQUIRE(dropped.value() == 1);
    }

    {
        auto types = disk_test_helpers::read_ok(fx.invoke(&manager_disk_t::storage_types, session_id_t{}, table_oid));
        REQUIRE(types.size() == 2);
    }

    {
        std::set<std::string> live{"a", "c"};
        auto dropped = fx.invoke(&manager_disk_t::compact_relkind_g_storage, fx.ctx(), table_oid, std::move(live));
        REQUIRE_FALSE(dropped.has_error());
        REQUIRE(dropped.value() == 0);
    }

    {
        std::set<std::string> live{};
        auto dropped = fx.invoke(&manager_disk_t::compact_relkind_g_storage, fx.ctx(), table_oid, std::move(live));
        REQUIRE_FALSE(dropped.has_error());
        REQUIRE(dropped.value() == 2);
    }
    {
        auto types = disk_test_helpers::read_ok(fx.invoke(&manager_disk_t::storage_types, session_id_t{}, table_oid));
        REQUIRE(types.empty());
    }

    {
        const catalog::oid_t missing_oid{static_cast<unsigned>(FIRST_USER_OID) + 9999};
        std::set<std::string> live{};
        auto dropped = fx.invoke(&manager_disk_t::compact_relkind_g_storage, fx.ctx(), missing_oid, std::move(live));
        REQUIRE_FALSE(dropped.has_error());
        REQUIRE(dropped.value() == 0);
    }
}

TEST_CASE("services::disk::ddl::dynamic_schema_concurrent_insert_skip") {
    WARN("TODO: requires multi-session test fixture; covered indirectly via SQL-level tests today");
}

TEST_CASE("services::disk::ddl::dynamic_schema_wal_recovery_skip") {
    WARN("TODO: requires restart fixture; covered by test_recovery.cpp pattern but not yet for relkind='g'");
}

// storage_append for relkind='g': first chunk adopts its types (one-shot); later chunks match by
// alias and SILENTLY DROP unknown columns -- growth needs an explicit add_column path, not the INSERT.
TEST_CASE("services::disk::ddl::storage_expand_on_write_for_dynamic_schema") {
    using components::types::complex_logical_type;
    using components::types::logical_type;
    using components::vector::data_chunk_t;

    fixture fx;
    auto ns_oid = test_create_namespace(fx, "nsdyn");
    auto table_oid = test_create_table(fx,
                                       ns_oid,
                                       "docs",
                                       std::vector<components::table::column_definition_t>{},
                                       catalog::relkind::computed);
    REQUIRE(table_oid >= FIRST_USER_OID);

    REQUIRE_FALSE(
        fx.invoke(&manager_disk_t::create_storage_disk,
                  components::execution_context_t{session_id_t{}, components::table::transaction_data{0, 0}, {}},
                  table_oid,
                  catalog::well_known_oid::main_database,
                  qualified_name_t{},
                  std::vector<components::table::column_definition_t>{},
                  /*is_computed=*/true)
            .has_error());

    auto append_ctx = [&](catalog::oid_t toid) {
        return components::execution_context_t{session_id_t{},
                                               components::table::transaction_data::committed(),
                                               {},
                                               toid};
    };

    auto build_chunk = [&](std::vector<std::pair<std::string, complex_logical_type>> cols,
                           std::function<void(data_chunk_t&)> filler,
                           uint64_t rows) {
        std::pmr::vector<complex_logical_type> types(&fx.resource);
        for (auto& [name, ty] : cols) {
            ty.set_alias(name);
            types.push_back(std::move(ty));
        }
        auto chunk = std::make_unique<data_chunk_t>(&fx.resource, types, rows);
        chunk->set_cardinality(rows);
        filler(*chunk);
        return chunk;
    };

    auto attoid_a = test_computed_register(fx, table_oid, "a", components::catalog::well_known_oid::int64_type);
    REQUIRE(attoid_a >= FIRST_USER_OID);
    {
        auto chunk = build_chunk(
            {{"a", complex_logical_type{logical_type::BIGINT}}},
            [&](data_chunk_t& c) { c.set_value(0, 0, std::int64_t{1}); },
            /*rows=*/1);
        auto append_r = fx.invoke(&manager_disk_t::storage_append,
                                  append_ctx(table_oid),
                                  table_oid,
                                  std::pmr::vector<catalog::oid_t>(&fx.resource),
                                  to_batch(&fx.resource, std::move(chunk)),
                                  services::disk::insert_defaults_t{},
                                  false);
        REQUIRE_FALSE(append_r.has_error());
        REQUIRE(append_r.value().count == 1);
    }

    // Schema frozen at 1 column by the first append: "b" is silently dropped, row count grows
    // to 2 but column count stays 1.
    auto attoid_b = test_computed_register(fx, table_oid, "b", components::catalog::well_known_oid::string_type);
    REQUIRE(attoid_b >= FIRST_USER_OID);
    {
        auto chunk = build_chunk(
            {{"a", complex_logical_type{logical_type::BIGINT}}, {"b", complex_logical_type{logical_type::TEXT}}},
            [&](data_chunk_t& c) {
                c.set_value(0, 0, std::int64_t{2});
                c.set_value(1, 0, std::string_view("x"));
            },
            /*rows=*/1);
        std::ignore = fx.invoke(&manager_disk_t::storage_append,
                                append_ctx(table_oid),
                                table_oid,
                                std::pmr::vector<catalog::oid_t>(&fx.resource),
                                to_batch(&fx.resource, std::move(chunk)),
                                services::disk::insert_defaults_t{},
                                false);
    }

    {
        // Bug #96 fix: storage_append now auto-extends the live schema when a chunk brings new
        // columns; pre-existing rows get NULL-equivalent (zero-initialized) values.
        auto types = disk_test_helpers::read_ok(fx.invoke(&manager_disk_t::storage_types, session_id_t{}, table_oid));
        REQUIRE(types.size() == 2);
        REQUIRE(drain_row_count(fx, table_oid) == 2);
    }

    auto attoid_c = test_computed_register(fx, table_oid, "c", components::catalog::well_known_oid::float64_type);
    REQUIRE(attoid_c >= FIRST_USER_OID);
    {
        auto chunk = build_chunk(
            {{"a", complex_logical_type{logical_type::BIGINT}},
             {"b", complex_logical_type{logical_type::TEXT}},
             {"c", complex_logical_type{logical_type::DOUBLE}}},
            [&](data_chunk_t& c) {
                c.set_value(0, 0, std::int64_t{3});
                c.set_value(1, 0, std::string_view("y"));
                c.set_value(2, 0, double{3.14});
            },
            /*rows=*/1);
        std::ignore = fx.invoke(&manager_disk_t::storage_append,
                                append_ctx(table_oid),
                                table_oid,
                                std::pmr::vector<catalog::oid_t>(&fx.resource),
                                to_batch(&fx.resource, std::move(chunk)),
                                services::disk::insert_defaults_t{},
                                false);
    }

    {
        auto types = disk_test_helpers::read_ok(fx.invoke(&manager_disk_t::storage_types, session_id_t{}, table_oid));
        REQUIRE(types.size() == 3);
        REQUIRE(drain_row_count(fx, table_oid) == 3);
    }

    auto rs = test_probe::probe_table(fx, fx.ctx(), ns_oid, std::string("docs"));
    REQUIRE(rs.found);
    REQUIRE(rs.relkind == components::catalog::relkind::computed);
    REQUIRE(rs.columns.size() == 3);
}

TEST_CASE("services::disk::ddl::drop_storage_many_erases_n") {
    using components::types::complex_logical_type;
    using components::types::logical_type;
    using components::vector::data_chunk_t;

    fixture fx;

    constexpr std::size_t N = 4;
    auto oids = fx.invoke(&manager_disk_t::allocate_oids_batch,
                          components::table::transaction_data::committed(),
                          std::size_t{N + 1});
    REQUIRE(oids.size() == N + 1);

    std::vector<catalog::oid_t> targets(oids.begin(), oids.begin() + N);
    const catalog::oid_t survivor = oids[N];

    auto append_one = [&](catalog::oid_t oid, std::int64_t kval) {
        std::pmr::vector<complex_logical_type> types(&fx.resource);
        for (auto n : {"k", "payload"}) {
            complex_logical_type t{logical_type::BIGINT};
            t.set_alias(n);
            types.push_back(std::move(t));
        }
        auto chunk = std::make_unique<data_chunk_t>(&fx.resource, types, 1);
        chunk->set_cardinality(1);
        chunk->set_value(0, 0, kval);
        chunk->set_value(1, 0, std::int64_t{kval * 10});
        components::execution_context_t append_ctx{session_id_t{},
                                                   components::table::transaction_data::committed(),
                                                   {},
                                                   oid};
        std::ignore = fx.invoke(&manager_disk_t::storage_append,
                                append_ctx,
                                oid,
                                std::pmr::vector<catalog::oid_t>(&fx.resource),
                                to_batch(&fx.resource, std::move(chunk)),
                                services::disk::insert_defaults_t{},
                                false);
    };

    for (std::size_t i = 0; i < N; ++i) {
        REQUIRE_FALSE(
            fx.invoke(&manager_disk_t::create_storage_disk,
                      components::execution_context_t{session_id_t{}, components::table::transaction_data{0, 0}, {}},
                      targets[i],
                      well_known_oid::main_database,
                      qualified_name_t{},
                      std::vector<components::table::column_definition_t>{},
                      /*is_computed=*/true)
                .has_error());
        append_one(targets[i], static_cast<std::int64_t>(i + 1));
    }
    REQUIRE_FALSE(
        fx.invoke(&manager_disk_t::create_storage_disk,
                  components::execution_context_t{session_id_t{}, components::table::transaction_data{0, 0}, {}},
                  survivor,
                  well_known_oid::main_database,
                  qualified_name_t{},
                  std::vector<components::table::column_definition_t>{},
                  /*is_computed=*/true)
            .has_error());
    append_one(survivor, std::int64_t{777});

    for (std::size_t i = 0; i < N; ++i) {
        REQUIRE(fx.boot.has_storage(targets[i]));
        auto rows =
            disk_test_helpers::read_ok(fx.invoke(&manager_disk_t::storage_total_rows, session_id_t{}, targets[i]));
        REQUIRE(rows == 1);
    }
    REQUIRE(fx.boot.has_storage(survivor));
    REQUIRE(disk_test_helpers::read_ok(fx.invoke(&manager_disk_t::storage_total_rows, session_id_t{}, survivor)) == 1);

    {
        std::pmr::vector<catalog::oid_t> drop_oids{&fx.resource};
        for (auto oid : targets) drop_oids.push_back(oid);
        fx.invoke(&manager_disk_t::drop_storage_many, session_id_t{}, std::move(drop_oids));
    }

    for (std::size_t i = 0; i < N; ++i) {
        REQUIRE_FALSE(fx.boot.has_storage(targets[i]));
        // A dropped storage's row count is a refusal, not 0 -- the "dropped" vs "still there and
        // emptied" distinction this case is named after.
        {
            auto rows = fx.invoke(&manager_disk_t::storage_total_rows, session_id_t{}, targets[i]);
            REQUIRE(rows.has_error());
            REQUIRE(rows.error().type == core::error_code_t::internal_error);
        }
        std::pmr::vector<std::uint64_t> key_cols{&fx.resource};
        key_cols.emplace_back(0);
        // A dropped storage cannot be read at all: the keyed read reports internal_error instead of an empty result.
        auto dropped_read = fx.invoke(&manager_disk_t::read_chunks_by_key,
                                      fx.ctx(),
                                      targets[i],
                                      std::move(key_cols),
                                      test_probe::test_key_chunk(&fx.resource, static_cast<std::int64_t>(i + 1)),
                                      std::pmr::vector<std::uint64_t>{&fx.resource});
        REQUIRE(dropped_read.has_error());
        REQUIRE(dropped_read.error().type == core::error_code_t::internal_error);
    }

    REQUIRE(fx.boot.has_storage(survivor));
    REQUIRE(disk_test_helpers::read_ok(fx.invoke(&manager_disk_t::storage_total_rows, session_id_t{}, survivor)) == 1);
    {
        std::pmr::vector<std::uint64_t> key_cols{&fx.resource};
        key_cols.emplace_back(0);
        auto chunks = disk_test_helpers::read_ok(fx.invoke(&manager_disk_t::read_chunks_by_key,
                                                           fx.ctx(),
                                                           survivor,
                                                           std::move(key_cols),
                                                           test_probe::test_key_chunk(&fx.resource, std::int64_t{777}),
                                                           std::pmr::vector<std::uint64_t>{&fx.resource}));
        std::uint64_t total = 0;
        for (const auto& c : chunks) total += c.size();
        REQUIRE(total == 1);
    }
}

// mark_storage_dropped_many records N GC entries in one call; reclaim happens later, when
// on_horizon_advanced passes dropped_at_commit_id (marking alone removes neither storages_ nor files).
TEST_CASE("services::disk::ddl::mark_storage_dropped_many_records_n_gc_entries") {
    using components::table::column_definition_t;
    using components::types::complex_logical_type;
    using components::types::logical_type;

    fixture fx;

    constexpr std::size_t N = 3;
    auto oids = fx.invoke(&manager_disk_t::allocate_oids_batch,
                          components::table::transaction_data::committed(),
                          std::size_t{N + 1});
    REQUIRE(oids.size() == N + 1);
    std::vector<catalog::oid_t> targets(oids.begin(), oids.begin() + N);
    const catalog::oid_t survivor = oids[N];

    // .otbx path layout mirrors manager_disk_t::create_storage_disk: <config.path>/<db_oid>/<tbl_oid>/table.otbx
    constexpr catalog::oid_t db_oid = well_known_oid::main_database;
    auto otbx_path_for = [&](catalog::oid_t tbl) {
        return std::filesystem::path(ddl_dir()) / std::to_string(static_cast<unsigned>(db_oid)) /
               std::to_string(static_cast<unsigned>(tbl)) / "table.otbx";
    };

    auto make_disk_storage = [&](catalog::oid_t tbl) {
        std::vector<column_definition_t> cols;
        cols.emplace_back("k", complex_logical_type{logical_type::BIGINT});
        REQUIRE_FALSE(
            fx.invoke(&manager_disk_t::create_storage_disk,
                      components::execution_context_t{session_id_t{}, components::table::transaction_data{0, 0}, {}},
                      tbl,
                      db_oid,
                      qualified_name_t{},
                      std::move(cols),
                      /*is_computed=*/false)
                .has_error());
    };

    for (auto oid : targets) make_disk_storage(oid);
    make_disk_storage(survivor);

    for (auto oid : targets) REQUIRE(std::filesystem::exists(otbx_path_for(oid)));
    REQUIRE(std::filesystem::exists(otbx_path_for(survivor)));

    constexpr std::uint64_t D = 5000;
    {
        std::pmr::vector<catalog::oid_t> mark_oids{&fx.resource};
        std::pmr::vector<qualified_name_t> mark_names{&fx.resource};
        for (auto oid : targets) {
            mark_oids.push_back(oid);
            mark_names.emplace_back();
        }
        REQUIRE_FALSE(
            fx.invoke(&manager_disk_t::mark_storage_dropped_many,
                      components::execution_context_t{session_id_t{}, components::table::transaction_data{D, 0}, {}},
                      std::move(mark_oids),
                      std::move(mark_names))
                .has_error());
    }

    for (auto oid : targets) REQUIRE(std::filesystem::exists(otbx_path_for(oid)));

    fx.invoke(&manager_disk_t::on_horizon_advanced, D);
    for (auto oid : targets) REQUIRE(std::filesystem::exists(otbx_path_for(oid)));

    fx.invoke(&manager_disk_t::on_horizon_advanced, D + 1);
    for (auto oid : targets) REQUIRE_FALSE(std::filesystem::exists(otbx_path_for(oid)));

    REQUIRE(std::filesystem::exists(otbx_path_for(survivor)));
}

// relkind='g' tables get no pg_attribute rows on creation; versioned fields live in pg_computed_column instead.
TEST_CASE("services::disk::ddl::computing_table_pg_attribute_empty") {
    fixture fx;
    auto ns_oid = test_create_namespace(fx, "nscempty");
    auto table_oid = test_create_table(fx,
                                       ns_oid,
                                       "agg",
                                       std::vector<components::table::column_definition_t>{},
                                       catalog::relkind::computed);
    REQUIRE(table_oid >= FIRST_USER_OID);
    auto rr = test_probe::probe_table(fx, fx.ctx(), ns_oid, std::string("agg"));
    REQUIRE(rr.found);
    REQUIRE(rr.relkind == components::catalog::relkind::computed);
    REQUIRE(rr.columns.empty());

    test_computed_append_simple(fx, table_oid, "count", components::catalog::well_known_oid::int64_type);
    auto rr2 = test_probe::probe_table(fx, fx.ctx(), ns_oid, std::string("agg"));
    REQUIRE(rr2.found);
    REQUIRE(rr2.relkind == components::catalog::relkind::computed);
    REQUIRE(rr2.columns.size() == 1);
    REQUIRE(rr2.columns[0].attname == "count");
    REQUIRE(rr2.columns[0].atttypid == components::catalog::well_known_oid::int64_type);
}

// A bare pg_catalog_append_range_t collapses all three of append_pg_catalog_row's failures --
// refused append, failed cast, and no-storage -- into {oid, 0, 0}, read as "nothing to write."
TEST_CASE("services::disk::ddl::catalog_append_refuses_when_the_owner_has_no_storage") {
    fixture fx;

    const auto* def = catalog::find_system_table(catalog::well_known_oid::pg_class_table);
    REQUIRE(def != nullptr);
    std::pmr::vector<components::types::complex_logical_type> types(&fx.resource);
    for (const auto& c : def->columns) {
        types.push_back(c.type());
    }
    components::vector::data_chunk_t row(&fx.resource, types, 1);
    row.set_cardinality(1);
    row.set_value(0, 0, catalog::oid_t{static_cast<unsigned>(FIRST_USER_OID) + 900});
    row.set_value(1, 0, std::string_view("nowhere"));
    row.set_value(2, 0, catalog::oid_t{static_cast<unsigned>(FIRST_USER_OID) + 1});
    row.set_value(3, 0, std::string_view("r"));
    row.set_value(4, 0, std::string_view("d"));

    const catalog::oid_t nowhere{static_cast<unsigned>(FIRST_USER_OID) + 4242};
    auto refused = fx.invoke(&manager_disk_t::append_pg_catalog_row, fx.ctx(), nowhere, std::move(row));
    REQUIRE(refused.has_error());
    CHECK(refused.error().type == core::error_code_t::io_error);

    // And the ONE legitimate zero: an empty row is nothing to write, and stays a no-op.
    components::vector::data_chunk_t empty(&fx.resource, types, 1);
    empty.set_cardinality(0);
    auto no_op = fx.invoke(&manager_disk_t::append_pg_catalog_row,
                           fx.ctx(),
                           catalog::well_known_oid::pg_class_table,
                           std::move(empty));
    REQUIRE_FALSE(no_op.has_error());
    CHECK(no_op.value().count == 0);
}

// The catalog append path's cast runs and its result is the row: a DOUBLE cell for the UINTEGER oid
// column is stored as the UINTEGER it casts to (a dropped cast would store the double's bytes).
TEST_CASE("services::disk::ddl::catalog_append_stores_the_cast_result_not_the_raw_cell") {
    fixture fx;
    auto ns_oid = test_create_namespace(fx, "nscast");

    const auto* def = catalog::find_system_table(catalog::well_known_oid::pg_class_table);
    REQUIRE(def != nullptr);
    std::pmr::vector<components::types::complex_logical_type> types(&fx.resource);
    for (const auto& c : def->columns) {
        types.push_back(c.type());
    }
    constexpr catalog::oid_t probe_oid{static_cast<unsigned>(FIRST_USER_OID) + 777};
    types[0] = components::types::complex_logical_type{components::types::logical_type::DOUBLE};
    components::vector::data_chunk_t row(&fx.resource, types, 1);
    row.set_cardinality(1);
    row.set_value(0, 0, static_cast<double>(static_cast<unsigned>(probe_oid)));
    row.set_value(1, 0, std::string_view("cast_probe"));
    row.set_value(2, 0, ns_oid);
    row.set_value(3, 0, std::string_view("r"));
    row.set_value(4, 0, std::string_view("d"));

    auto rng = disk_test_helpers::append_ok(fx.invoke(&manager_disk_t::append_pg_catalog_row,
                                                      fx.ctx(),
                                                      catalog::well_known_oid::pg_class_table,
                                                      std::move(row)));
    CHECK(rng.table_oid == catalog::well_known_oid::pg_class_table);

    // The row reads back with the oid the cast produced -- not a NULL, not a 0, not the text.
    auto probe = test_probe::probe_table(fx, fx.ctx(), ns_oid, std::string("cast_probe"));
    REQUIRE(probe.found);
    CHECK(probe.oid == probe_oid);
}

// A TEXT cell for a numeric catalog column has no cast: the append refuses, no row is stored.
TEST_CASE("services::disk::ddl::catalog_append_refuses_a_string_cell_for_a_numeric_column") {
    fixture fx;
    auto ns_oid = test_create_namespace(fx, "nsstrcast");

    const auto* def = catalog::find_system_table(catalog::well_known_oid::pg_class_table);
    REQUIRE(def != nullptr);
    std::pmr::vector<components::types::complex_logical_type> types(&fx.resource);
    for (const auto& c : def->columns) {
        types.push_back(c.type());
    }
    constexpr catalog::oid_t probe_oid{static_cast<unsigned>(FIRST_USER_OID) + 778};
    types[0] = components::types::complex_logical_type{components::types::logical_type::TEXT};
    components::vector::data_chunk_t row(&fx.resource, types, 1);
    row.set_cardinality(1);
    row.set_value(0, 0, std::string_view(std::to_string(static_cast<unsigned>(probe_oid))));
    row.set_value(1, 0, std::string_view("str_cast_probe"));
    row.set_value(2, 0, ns_oid);
    row.set_value(3, 0, std::string_view("r"));
    row.set_value(4, 0, std::string_view("d"));

    auto appended = fx.invoke(&manager_disk_t::append_pg_catalog_row,
                              fx.ctx(),
                              catalog::well_known_oid::pg_class_table,
                              std::move(row));
    REQUIRE(appended.has_error());
    CHECK(appended.error().type == core::error_code_t::internal_error);

    auto probe = test_probe::probe_table(fx, fx.ctx(), ns_oid, std::string("str_cast_probe"));
    CHECK_FALSE(probe.found);
}

// A numeric cell that does not fit the catalog column is refused, not truncated into another oid.
TEST_CASE("services::disk::ddl::catalog_append_refuses_a_numeric_cell_that_does_not_fit") {
    fixture fx;
    auto ns_oid = test_create_namespace(fx, "nsrange");

    const auto* def = catalog::find_system_table(catalog::well_known_oid::pg_class_table);
    REQUIRE(def != nullptr);
    std::pmr::vector<components::types::complex_logical_type> types(&fx.resource);
    for (const auto& c : def->columns) {
        types.push_back(c.type());
    }
    types[0] = components::types::complex_logical_type{components::types::logical_type::UBIGINT};
    components::vector::data_chunk_t row(&fx.resource, types, 1);
    row.set_cardinality(1);
    row.set_value(0, 0, (std::uint64_t{1} << 32) + std::uint64_t{static_cast<unsigned>(FIRST_USER_OID) + 779});
    row.set_value(1, 0, std::string_view("range_probe"));
    row.set_value(2, 0, ns_oid);
    row.set_value(3, 0, std::string_view("r"));
    row.set_value(4, 0, std::string_view("d"));

    auto appended = fx.invoke(&manager_disk_t::append_pg_catalog_row,
                              fx.ctx(),
                              catalog::well_known_oid::pg_class_table,
                              std::move(row));
    REQUIRE(appended.has_error());
    CHECK(appended.error().type == core::error_code_t::internal_error);

    auto probe = test_probe::probe_table(fx, fx.ctx(), ns_oid, std::string("range_probe"));
    CHECK_FALSE(probe.found);
}

// A replay mutation for a table with no storage must be refused: a miss here isn't "not owned by
// this agent" but "storage missing" -- silently dropping it would leave WAL-deleted rows alive.
TEST_CASE("services::disk::ddl::replay_mutations_refuse_when_the_owner_has_no_storage") {
    fixture fx;

    const catalog::oid_t nowhere{static_cast<unsigned>(FIRST_USER_OID) + 4243};
    const catalog::oid_t grown_attoid{static_cast<unsigned>(FIRST_USER_OID) + 4244};
    std::pmr::vector<std::int64_t> ids(&fx.resource);
    ids.push_back(0);
    const std::pmr::vector<catalog::oid_t> one_attoid({grown_attoid}, &fx.resource);

    CHECK(services::disk::apply_journalled_delete(&fx.resource,
                                                  fx.boot.entry(nowhere),
                                                  nowhere,
                                                  ids,
                                                  1,
                                                  components::table::transaction_data::committed())
              .type == core::error_code_t::io_error);

    std::pmr::vector<components::types::complex_logical_type> upd_types(&fx.resource);
    upd_types.push_back(components::types::complex_logical_type{components::types::logical_type::BIGINT});
    components::vector::data_chunk_t upd(&fx.resource, upd_types, 1);
    upd.set_cardinality(1);
    upd.set_value(0, 0, std::int64_t{7});
    CHECK(services::disk::apply_journalled_update(&fx.resource,
                                                  fx.boot.entry(nowhere),
                                                  nowhere,
                                                  ids,
                                                  one_attoid,
                                                  upd,
                                                  components::table::transaction_data::committed())
              .error()
              .type == core::error_code_t::io_error);

    auto added_type = components::types::complex_logical_type{components::types::logical_type::BIGINT};
    added_type.set_alias("grown");
    std::pmr::vector<components::types::complex_logical_type> schema_types(&fx.resource);
    schema_types.push_back(added_type);
    components::vector::data_chunk_t schema_chunk(&fx.resource, schema_types, 1);
    schema_chunk.set_cardinality(0);
    CHECK(services::disk::apply_journalled_add_columns(&fx.resource,
                                                       fx.boot.entry(nowhere),
                                                       nowhere,
                                                       one_attoid,
                                                       schema_chunk,
                                                       1)
              .type == core::error_code_t::io_error);

    std::pmr::vector<std::int64_t> no_ids(&fx.resource);
    CHECK(services::disk::apply_journalled_delete(&fx.resource,
                                                  fx.boot.entry(nowhere),
                                                  nowhere,
                                                  no_ids,
                                                  0,
                                                  components::table::transaction_data::committed())
              .type == core::error_code_t::none);

    auto ns_oid = test_create_namespace(fx, "nsreplay");
    std::vector<components::table::column_definition_t> cols;
    cols.emplace_back("id", components::types::complex_logical_type{components::types::logical_type::BIGINT});
    auto table_oid = test_create_table(fx, ns_oid, "replayed", cols, catalog::relkind::regular, &cols);
    REQUIRE(table_oid >= FIRST_USER_OID);
    const auto otbx = std::filesystem::path(ddl_dir()) / std::to_string(static_cast<unsigned>(ns_oid)) /
                      std::to_string(static_cast<unsigned>(table_oid)) / "table.otbx";
    std::filesystem::create_directories(otbx.parent_path());
    REQUIRE_FALSE(fx.boot.create_storage_disk_sync(table_oid, cols, otbx, /*is_computed=*/false).contains_error());
    REQUIRE(fx.boot.has_storage(table_oid));
    CHECK(services::disk::apply_journalled_add_columns(&fx.resource,
                                                       fx.boot.entry(table_oid),
                                                       table_oid,
                                                       one_attoid,
                                                       schema_chunk,
                                                       1)
              .type == core::error_code_t::none);
}
