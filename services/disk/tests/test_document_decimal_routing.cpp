#include <catch2/catch_test_macros.hpp>

#include "disk_test_helpers.hpp"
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
#include <core/pmr.hpp>
#include <services/disk/manager_disk.hpp>

#include <components/log/test/test_log.hpp>
#include <core/tests/wait_ready.hpp>
#include <filesystem>
#include <services/disk/tests/test_directory.hpp>
#include <services/engine/bootstrap_token_def.hpp>
#include <thread>
#include <unistd.h>

// The write path matches an incoming column by name (plus the bare enum on a computed table), so
// DECIMAL(12,4) could land in a DECIMAL(10,2) column: a SIGABRT in debug, a silent x100 misread under NDEBUG.

using namespace services::disk;
namespace catalog = components::catalog;
using session_id_t = components::session::session_id_t;

namespace {
    using namespace disk_test_helpers;
    using components::types::complex_logical_type;
    using components::types::logical_type;
    using components::vector::data_chunk_t;

    std::string dec_dir() {
        static std::string p = "/tmp/test_otterbrix_dec_route_" + std::to_string(::getpid());
        return p;
    }
    void cleanup() { std::filesystem::remove_all(dec_dir()); }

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
                configuration::config_disk c{dec_dir()};
                c.path = dec_dir();
                return c;
            }())
            , manager(actor_zeta::spawn<manager_disk_t>(&resource,
                                                        scheduler,
                                                        scheduler,
                                                        test_directory::created(disk_config),
                                                        log,
                                                        configuration::pump_intervals_t{})) {
            cleanup();
            std::filesystem::create_directories(dec_dir());
            REQUIRE_FALSE(boot.bootstrap_system_tables_sync().contains_error());
        }
        ~fixture() {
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
    };

    std::pmr::memory_resource* decimal_resource() {
        static core::pmr::otterbrix_resource arena;
        return &arena;
    }

    complex_logical_type decimal_with_alias(uint8_t width, uint8_t scale, const char* alias) {
        auto created = complex_logical_type::create_decimal(decimal_resource(), width, scale);
        REQUIRE_FALSE(created.has_error());
        auto t = std::move(created.value());
        t.set_alias(alias);
        return t;
    }

    std::pmr::vector<data_chunk_t>
    decimal_batch(std::pmr::memory_resource* r, uint8_t width, uint8_t scale, const char* alias, int64_t raw) {
        std::pmr::vector<complex_logical_type> types(r);
        types.push_back(decimal_with_alias(width, scale, alias));
        data_chunk_t chunk(r, types, 1);
        chunk.set_cardinality(1);
        chunk.data[0].data<int64_t>()[0] = raw;
        std::pmr::vector<data_chunk_t> batch(r);
        batch.emplace_back(std::move(chunk));
        return batch;
    }

    components::execution_context_t append_ctx(catalog::oid_t table_oid) {
        return components::execution_context_t{session_id_t{},
                                               components::table::transaction_data::committed(),
                                               {},
                                               table_oid};
    }
} // namespace

TEST_CASE("services::disk::document_decimal::second_scale_refuses_instead_of_merging") {
    fixture fx;
    auto ns_oid = test_create_namespace(fx, "docns");
    auto table_oid = test_create_computing_table(fx, ns_oid, "docs");
    REQUIRE(table_oid >= catalog::FIRST_USER_OID);
    std::vector<components::table::column_definition_t> no_columns;
    REQUIRE_FALSE(
        fx.invoke(&manager_disk_t::create_storage_disk,
                  components::execution_context_t{session_id_t{}, components::table::transaction_data{0, 0}, {}},
                  table_oid,
                  catalog::well_known_oid::main_database,
                  qualified_name_t{},
                  no_columns,
                  /*is_computed=*/true)
            .has_error());

    {
        auto appended = fx.invoke(&manager_disk_t::storage_append,
                                  append_ctx(table_oid),
                                  table_oid,
                                  std::pmr::vector<catalog::oid_t>(&fx.resource),
                                  decimal_batch(&fx.resource, 10, 2, "x", 150),
                                  services::disk::insert_defaults_t{},
                                  false);
        REQUIRE_FALSE(appended.has_error());
        REQUIRE(appended.value().count == 1);
    }

    {
        auto appended = fx.invoke(&manager_disk_t::storage_append,
                                  append_ctx(table_oid),
                                  table_oid,
                                  std::pmr::vector<catalog::oid_t>(&fx.resource),
                                  decimal_batch(&fx.resource, 12, 4, "x", 27182),
                                  services::disk::insert_defaults_t{},
                                  false);
        REQUIRE(appended.has_error());
    }

    // The refusal costs one statement, not the table: the original parameterization still appends after it.
    {
        auto appended = fx.invoke(&manager_disk_t::storage_append,
                                  append_ctx(table_oid),
                                  table_oid,
                                  std::pmr::vector<catalog::oid_t>(&fx.resource),
                                  decimal_batch(&fx.resource, 10, 2, "x", 275),
                                  services::disk::insert_defaults_t{},
                                  false);
        REQUIRE_FALSE(appended.has_error());
        REQUIRE(appended.value().start_row == 1);
        REQUIRE(appended.value().count == 1);
    }
}

TEST_CASE("services::disk::document_decimal::regular_table_refuses_parameterization_drift") {
    fixture fx;
    auto ns_oid = test_create_namespace(fx, "regns");
    std::vector<components::table::column_definition_t> cols;
    {
        auto created = complex_logical_type::create_decimal(&fx.resource, 10, 2);
        REQUIRE_FALSE(created.has_error());
        cols.emplace_back("x", std::move(created.value()));
    }
    auto table_oid = test_create_table(fx, ns_oid, "prices", cols);
    REQUIRE(table_oid >= catalog::FIRST_USER_OID);
    REQUIRE_FALSE(
        fx.invoke(&manager_disk_t::create_storage_disk,
                  components::execution_context_t{session_id_t{}, components::table::transaction_data{0, 0}, {}},
                  table_oid,
                  catalog::well_known_oid::main_database,
                  qualified_name_t{},
                  cols,
                  /*is_computed=*/false)
            .has_error());

    {
        auto appended = fx.invoke(&manager_disk_t::storage_append,
                                  append_ctx(table_oid),
                                  table_oid,
                                  std::pmr::vector<catalog::oid_t>(cols.size(), catalog::INVALID_OID, &fx.resource),
                                  decimal_batch(&fx.resource, 10, 2, "x", 999),
                                  services::disk::insert_defaults_t{},
                                  false);
        REQUIRE_FALSE(appended.has_error());
    }

    {
        auto appended = fx.invoke(&manager_disk_t::storage_append,
                                  append_ctx(table_oid),
                                  table_oid,
                                  std::pmr::vector<catalog::oid_t>(cols.size(), catalog::INVALID_OID, &fx.resource),
                                  decimal_batch(&fx.resource, 12, 4, "x", 12345),
                                  services::disk::insert_defaults_t{},
                                  false);
        REQUIRE(appended.has_error());
    }
}
