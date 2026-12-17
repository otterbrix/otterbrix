#include "catalog_probe.hpp"

#include <catch2/catch_test_macros.hpp>

// actor-zeta/spawn.hpp uses std::unique_ptr but does not include <memory>
#include <memory>

#include <actor-zeta/spawn.hpp>
#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/information_schema.hpp>
#include <components/catalog/system_table_schemas.hpp>
#include <components/log/log.hpp>
#include <components/table/storage/single_file_block_manager.hpp>
#include <components/table/test/fault_injection_file.hpp>
#include <core/non_thread_scheduler/scheduler_test.hpp>
#include <services/disk/manager_disk.hpp>

#include "disk_test_helpers.hpp"

#include <components/log/test/test_log.hpp>
#include <core/tests/wait_ready.hpp>
#include <filesystem>
#include <fstream>
#include <limits>
#include <services/disk/tests/test_directory.hpp>
#include <services/engine/bootstrap_token_def.hpp>
#include <stdexcept>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace services::disk;
using namespace components::catalog;

namespace {
    std::string boot_test_dir() {
        static std::string path = "/tmp/test_otterbrix_sysboot_" + std::to_string(::getpid());
        return path;
    }
    void cleanup_boot_dir() { std::filesystem::remove_all(boot_test_dir()); }

    std::filesystem::path sys_dir_for(const std::filesystem::path& base) {
        return base / std::to_string(static_cast<unsigned>(components::catalog::well_known_oid::main_database));
    }
    // Layout is OID-keyed: <base>/<db_oid>/<table_oid>/table.otbx.
    std::filesystem::path coll_dir_for(const std::filesystem::path& base, components::catalog::oid_t tbl_oid) {
        return sys_dir_for(base) / std::to_string(static_cast<unsigned>(tbl_oid));
    }
    std::filesystem::path otbx_for(const std::filesystem::path& base, components::catalog::oid_t tbl_oid) {
        return coll_dir_for(base, tbl_oid) / "table.otbx";
    }

    struct disk_only_fixture {
        core::pmr::otterbrix_resource resource;
        log_t log;
        core::non_thread_scheduler::scheduler_test_t* scheduler;
        configuration::config_disk disk_config;
        std::unique_ptr<manager_disk_t, actor_zeta::pmr::deleter_t> manager;
        manager_disk_t::bootstrap_t boot{*manager, services::bootstrap_token_t{}};

        explicit disk_only_fixture(const std::filesystem::path& path)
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

        ~disk_only_fixture() {
            // Destroy the manager first: its dtor joins the loop thread, which may still enqueue onto the scheduler.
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

        components::execution_context_t ctx() {
            return components::execution_context_t{components::session::session_id_t{},
                                                   components::table::transaction_data::committed(),
                                                   {}};
        }

        void checkpoint(services::wal::id_t wal_id) {
            auto [_, cf] = actor_zeta::otterbrix::send(manager->address(),
                                                       &manager_disk_t::checkpoint_all,
                                                       components::session::session_id_t{},
                                                       wal_id,
                                                       std::numeric_limits<uint64_t>::max());
            REQUIRE(test_helpers::wait_ready(cf, scheduler));
            // Sealed floor can never run ahead of the wal id this round reports.
            auto sealed = std::move(cf).take_ready();
            REQUIRE(sealed <= wal_id);
        }
    };

    class one_table_fault_scope_t final
        : public components::table::storage::single_file_block_manager_t::file_handle_interposer_t {
    public:
        one_table_fault_scope_t(otterbrix_test::fault_plan_t& plan, std::string path_marker)
            : plan_(plan)
            , marker_(std::move(path_marker)) {
            components::table::storage::single_file_block_manager_t::dev_set_file_interposer(this);
        }
        ~one_table_fault_scope_t() override {
            components::table::storage::single_file_block_manager_t::dev_set_file_interposer(nullptr);
        }

        std::unique_ptr<core::filesystem::file_handle_t>
        wrap(std::unique_ptr<core::filesystem::file_handle_t> inner) override {
            if (inner == nullptr || inner->path().string().find(marker_) == std::string::npos) {
                return inner;
            }
            return std::make_unique<otterbrix_test::faulty_file_handle_t>(std::move(inner), plan_);
        }

    private:
        otterbrix_test::fault_plan_t& plan_;
        std::string marker_;
    };

    void append_rows(disk_only_fixture& fx, components::catalog::oid_t table_oid, uint64_t count) {
        std::pmr::vector<components::types::complex_logical_type> types(&fx.resource);
        components::types::complex_logical_type t{components::types::logical_type::BIGINT};
        t.set_alias("value");
        types.push_back(std::move(t));
        components::vector::data_chunk_t chunk(&fx.resource, types, count);
        chunk.set_cardinality(count);
        for (uint64_t i = 0; i < count; i++) {
            chunk.set_value(0, i, static_cast<std::int64_t>(i));
        }
        std::pmr::vector<components::vector::data_chunk_t> batch(&fx.resource);
        batch.emplace_back(std::move(chunk));
        components::execution_context_t append_ctx{components::session::session_id_t{},
                                                   components::table::transaction_data::committed(),
                                                   {},
                                                   table_oid};
        auto r =
            fx.invoke(&manager_disk_t::storage_append,
                      append_ctx,
                      table_oid,
                      std::pmr::vector<components::catalog::oid_t>(1, components::catalog::INVALID_OID, &fx.resource),
                      std::move(batch),
                      services::disk::insert_defaults_t{},
                      false);
        REQUIRE_FALSE(r.has_error());
    }
} // namespace

TEST_CASE("services::disk::sysboot::creates_10_otbx_files") {
    cleanup_boot_dir();
    auto base = std::filesystem::path(boot_test_dir());
    std::filesystem::create_directories(base);

    {
        disk_only_fixture fx(base);
        REQUIRE_FALSE(fx.boot.bootstrap_system_tables_sync().contains_error());
    }

    REQUIRE(std::filesystem::exists(sys_dir_for(base)));
    size_t otbx_count = 0;
    for (const auto& def : all_system_tables()) {
        if (std::filesystem::exists(otbx_for(base, def.relation_oid))) {
            otbx_count++;
        }
    }
    REQUIRE(otbx_count == all_system_tables().size());

    cleanup_boot_dir();
}

TEST_CASE("services::disk::sysboot::bootstrap_is_idempotent") {
    cleanup_boot_dir();
    auto base = std::filesystem::path(boot_test_dir());
    std::filesystem::create_directories(base);

    {
        disk_only_fixture fx(base);
        REQUIRE_FALSE(fx.boot.bootstrap_system_tables_sync().contains_error());
    }

    auto pg_class_otbx = otbx_for(base, well_known_oid::pg_class_table);
    REQUIRE(std::filesystem::exists(pg_class_otbx));
    auto first_size = std::filesystem::file_size(pg_class_otbx);
    auto first_mtime = std::filesystem::last_write_time(pg_class_otbx);

    {
        disk_only_fixture fx(base);
        REQUIRE_FALSE(fx.boot.bootstrap_system_tables_sync().contains_error());
    }
    REQUIRE(std::filesystem::file_size(pg_class_otbx) == first_size);
    // Extra parens stop Catch2 from stringifying file_time_type — its __int128 rep has no ostream overload on macOS.
    REQUIRE((std::filesystem::last_write_time(pg_class_otbx) == first_mtime));

    cleanup_boot_dir();
}

// A crash while a fresh catalog was being created leaves its marker beside files that may be torn: the next start
// discards them and creates the catalog again.
TEST_CASE("services::disk::sysboot::an_interrupted_creation_is_created_again") {
    cleanup_boot_dir();
    auto base = std::filesystem::path(boot_test_dir());
    const auto marker = sys_dir_for(base) / "catalog.creating";
    std::filesystem::create_directories(coll_dir_for(base, well_known_oid::pg_namespace_table));
    {
        std::ofstream torn(otbx_for(base, well_known_oid::pg_namespace_table), std::ios::binary);
        torn << "torn";
    }
    { std::ofstream left_behind(marker); }

    {
        disk_only_fixture fx(base);
        REQUIRE_FALSE(fx.boot.bootstrap_system_tables_sync().contains_error());
    }
    REQUIRE_FALSE(std::filesystem::exists(marker));

    INFO("a restart opens what the second creation wrote");
    {
        disk_only_fixture fx(base);
        REQUIRE_FALSE(fx.boot.bootstrap_system_tables_sync().contains_error());
        REQUIRE_FALSE(fx.boot.restore_oid_generator_sync().contains_error());
        CHECK(test_probe::probe_namespace(fx, fx.ctx(), std::string("pg_catalog")).found);
    }

    cleanup_boot_dir();
}

TEST_CASE("services::disk::sysboot::restart_loads_all_10") {
    cleanup_boot_dir();
    auto base = std::filesystem::path(boot_test_dir());
    std::filesystem::create_directories(base);

    {
        disk_only_fixture fx(base);
        REQUIRE_FALSE(fx.boot.bootstrap_system_tables_sync().contains_error());
    }

    {
        disk_only_fixture fx(base);
        REQUIRE_FALSE(fx.boot.bootstrap_system_tables_sync().contains_error());
    }

    cleanup_boot_dir();
}

// Empty config_disk.path is refused at construction, instead of manufacturing a relative-path db under the CWD.
TEST_CASE("services::disk::sysboot::no_path_is_refused") {
    core::pmr::otterbrix_resource resource;
    log_t log = make_test_log();
    auto* scheduler = new core::non_thread_scheduler::scheduler_test_t(1, 1);
    configuration::config_disk c{std::filesystem::path{}};
    c.path.clear(); // truly empty — the constructor always appends /wal
    auto m = actor_zeta::spawn<manager_disk_t>(&resource,
                                               scheduler,
                                               scheduler,
                                               test_directory::created(c),
                                               log,
                                               configuration::pump_intervals_t{});
    REQUIRE(m->construction_error().contains_error());
    CHECK(m->construction_error().type == core::error_code_t::invalid_parameter);

    m.reset();
    scheduler->stop();
    delete scheduler;
}

TEST_CASE("services::disk::sysboot::oid_generator_default_seed") {
    cleanup_boot_dir();
    auto base = std::filesystem::path(boot_test_dir());
    std::filesystem::create_directories(base);

    disk_only_fixture fx(base);
    REQUIRE_FALSE(fx.boot.bootstrap_system_tables_sync().contains_error());
    REQUIRE_FALSE(fx.boot.restore_oid_generator_sync().contains_error());

    auto oids = fx.invoke(&manager_disk_t::allocate_oids_batch,
                          components::table::transaction_data::committed(),
                          std::size_t{2});
    REQUIRE(oids.size() == 2);
    REQUIRE(oids[0] >= FIRST_USER_OID);
    REQUIRE(static_cast<unsigned>(oids[1]) == static_cast<unsigned>(oids[0]) + 1);

    cleanup_boot_dir();
}

TEST_CASE("services::disk::sysboot::all_schemas_non_empty") {
    for (const auto& def : all_system_tables()) {
        REQUIRE(def.columns.size() > 0);
    }
}

TEST_CASE("services::disk::sysboot::dir_layout_per_table") {
    cleanup_boot_dir();
    auto base = std::filesystem::path(boot_test_dir());
    std::filesystem::create_directories(base);

    {
        disk_only_fixture fx(base);
        REQUIRE_FALSE(fx.boot.bootstrap_system_tables_sync().contains_error());
    }

    for (const auto& def : all_system_tables()) {
        REQUIRE(std::filesystem::is_directory(coll_dir_for(base, def.relation_oid)));
    }

    cleanup_boot_dir();
}

TEST_CASE("services::disk::sysboot::load_after_bootstrap_in_same_process") {
    cleanup_boot_dir();
    auto base = std::filesystem::path(boot_test_dir());
    std::filesystem::create_directories(base);

    disk_only_fixture fx(base);
    REQUIRE_FALSE(fx.boot.bootstrap_system_tables_sync().contains_error());
    REQUIRE_FALSE(fx.boot.bootstrap_system_tables_sync().contains_error());
    REQUIRE_FALSE(fx.boot.bootstrap_system_tables_sync().contains_error());

    cleanup_boot_dir();
}

// A failed system-table open/create used to come up silently; it must now refuse the start instead.
TEST_CASE("services::disk::sysboot::unopenable_system_table_refuses_the_start") {
    cleanup_boot_dir();
    auto base = std::filesystem::path(boot_test_dir());
    std::filesystem::create_directories(base);

    constexpr uint64_t kRows = 7;
    components::catalog::oid_t user_table = components::catalog::INVALID_OID;

    {
        disk_only_fixture fd(base);
        REQUIRE_FALSE(fd.boot.bootstrap_system_tables_sync().contains_error());
        auto ns_oid = disk_test_helpers::test_create_namespace(fd, "ns_one");
        std::vector<components::table::column_definition_t> cols;
        cols.emplace_back("value", components::types::complex_logical_type{components::types::logical_type::BIGINT});
        user_table = disk_test_helpers::test_create_table(fd, ns_oid, "t_one", cols);
        REQUIRE_FALSE(fd.invoke(&manager_disk_t::create_storage_disk,
                                components::execution_context_t{components::session::session_id_t{},
                                                                components::table::transaction_data{0, 0},
                                                                {}},
                                user_table,
                                components::catalog::well_known_oid::main_database,
                                qualified_name_t{},
                                cols,
                                /*is_computed=*/false)
                          .has_error());
        append_rows(fd, user_table, kRows);
        fd.checkpoint(services::wal::id_t{100});
    }

    // fail_reads_at_location=0 fails the header read — the knob's off switch is UINT64_MAX, not 0.
    {
        otterbrix_test::fault_plan_t plan;
        plan.fail_reads_at_location = 0;
        one_table_fault_scope_t scope(
            plan,
            "/" + std::to_string(static_cast<unsigned>(components::catalog::well_known_oid::pg_class_table)) + "/");

        disk_only_fixture fd2(base);
        INFO("a pg_catalog table that could not be opened must stop the start, not be skipped");
        REQUIRE(fd2.boot.bootstrap_system_tables_sync().contains_error());
        REQUIRE(plan.reads_failed > 0);
    }

    // Survival proof: the refusal wrote nothing, so a repeat open still holds phase 1's content.
    {
        disk_only_fixture fd3(base);
        REQUIRE_FALSE(fd3.boot.bootstrap_system_tables_sync().contains_error());
        REQUIRE_FALSE(fd3.boot.restore_oid_generator_sync().contains_error());
        REQUIRE_FALSE(fd3.boot.load_user_table_storages_sync(disk_test_helpers::read_ok(fd3.boot.read_pg_class_sync()))
                          .contains_error());
        auto ns = test_probe::probe_namespace(fd3, fd3.ctx(), std::string("ns_one"));
        CHECK(ns.found);
        auto rows = disk_test_helpers::read_ok(
            fd3.invoke(&manager_disk_t::storage_total_rows, components::session::session_id_t{}, user_table));
        CHECK(rows == kRows);
    }

    cleanup_boot_dir();
}

// pg_namespace, not pg_class, is the fault target: its oid lives nowhere else, so skipping it collides the frontier.
TEST_CASE("services::disk::sysboot::a_catalog_that_did_not_come_up_never_lowers_the_oid_frontier") {
    cleanup_boot_dir();
    auto base = std::filesystem::path(boot_test_dir());
    std::filesystem::create_directories(base);

    components::catalog::oid_t live_ns = components::catalog::INVALID_OID;
    {
        disk_only_fixture fd(base);
        REQUIRE_FALSE(fd.boot.bootstrap_system_tables_sync().contains_error());
        live_ns = disk_test_helpers::test_create_namespace(fd, "ns_two");
        fd.checkpoint(services::wal::id_t{100});
    }
    REQUIRE(live_ns >= components::catalog::FIRST_USER_OID);

    otterbrix_test::fault_plan_t plan;
    plan.fail_reads_at_location = 0;
    one_table_fault_scope_t scope(
        plan,
        "/" + std::to_string(static_cast<unsigned>(components::catalog::well_known_oid::pg_namespace_table)) + "/");

    disk_only_fixture fd2(base);
    const bool refused = fd2.boot.bootstrap_system_tables_sync().contains_error();
    if (!refused) {
        REQUIRE_FALSE(fd2.boot.restore_oid_generator_sync().contains_error());
        auto oids = fd2.invoke(&manager_disk_t::allocate_oids_batch,
                               components::table::transaction_data::committed(),
                               std::size_t{1});
        REQUIRE(oids.size() == 1);
        INFO("fresh oid " << oids[0] << " would be minted over the live namespace oid " << live_ns);
        CHECK(oids[0] > live_ns);
    }
    INFO("a start over a catalog table that could not be opened must not happen at all");
    CHECK(refused);

    cleanup_boot_dir();
}

// create_storage_disk_sync returns void, so a failed first write used to leave a table reported as created.
TEST_CASE("services::disk::sysboot::uncreatable_system_table_refuses_the_start") {
    cleanup_boot_dir();
    auto base = std::filesystem::path(boot_test_dir());
    std::filesystem::create_directories(base);

    otterbrix_test::fault_plan_t plan;
    plan.fail_writes_from = 1;
    one_table_fault_scope_t scope(
        plan,
        "/" + std::to_string(static_cast<unsigned>(components::catalog::well_known_oid::pg_namespace_table)) + "/");

    disk_only_fixture fd(base);
    const bool refused = fd.boot.bootstrap_system_tables_sync().contains_error();
    if (!refused) {
        plan.fail_writes_from = 0;
        auto ns = test_probe::probe_namespace(fd, fd.ctx(), std::string("public"));
        INFO("a start that came up over a pg_namespace it could not create has no 'public'");
        CHECK((ns.found));
    }
    INFO("a pg_catalog table that could not be created must stop the start");
    CHECK(refused);

    plan.fail_writes_from = 0;
    cleanup_boot_dir();
}

// A crash before the first checkpoint leaves a healthy, empty BLOCK_START file that must be reseeded.
TEST_CASE("services::disk::sysboot::a_system_table_that_loads_empty_is_seeded_again") {
    cleanup_boot_dir();
    auto base = std::filesystem::path(boot_test_dir());
    std::filesystem::create_directories(base);

    {
        disk_only_fixture fd(base);
        REQUIRE_FALSE(fd.boot.bootstrap_system_tables_sync().contains_error());
    }

    const auto otbx = otbx_for(base, components::catalog::well_known_oid::pg_namespace_table);
    REQUIRE(std::filesystem::exists(otbx));
    std::filesystem::remove(otbx);
    std::filesystem::remove(std::filesystem::path(otbx.string() + ".wal_id"));
    {
        const auto* def = find_system_table(components::catalog::well_known_oid::pg_namespace_table);
        REQUIRE(def != nullptr);
        core::pmr::otterbrix_resource create_resource;
        table_storage_t ts(&create_resource, def->columns, otbx);
        REQUIRE_FALSE(ts.construction_failed());
    }
    REQUIRE(std::filesystem::file_size(otbx) == components::table::storage::BLOCK_START);

    disk_only_fixture fd2(base);
    REQUIRE_FALSE(fd2.boot.bootstrap_system_tables_sync().contains_error());
    auto ns = test_probe::probe_namespace(fd2, fd2.ctx(), std::string("public"));
    INFO("a system table that loaded with zero rows must be seeded, not left silently empty");
    CHECK(ns.found);

    cleanup_boot_dir();
}

// Simulates a database with no self-rows to prove reopen still finds the user table and reseeds pg_class's own row.
TEST_CASE("services::disk::sysboot::an_old_database_without_self_rows_is_caught_up") {
    cleanup_boot_dir();
    auto base = std::filesystem::path(boot_test_dir());
    std::filesystem::create_directories(base);

    constexpr auto pg_class = well_known_oid::pg_class_table;
    constexpr auto pg_attribute = well_known_oid::pg_attribute_table;
    // main's information_schema views are part of a fresh catalog too.
    std::uint64_t n_sys_tables = all_system_tables().size();
    std::uint64_t n_sys_columns = 0;
    for (const auto& def : all_system_tables()) {
        n_sys_columns += def.columns.size();
    }
    {
        auto resource = core::pmr::otterbrix_resource();
        const auto demand = components::catalog::information_schema_oid_demand();
        std::vector<components::catalog::oid_t> oids(demand, components::catalog::FIRST_INFORMATION_SCHEMA_OID);
        auto batch = components::catalog::oid_batch_t::make(&resource, std::move(oids), demand);
        REQUIRE_FALSE(batch.has_error());
        for (const auto& write :
             components::catalog::build_information_schema_writes(&resource,
                                                                  well_known_oid::main_database_name,
                                                                  well_known_oid::main_database,
                                                                  well_known_oid::information_schema_namespace,
                                                                  batch.value())) {
            if (write.table_oid == pg_class) {
                n_sys_tables += write.row.size();
            } else if (write.table_oid == pg_attribute) {
                n_sys_columns += write.row.size();
            }
        }
    }
    {
        // ... and so are pg_catalog's pg_tables / pg_views / pg_matviews.
        auto resource = core::pmr::otterbrix_resource();
        const auto demand = components::catalog::pg_catalog_view_oid_demand();
        std::vector<components::catalog::oid_t> oids(demand, components::catalog::FIRST_PG_CATALOG_VIEW_OID);
        auto batch = components::catalog::oid_batch_t::make(&resource, std::move(oids), demand);
        REQUIRE_FALSE(batch.has_error());
        auto writes = components::catalog::build_pg_catalog_views_writes(
            &resource,
            well_known_oid::pg_catalog_namespace,
            batch.value(),
            std::vector<bool>(components::catalog::pg_catalog_views().size(), true));
        REQUIRE_FALSE(writes.has_error());
        for (const auto& write : writes.value()) {
            if (write.table_oid == pg_class) {
                n_sys_tables += write.row.size();
            } else if (write.table_oid == pg_attribute) {
                n_sys_columns += write.row.size();
            }
        }
    }

    components::catalog::oid_t ns_oid = components::catalog::INVALID_OID;

    {
        disk_only_fixture fd(base);
        REQUIRE_FALSE(fd.boot.bootstrap_system_tables_sync().contains_error());
        REQUIRE_FALSE(fd.boot.restore_oid_generator_sync().contains_error());
        ns_oid = disk_test_helpers::test_create_namespace(fd, "ns_old");
        std::vector<components::table::column_definition_t> cols;
        cols.emplace_back("value", components::types::complex_logical_type{components::types::logical_type::BIGINT});
        const auto user_table = disk_test_helpers::test_create_table(fd, ns_oid, "t_old", cols);
        REQUIRE_FALSE(fd.invoke(&manager_disk_t::create_storage_disk,
                                components::execution_context_t{components::session::session_id_t{},
                                                                components::table::transaction_data{0, 0},
                                                                {}},
                                user_table,
                                components::catalog::well_known_oid::main_database,
                                qualified_name_t{},
                                cols,
                                /*is_computed=*/false)
                          .has_error());
        append_rows(fd, user_table, 3);

        for (const auto& def : all_system_tables()) {
            disk_test_helpers::delete_rows_ok(fd,
                                              disk_test_helpers::auto_ctx(),
                                              pg_class,
                                              std::int64_t{components::catalog::pg_class_col::oid},
                                              def.relation_oid);
            disk_test_helpers::delete_rows_ok(fd,
                                              disk_test_helpers::auto_ctx(),
                                              pg_attribute,
                                              std::int64_t{components::catalog::pg_attribute_col::attrelid},
                                              def.relation_oid);
        }
        REQUIRE(disk_test_helpers::read_ok(fd.boot.read_pg_class_sync()).relkind_of(pg_class) == '\0');
        auto t = test_probe::probe_table(fd, fd.ctx(), ns_oid, std::string("t_old"));
        REQUIRE(t.found);
        auto self = test_probe::probe_table(fd,
                                            fd.ctx(),
                                            components::catalog::well_known_oid::pg_catalog_namespace,
                                            std::string("pg_class_store"));
        REQUIRE_FALSE(self.found);
        fd.checkpoint(services::wal::id_t{100});
    }

    std::uint64_t caught_up_cls_rows = 0;
    std::uint64_t caught_up_att_rows = 0;

    {
        disk_only_fixture fd2(base);
        REQUIRE_FALSE(fd2.boot.bootstrap_system_tables_sync().contains_error());
        REQUIRE_FALSE(fd2.boot.restore_oid_generator_sync().contains_error());
        REQUIRE_FALSE(fd2.boot.load_user_table_storages_sync(disk_test_helpers::read_ok(fd2.boot.read_pg_class_sync()))
                          .contains_error());

        auto t = test_probe::probe_table(fd2, fd2.ctx(), ns_oid, std::string("t_old"));
        INFO("catching up the catalog must not lose the user table's pg_class row");
        REQUIRE(t.found);
        CHECK(t.columns.size() == 1);

        // pg_class resolves ITSELF by name again — the row only the catch-up branch writes.
        auto self = test_probe::probe_table(fd2,
                                            fd2.ctx(),
                                            components::catalog::well_known_oid::pg_catalog_namespace,
                                            std::string("pg_class_store"));
        INFO("an old database must be caught up: pg_class needs its own self-description row");
        REQUIRE(self.found);
        CHECK(self.oid == pg_class);
        const auto* cls_def = find_system_table(pg_class);
        REQUIRE(cls_def != nullptr);
        CHECK(self.columns.size() == cls_def->columns.size());

        caught_up_cls_rows = disk_test_helpers::read_ok(
            fd2.invoke(&manager_disk_t::storage_total_rows, components::session::session_id_t{}, pg_class));
        caught_up_att_rows = disk_test_helpers::read_ok(
            fd2.invoke(&manager_disk_t::storage_total_rows, components::session::session_id_t{}, pg_attribute));
        CHECK(caught_up_cls_rows == 1 + n_sys_tables);
        CHECK(caught_up_att_rows == 1 + n_sys_columns);
    }

    // The catch-up rows persist via their own checkpoint — phase 2 ran no checkpoint_all.
    {
        disk_only_fixture fd3(base);
        REQUIRE_FALSE(fd3.boot.bootstrap_system_tables_sync().contains_error());
        REQUIRE_FALSE(fd3.boot.restore_oid_generator_sync().contains_error());
        REQUIRE_FALSE(fd3.boot.load_user_table_storages_sync(disk_test_helpers::read_ok(fd3.boot.read_pg_class_sync()))
                          .contains_error());

        auto cls_rows = disk_test_helpers::read_ok(
            fd3.invoke(&manager_disk_t::storage_total_rows, components::session::session_id_t{}, pg_class));
        auto att_rows = disk_test_helpers::read_ok(
            fd3.invoke(&manager_disk_t::storage_total_rows, components::session::session_id_t{}, pg_attribute));
        INFO("a second open of a caught-up database must not seed the self-rows again");
        CHECK(cls_rows == caught_up_cls_rows);
        CHECK(att_rows == caught_up_att_rows);

        auto t = test_probe::probe_table(fd3, fd3.ctx(), ns_oid, std::string("t_old"));
        CHECK(t.found);
        auto self = test_probe::probe_table(fd3,
                                            fd3.ctx(),
                                            components::catalog::well_known_oid::pg_catalog_namespace,
                                            std::string("pg_class_store"));
        CHECK(self.found);
    }

    cleanup_boot_dir();
}

TEST_CASE("services::disk::sysboot::an older catalog gets the information_schema views it lacks") {
    cleanup_boot_dir();
    auto base = std::filesystem::path(boot_test_dir());
    std::filesystem::create_directories(base);

    const auto views = components::catalog::information_schema_views();
    std::size_t tables_index = 0;
    components::catalog::oid_t tables_oid = components::catalog::INVALID_OID;
    for (std::size_t index = 0; index < views.size(); ++index) {
        if (views[index].name == "tables") {
            tables_index = index;
            tables_oid =
                components::catalog::oid_t{static_cast<unsigned>(components::catalog::FIRST_INFORMATION_SCHEMA_OID) +
                                           static_cast<std::uint32_t>(views[index].oid_offset)};
        }
    }
    REQUIRE(tables_oid != components::catalog::INVALID_OID);

    {
        disk_only_fixture fd(base);
        REQUIRE_FALSE(fd.boot.bootstrap_system_tables_sync().contains_error());
        std::vector<bool> include(views.size(), false);
        include[tables_index] = true;
        const auto demand = components::catalog::information_schema_oid_demand();
        std::vector<components::catalog::oid_t> oids;
        oids.reserve(demand);
        for (std::size_t index = 0; index < demand; ++index) {
            oids.push_back(
                components::catalog::oid_t{static_cast<unsigned>(components::catalog::FIRST_INFORMATION_SCHEMA_OID) +
                                           static_cast<std::uint32_t>(index)});
        }
        auto batch = components::catalog::oid_batch_t::make(&fd.resource, std::move(oids), demand);
        REQUIRE_FALSE(batch.has_error());
        auto writes_r =
            components::catalog::build_information_schema_writes(&fd.resource,
                                                                 well_known_oid::main_database_name,
                                                                 well_known_oid::main_database,
                                                                 well_known_oid::information_schema_namespace,
                                                                 batch.value(),
                                                                 include);
        REQUIRE_FALSE(writes_r.has_error());
        auto writes = std::move(writes_r.value());
        for (const auto& write : writes) {
            // pg_depend's column 0 is the referenced class, not the row's own oid: the leftover dependency rows
            // do not make the view exist, and deleting by column 0 would remove unrelated rows.
            if (write.table_oid == well_known_oid::pg_depend_table) {
                continue;
            }
            for (std::uint64_t row = 0; row < write.row.size(); ++row) {
                const auto row_oid = write.row.get_value<components::catalog::oid_t>(0, row);
                disk_test_helpers::delete_rows_ok(fd,
                                                  disk_test_helpers::auto_ctx(),
                                                  write.table_oid,
                                                  std::int64_t{0},
                                                  row_oid);
            }
        }
        fd.checkpoint(services::wal::id_t{1});
    }

    {
        disk_only_fixture fd2(base);
        REQUIRE_FALSE(fd2.boot.bootstrap_system_tables_sync().contains_error());
        CHECK(disk_test_helpers::read_ok(fd2.boot.read_pg_class_sync()).relkind_of(tables_oid) == 'v');
        auto probed = test_probe::probe_table(fd2, fd2.ctx(), well_known_oid::information_schema_namespace, "tables");
        CHECK(probed.found);
        CHECK(probed.columns.size() == 12);
    }
    cleanup_boot_dir();
}

TEST_CASE("services::disk::sysboot::an older catalog gets the pg_catalog views it lacks") {
    cleanup_boot_dir();
    auto base = std::filesystem::path(boot_test_dir());
    std::filesystem::create_directories(base);

    const auto views = components::catalog::pg_catalog_views();
    REQUIRE(views.size() == 17);
    std::uint64_t pg_class_before = 0;

    {
        disk_only_fixture fd(base);
        REQUIRE_FALSE(fd.boot.bootstrap_system_tables_sync().contains_error());
        std::vector<bool> include(views.size(), true);
        const auto demand = components::catalog::pg_catalog_view_oid_demand();
        std::vector<components::catalog::oid_t> oids;
        oids.reserve(demand);
        for (std::size_t index = 0; index < demand; ++index) {
            oids.push_back(
                components::catalog::oid_t{static_cast<unsigned>(components::catalog::FIRST_PG_CATALOG_VIEW_OID) +
                                           static_cast<std::uint32_t>(index)});
        }
        auto batch = components::catalog::oid_batch_t::make(&fd.resource, std::move(oids), demand);
        REQUIRE_FALSE(batch.has_error());
        auto writes_r = components::catalog::build_pg_catalog_views_writes(&fd.resource,
                                                                           well_known_oid::pg_catalog_namespace,
                                                                           batch.value(),
                                                                           include);
        REQUIRE_FALSE(writes_r.has_error());
        for (const auto& write : writes_r.value()) {
            if (write.table_oid == well_known_oid::pg_depend_table) {
                continue;
            }
            for (std::uint64_t row = 0; row < write.row.size(); ++row) {
                const auto row_oid = write.row.get_value<components::catalog::oid_t>(0, row);
                disk_test_helpers::delete_rows_ok(fd,
                                                  disk_test_helpers::auto_ctx(),
                                                  write.table_oid,
                                                  std::int64_t{0},
                                                  row_oid);
            }
        }
        fd.checkpoint(services::wal::id_t{1});
        pg_class_before = disk_test_helpers::read_ok(fd.invoke(&manager_disk_t::storage_total_rows,
                                                               components::session::session_id_t{},
                                                               well_known_oid::pg_class_table));
    }

    std::uint64_t pg_class_caught_up = 0;
    {
        disk_only_fixture fd2(base);
        REQUIRE_FALSE(fd2.boot.bootstrap_system_tables_sync().contains_error());
        const auto classes = disk_test_helpers::read_ok(fd2.boot.read_pg_class_sync());
        for (const auto& view : views) {
            const auto oid =
                components::catalog::oid_t{static_cast<unsigned>(components::catalog::FIRST_PG_CATALOG_VIEW_OID) +
                                           static_cast<std::uint32_t>(view.oid_offset)};
            CHECK(classes.relkind_of(oid) == 'v');
            auto probed = test_probe::probe_table(fd2, fd2.ctx(), well_known_oid::pg_catalog_namespace, view.name);
            CHECK(probed.found);
            CHECK_FALSE(probed.columns.empty());
        }
        pg_class_caught_up = disk_test_helpers::read_ok(fd2.invoke(&manager_disk_t::storage_total_rows,
                                                                   components::session::session_id_t{},
                                                                   well_known_oid::pg_class_table));
        CHECK(pg_class_caught_up > pg_class_before);
    }

    {
        disk_only_fixture fd3(base);
        REQUIRE_FALSE(fd3.boot.bootstrap_system_tables_sync().contains_error());
        CHECK(disk_test_helpers::read_ok(fd3.invoke(&manager_disk_t::storage_total_rows,
                                                    components::session::session_id_t{},
                                                    well_known_oid::pg_class_table)) == pg_class_caught_up);
    }
    cleanup_boot_dir();
}

TEST_CASE("services::disk::sysboot::an older database gets the information_schema views it lacks") {
    cleanup_boot_dir();
    auto base = std::filesystem::path(boot_test_dir());
    std::filesystem::create_directories(base);

    const auto views = components::catalog::information_schema_views();
    std::size_t tables_index = 0;
    for (std::size_t index = 0; index < views.size(); ++index) {
        if (views[index].name == "tables") {
            tables_index = index;
        }
    }
    components::catalog::oid_t d2_oid = components::catalog::INVALID_OID;
    components::catalog::oid_t d2_information_schema_oid = components::catalog::INVALID_OID;

    {
        disk_only_fixture fd(base);
        REQUIRE_FALSE(fd.boot.bootstrap_system_tables_sync().contains_error());
        REQUIRE_FALSE(fd.boot.restore_oid_generator_sync().contains_error());

        auto database_oids = fd.invoke(&manager_disk_t::allocate_oids_batch,
                                       components::table::transaction_data::committed(),
                                       std::size_t{1});
        d2_oid = database_oids[0];
        auto namespace_oids = fd.invoke(&manager_disk_t::allocate_oids_batch,
                                        components::table::transaction_data::committed(),
                                        std::size_t{2});
        const auto public_oid = namespace_oids[0];
        d2_information_schema_oid = namespace_oids[1];
        std::vector<components::pg_catalog_append_range_t> appends;
        auto database_writes = components::catalog::build_create_database_writes(&fd.resource, "d2", "", d2_oid);
        disk_test_helpers::append_writes(fd, disk_test_helpers::auto_ctx(), database_writes, appends);
        auto public_writes =
            components::catalog::build_create_namespace_writes(&fd.resource, "public", public_oid, d2_oid);
        disk_test_helpers::append_writes(fd, disk_test_helpers::auto_ctx(), public_writes, appends);
        auto information_schema_writes = components::catalog::build_create_namespace_writes(&fd.resource,
                                                                                            "information_schema",
                                                                                            d2_information_schema_oid,
                                                                                            d2_oid);
        disk_test_helpers::append_writes(fd, disk_test_helpers::auto_ctx(), information_schema_writes, appends);
        const auto demand = components::catalog::information_schema_oid_demand();
        auto view_oids =
            fd.invoke(&manager_disk_t::allocate_oids_batch, components::table::transaction_data::committed(), demand);
        auto batch = components::catalog::oid_batch_t::make(&fd.resource, std::move(view_oids), demand);
        REQUIRE_FALSE(batch.has_error());
        std::vector<bool> include(views.size(), true);
        include[tables_index] = false; // the view the older catalog lacks
        auto view_writes_r = components::catalog::build_information_schema_writes(&fd.resource,
                                                                                  "d2",
                                                                                  d2_oid,
                                                                                  d2_information_schema_oid,
                                                                                  batch.value(),
                                                                                  include);
        REQUIRE_FALSE(view_writes_r.has_error());
        auto view_writes = std::move(view_writes_r.value());
        disk_test_helpers::append_writes(fd, disk_test_helpers::auto_ctx(), view_writes, appends);
        fd.invoke(&manager_disk_t::storage_publish_commits,
                  disk_test_helpers::rebuild_ctx(),
                  std::uint64_t{1000},
                  std::move(appends));
        fd.checkpoint(services::wal::id_t{1});
    }

    {
        disk_only_fixture fd2(base);
        REQUIRE_FALSE(fd2.boot.bootstrap_system_tables_sync().contains_error());
        REQUIRE_FALSE(fd2.boot.restore_oid_generator_sync().contains_error());
        REQUIRE_FALSE(
            fd2.boot.bootstrap_missing_information_schema_views_sync(services::wal::id_t{0}).contains_error());
        auto probed = test_probe::probe_table(fd2, fd2.ctx(), d2_information_schema_oid, "tables");
        CHECK(probed.found);
        CHECK(probed.relkind == 'v');
        CHECK(probed.columns.size() == 12);
    }
    cleanup_boot_dir();
}

// F14: the catch-up's checkpoint must advance the on-disk floor (the .wal_id sidecar), not only the in-memory
// value. A crash before the next full checkpoint otherwise replays the rows it wrote.
TEST_CASE("services::disk::sysboot::information_schema_catch_up_advances_the_on_disk_floor") {
    cleanup_boot_dir();
    auto base = std::filesystem::path(boot_test_dir());
    std::filesystem::create_directories(base);

    const auto views = components::catalog::information_schema_views();
    std::size_t tables_index = 0;
    for (std::size_t index = 0; index < views.size(); ++index) {
        if (views[index].name == "tables") {
            tables_index = index;
        }
    }
    components::catalog::oid_t d2_oid = components::catalog::INVALID_OID;
    components::catalog::oid_t d2_information_schema_oid = components::catalog::INVALID_OID;

    {
        disk_only_fixture fd(base);
        REQUIRE_FALSE(fd.boot.bootstrap_system_tables_sync().contains_error());
        REQUIRE_FALSE(fd.boot.restore_oid_generator_sync().contains_error());
        auto database_oids = fd.invoke(&manager_disk_t::allocate_oids_batch,
                                       components::table::transaction_data::committed(),
                                       std::size_t{1});
        d2_oid = database_oids[0];
        auto namespace_oids = fd.invoke(&manager_disk_t::allocate_oids_batch,
                                        components::table::transaction_data::committed(),
                                        std::size_t{2});
        const auto public_oid = namespace_oids[0];
        d2_information_schema_oid = namespace_oids[1];
        std::vector<components::pg_catalog_append_range_t> appends;
        auto database_writes = components::catalog::build_create_database_writes(&fd.resource, "d2", "", d2_oid);
        disk_test_helpers::append_writes(fd, disk_test_helpers::auto_ctx(), database_writes, appends);
        auto public_writes =
            components::catalog::build_create_namespace_writes(&fd.resource, "public", public_oid, d2_oid);
        disk_test_helpers::append_writes(fd, disk_test_helpers::auto_ctx(), public_writes, appends);
        auto information_schema_writes = components::catalog::build_create_namespace_writes(&fd.resource,
                                                                                            "information_schema",
                                                                                            d2_information_schema_oid,
                                                                                            d2_oid);
        disk_test_helpers::append_writes(fd, disk_test_helpers::auto_ctx(), information_schema_writes, appends);
        const auto demand = components::catalog::information_schema_oid_demand();
        auto view_oids =
            fd.invoke(&manager_disk_t::allocate_oids_batch, components::table::transaction_data::committed(), demand);
        auto batch = components::catalog::oid_batch_t::make(&fd.resource, std::move(view_oids), demand);
        REQUIRE_FALSE(batch.has_error());
        std::vector<bool> include(views.size(), true);
        include[tables_index] = false;
        auto view_writes_r = components::catalog::build_information_schema_writes(&fd.resource,
                                                                                  "d2",
                                                                                  d2_oid,
                                                                                  d2_information_schema_oid,
                                                                                  batch.value(),
                                                                                  include);
        REQUIRE_FALSE(view_writes_r.has_error());
        auto view_writes = std::move(view_writes_r.value());
        disk_test_helpers::append_writes(fd, disk_test_helpers::auto_ctx(), view_writes, appends);
        fd.invoke(&manager_disk_t::storage_publish_commits,
                  disk_test_helpers::rebuild_ctx(),
                  std::uint64_t{1000},
                  std::move(appends));
        fd.checkpoint(services::wal::id_t{1});
    }

    {
        disk_only_fixture fd2(base);
        REQUIRE_FALSE(fd2.boot.bootstrap_system_tables_sync().contains_error());
        REQUIRE_FALSE(fd2.boot.restore_oid_generator_sync().contains_error());
        REQUIRE_FALSE(
            fd2.boot.bootstrap_missing_information_schema_views_sync(services::wal::id_t{77}).contains_error());
        // No checkpoint_all: the catch-up's own checkpoint is what a crash right after would keep.
    }

    {
        std::ifstream sidecar(otbx_for(base, well_known_oid::pg_class_table).string() + ".wal_id", std::ios::binary);
        REQUIRE(sidecar);
        std::uint64_t floor = 0;
        sidecar.read(reinterpret_cast<char*>(&floor), sizeof(floor));
        INFO("pg_class checkpoint floor");
        CHECK(floor == 77);
    }

    cleanup_boot_dir();
}

// F11: an existing system view whose stored body predates a body change is rewritten by the catch-up.
TEST_CASE("services::disk::sysboot::an_older_view_body_is_refreshed") {
    cleanup_boot_dir();
    auto base = std::filesystem::path(boot_test_dir());
    std::filesystem::create_directories(base);

    const auto views = components::catalog::information_schema_views();
    std::size_t columns_index = 0;
    for (std::size_t index = 0; index < views.size(); ++index) {
        if (views[index].name == "columns") {
            columns_index = index;
        }
    }
    components::catalog::oid_t columns_view_oid = components::catalog::INVALID_OID;
    components::catalog::oid_t d2_oid = components::catalog::INVALID_OID;
    components::catalog::oid_t d2_information_schema_oid = components::catalog::INVALID_OID;

    {
        disk_only_fixture fd(base);
        REQUIRE_FALSE(fd.boot.bootstrap_system_tables_sync().contains_error());
        REQUIRE_FALSE(fd.boot.restore_oid_generator_sync().contains_error());
        auto database_oids = fd.invoke(&manager_disk_t::allocate_oids_batch,
                                       components::table::transaction_data::committed(),
                                       std::size_t{1});
        d2_oid = database_oids[0];
        auto namespace_oids = fd.invoke(&manager_disk_t::allocate_oids_batch,
                                        components::table::transaction_data::committed(),
                                        std::size_t{2});
        const auto public_oid = namespace_oids[0];
        d2_information_schema_oid = namespace_oids[1];
        std::vector<components::pg_catalog_append_range_t> appends;
        auto database_writes = components::catalog::build_create_database_writes(&fd.resource, "d2", "", d2_oid);
        disk_test_helpers::append_writes(fd, disk_test_helpers::auto_ctx(), database_writes, appends);
        auto public_writes =
            components::catalog::build_create_namespace_writes(&fd.resource, "public", public_oid, d2_oid);
        disk_test_helpers::append_writes(fd, disk_test_helpers::auto_ctx(), public_writes, appends);
        auto information_schema_writes = components::catalog::build_create_namespace_writes(&fd.resource,
                                                                                            "information_schema",
                                                                                            d2_information_schema_oid,
                                                                                            d2_oid);
        disk_test_helpers::append_writes(fd, disk_test_helpers::auto_ctx(), information_schema_writes, appends);
        const auto demand = components::catalog::information_schema_oid_demand();
        auto view_oids =
            fd.invoke(&manager_disk_t::allocate_oids_batch, components::table::transaction_data::committed(), demand);
        columns_view_oid = components::catalog::oid_t{static_cast<unsigned>(view_oids.front()) +
                                                      static_cast<std::uint32_t>(views[columns_index].oid_offset)};
        auto batch = components::catalog::oid_batch_t::make(&fd.resource, std::move(view_oids), demand);
        REQUIRE_FALSE(batch.has_error());
        auto view_writes = components::catalog::build_information_schema_writes(&fd.resource,
                                                                                "d2",
                                                                                d2_oid,
                                                                                d2_information_schema_oid,
                                                                                batch.value());
        disk_test_helpers::append_writes(fd, disk_test_helpers::auto_ctx(), view_writes, appends);
        fd.invoke(&manager_disk_t::storage_publish_commits,
                  disk_test_helpers::rebuild_ctx(),
                  std::uint64_t{1000},
                  std::move(appends));
        fd.checkpoint(services::wal::id_t{1});

        // Replace the stored columns body with an older one (the body before relkind 'g' was listed).
        disk_test_helpers::delete_rows_ok(fd,
                                          disk_test_helpers::auto_ctx(),
                                          components::catalog::well_known_oid::pg_rewrite_table,
                                          std::int64_t{2},
                                          columns_view_oid);
        auto rule_oids = fd.invoke(&manager_disk_t::allocate_oids_batch,
                                   components::table::transaction_data::committed(),
                                   std::size_t{1});
        auto old_write = components::catalog::build_view_rewrite_row(&fd.resource,
                                                                     rule_oids[0],
                                                                     "columns",
                                                                     columns_view_oid,
                                                                     components::catalog::relkind::view,
                                                                     "select 1");
        std::vector<components::pg_catalog_append_range_t> old_appends;
        old_appends.push_back(disk_test_helpers::append_ok(fd.invoke(&manager_disk_t::append_pg_catalog_row,
                                                                     disk_test_helpers::auto_ctx(),
                                                                     old_write.table_oid,
                                                                     std::move(old_write.row))));
        fd.invoke(&manager_disk_t::storage_publish_commits,
                  disk_test_helpers::rebuild_ctx(),
                  std::uint64_t{1000},
                  std::move(old_appends));
        fd.checkpoint(services::wal::id_t{1});
    }

    const auto expected = components::catalog::information_schema_view_body("d2", d2_oid, "columns");
    REQUIRE_FALSE(expected.empty());
    {
        disk_only_fixture fd2(base);
        REQUIRE_FALSE(fd2.boot.bootstrap_system_tables_sync().contains_error());
        REQUIRE_FALSE(fd2.boot.restore_oid_generator_sync().contains_error());
        REQUIRE_FALSE(
            fd2.boot.bootstrap_missing_information_schema_views_sync(services::wal::id_t{0}).contains_error());
        std::pmr::vector<std::uint64_t> keys{&fd2.resource};
        keys.emplace_back(components::catalog::pg_rewrite_col::ev_class);
        auto batches = test_probe::probe_read(fd2,
                                              fd2.ctx(),
                                              components::catalog::well_known_oid::pg_rewrite_table,
                                              std::move(keys),
                                              test_probe::test_key_chunk(&fd2.resource, columns_view_oid));
        std::size_t found = 0;
        for (const auto& chunk : batches) {
            for (std::uint64_t i = 0; i < chunk.size(); ++i) {
                if (chunk.is_null(4, i)) {
                    continue;
                }
                ++found;
                CHECK(std::string{chunk.get_value<std::string_view>(4, i)} == expected);
            }
        }
        CHECK(found == 1);
    }
    cleanup_boot_dir();
}
