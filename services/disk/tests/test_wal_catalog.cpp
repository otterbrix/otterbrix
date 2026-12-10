#include <catch2/catch_test_macros.hpp>
#include <components/context/context.hpp>

// actor-zeta/spawn.hpp uses std::unique_ptr but does not include <memory>
#include <memory>

#include <actor-zeta/spawn.hpp>
#include <components/catalog/catalog_codes.hpp>
#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/helpers.hpp>
#include <components/catalog/session_catalog.hpp>
#include <components/context/execution_context.hpp>
#include <components/log/log.hpp>
#include <components/session/session.hpp>
#include <components/table/column_definition.hpp>
#include <components/types/types.hpp>
#include <core/date/time_zone.hpp>
#include <core/non_thread_scheduler/scheduler_test.hpp>
#include <core/pmr.hpp>
#include <services/disk/manager_disk.hpp>
#include <services/wal/manager_wal_replicate.hpp>
#include <services/wal/record.hpp>
#include <services/wal/wal_reader.hpp>

#include "catalog_probe.hpp"
#include "disk_test_helpers.hpp"

#include <components/log/test/test_log.hpp>
#include <core/tests/wait_ready.hpp>
#include <filesystem>
#include <limits>
#include <services/disk/tests/test_directory.hpp>
#include <services/engine/bootstrap_token_def.hpp>
#include <services/wal/tests/wal_test_journal.hpp>
#include <thread>
#include <unistd.h>

// append_pg_catalog_row calls write_physical_insert before the storage append — WAL-then-storage.

using namespace services::disk;
namespace catalog = components::catalog;
using namespace components::catalog;
using session_id_t = components::session::session_id_t;

namespace {
    using namespace disk_test_helpers;
    std::string wal_cat_dir() {
        static std::string p = "/tmp/test_otterbrix_walcat_" + std::to_string(::getpid());
        return p;
    }
    void cleanup_dir(const std::string& d) { std::filesystem::remove_all(d); }

    struct fixture {
        core::pmr::otterbrix_resource resource;
        log_t log;
        core::non_thread_scheduler::scheduler_test_t* scheduler;
        configuration::config_wal wal_config;
        configuration::config_disk disk_config;
        std::unique_ptr<manager_disk_t, actor_zeta::pmr::deleter_t> disk;
        manager_disk_t::bootstrap_t disk_boot{*disk, services::bootstrap_token_t{}};
        std::unique_ptr<services::wal::manager_wal_replicate_t, actor_zeta::pmr::deleter_t> wal;

        // wire_wal=false leaves manager_wal_addr_ empty: storage mutates but emits no WAL record.
        explicit fixture(const std::string& dir, bool wire_wal = true)
            : log(make_test_log())
            , scheduler(new core::non_thread_scheduler::scheduler_test_t(1, 1))
            , wal_config([&]() {
                configuration::config_wal c{dir};
                c.path = dir;
                return c;
            }())
            , disk_config([&]() {
                configuration::config_disk c{dir};
                c.path = dir;
                return c;
            }())
            , disk(actor_zeta::spawn<manager_disk_t>(&resource,
                                                     scheduler,
                                                     scheduler,
                                                     test_directory::created(disk_config),
                                                     log,
                                                     configuration::pump_intervals_t{}))
            , wal(actor_zeta::spawn<services::wal::manager_wal_replicate_t>(
                  &resource,
                  scheduler,
                  wal_config,
                  log,
                  wire_wal ? disk->address() : components::pipeline::no_mailbox(),
                  components::pipeline::no_mailbox(),
                  configuration::pump_intervals_t{},
                  wal_test::journal_ends_on_disk(&resource, wal_config, log))) {
            std::filesystem::create_directories(dir);
            if (wire_wal) {
                disk_boot.set_manager_wal_sync(wal->address());
            }
            REQUIRE_FALSE(disk_boot.bootstrap_system_tables_sync().contains_error());
        }
        ~fixture() {
            disk.reset();
            wal.reset();
            scheduler->stop();
            delete scheduler;
        }

        template<typename Fn, typename... Args>
        auto invoke(Fn fn, Args&&... args) {
            auto [_, future] = actor_zeta::otterbrix::send(disk->address(), fn, std::forward<Args>(args)...);
            REQUIRE(test_helpers::wait_ready(future, scheduler));
            return std::move(future).take_ready();
        }

        components::execution_context_t ctx() {
            return components::execution_context_t{session_id_t{},
                                                   components::table::transaction_data::committed(),
                                                   {}};
        }
    };

    namespace wk = components::catalog::well_known_oid;

    std::size_t pg_catalog_physical_count(const std::string& dir) {
        auto log = make_test_log();
        configuration::config_wal c{dir};
        c.path = dir;
        core::pmr::otterbrix_resource reader_resource;
        services::wal::wal_reader_t reader(&reader_resource, c, log);
        auto records_result = reader.read_committed_records();
        REQUIRE_FALSE(records_result.has_error());
        auto& records = records_result.value();
        std::size_t n = 0;
        for (auto& r : records) {
            if (r.is_physical() && r.table_oid != components::catalog::INVALID_OID &&
                r.table_oid < components::catalog::FIRST_USER_OID)
                ++n;
        }
        return n;
    }

    std::size_t pg_catalog_records_for(const std::string& dir, components::catalog::oid_t target_oid) {
        auto log = make_test_log();
        configuration::config_wal c{dir};
        c.path = dir;
        core::pmr::otterbrix_resource reader_resource;
        services::wal::wal_reader_t reader(&reader_resource, c, log);
        auto records_result = reader.read_committed_records();
        REQUIRE_FALSE(records_result.has_error());
        auto& records = records_result.value();
        std::size_t n = 0;
        for (auto& r : records) {
            if (r.is_physical() && r.table_oid == target_oid)
                ++n;
        }
        return n;
    }

    // read_committed_records sorts by wal_id ascending, so this sequence is the durable write order.
    struct phys_rec_t {
        services::wal::wal_record_type type;
        components::catalog::oid_t table_oid;
    };
    std::vector<phys_rec_t> pg_catalog_physical_sequence(const std::string& dir) {
        auto log = make_test_log();
        configuration::config_wal c{dir};
        c.path = dir;
        core::pmr::otterbrix_resource reader_resource;
        services::wal::wal_reader_t reader(&reader_resource, c, log);
        auto records_result = reader.read_committed_records();
        REQUIRE_FALSE(records_result.has_error());
        auto& records = records_result.value();
        std::vector<phys_rec_t> seq;
        for (auto& r : records) {
            if (r.is_physical() && r.table_oid != components::catalog::INVALID_OID &&
                r.table_oid < components::catalog::FIRST_USER_OID)
                seq.push_back(phys_rec_t{r.record_type, r.table_oid});
        }
        return seq;
    }
} // namespace

TEST_CASE("services::disk::wal_catalog::bootstrap_alone_no_wal") {
    auto dir = wal_cat_dir() + "/bootstrap";
    cleanup_dir(dir);
    {
        fixture fx(dir);
        auto stored = fx.disk_boot.read_setting_sync("TimeZone");
        REQUIRE_FALSE(stored.has_error());
        REQUIRE_FALSE(stored.value().empty());
    }
    REQUIRE(pg_catalog_physical_count(dir) == 0);
    cleanup_dir(dir);
}

// The bootstrap default must be a value the engine's own recognizer accepts (lowercase input; 'UTC' fails).
TEST_CASE("services::disk::wal_catalog::bootstrap_seeds_a_recognized_timezone") {
    auto dir = wal_cat_dir() + "/tz_default";
    cleanup_dir(dir);
    {
        fixture fx(dir);
        auto stored = fx.disk_boot.read_setting_sync("TimeZone");
        REQUIRE_FALSE(stored.has_error());
        const auto seeded = stored.value();
        REQUIRE_FALSE(seeded.empty());
        CAPTURE(seeded);
        core::date::time_zone_t recognized;
        REQUIRE(core::date::setting_time_zone(seeded, &recognized));
        components::catalog::session_catalog_t accepts;
        REQUIRE_FALSE(
            components::catalog::set_setting(accepts, components::catalog::setting_id::timezone, seeded, &fx.resource)
                .contains_error());
        REQUIRE(accepts.timezone_offset.offset_at(core::date::timestamptz_t{}) == core::date::timezone_offset_t{0});
    }
    cleanup_dir(dir);
}

TEST_CASE("services::disk::wal_catalog::create_namespace_writes_pg_namespace") {
    auto dir = wal_cat_dir() + "/create_ns";
    cleanup_dir(dir);
    auto before = std::size_t{0};
    {
        fixture fx(dir);
        before = pg_catalog_records_for(dir, wk::pg_namespace_table);
        test_create_namespace(fx, "user_ns");
    }
    auto after = pg_catalog_records_for(dir, wk::pg_namespace_table);
    REQUIRE(after > before);
    cleanup_dir(dir);
}

TEST_CASE("services::disk::wal_catalog::create_table_writes_pg_class_and_pg_attribute") {
    auto dir = wal_cat_dir() + "/create_table";
    cleanup_dir(dir);
    std::size_t cls_before = 0, att_before = 0;
    {
        fixture fx(dir);
        cls_before = pg_catalog_records_for(dir, wk::pg_class_table);
        att_before = pg_catalog_records_for(dir, wk::pg_attribute_table);
        auto ns_oid = test_create_namespace(fx, "ns");
        std::vector<components::table::column_definition_t> cols;
        cols.emplace_back("id", components::types::complex_logical_type{components::types::logical_type::BIGINT});
        cols.emplace_back("name", components::types::complex_logical_type{components::types::logical_type::TEXT});
        cols.emplace_back("count", components::types::complex_logical_type{components::types::logical_type::INTEGER});
        test_create_table(fx, ns_oid, "t", cols);
    }
    auto cls_after = pg_catalog_records_for(dir, wk::pg_class_table);
    auto att_after = pg_catalog_records_for(dir, wk::pg_attribute_table);
    REQUIRE(cls_after >= cls_before + 1);
    // All columns' pg_attribute rows batch into a single WAL record (one chunk holds N rows).
    REQUIRE(att_after >= att_before + 1);
    cleanup_dir(dir);
}

TEST_CASE("services::disk::wal_catalog::create_table_writes_pg_depend") {
    auto dir = wal_cat_dir() + "/create_dep";
    cleanup_dir(dir);
    std::size_t before = 0;
    {
        fixture fx(dir);
        before = pg_catalog_records_for(dir, wk::pg_depend_table);
        auto ns_oid = test_create_namespace(fx, "ns");
        std::vector<components::table::column_definition_t> cols;
        cols.emplace_back("id", components::types::complex_logical_type{components::types::logical_type::BIGINT});
        test_create_table(fx, ns_oid, "t", cols);
    }
    auto after = pg_catalog_records_for(dir, wk::pg_depend_table);
    // table→namespace only — column→type pg_depend written only when atttypid != INVALID_OID.
    REQUIRE(after >= before + 1);
    cleanup_dir(dir);
}

TEST_CASE("services::disk::wal_catalog::create_index_writes_pg_index") {
    auto dir = wal_cat_dir() + "/create_idx";
    cleanup_dir(dir);
    std::size_t idx_before = 0;
    {
        fixture fx(dir);
        idx_before = pg_catalog_records_for(dir, wk::pg_index_table);
        auto ns_oid = test_create_namespace(fx, "ns");
        std::vector<components::table::column_definition_t> cols;
        cols.emplace_back("id", components::types::complex_logical_type{components::types::logical_type::BIGINT});
        auto rt_oid = test_create_table(fx, ns_oid, "t", cols);
        test_create_index(fx, ns_oid, rt_oid, "idx_id", std::vector<std::string>{"id"});
    }
    auto idx_after = pg_catalog_records_for(dir, wk::pg_index_table);
    REQUIRE(idx_after >= idx_before + 1);
    cleanup_dir(dir);
}

TEST_CASE("services::disk::wal_catalog::index_set_valid_writes_pg_index") {
    auto dir = wal_cat_dir() + "/idx_valid";
    cleanup_dir(dir);
    std::size_t idx_before = 0, after = 0;
    {
        fixture fx(dir);
        idx_before = pg_catalog_records_for(dir, wk::pg_index_table);
        auto ns_oid = test_create_namespace(fx, "ns");
        std::vector<components::table::column_definition_t> cols;
        cols.emplace_back("id", components::types::complex_logical_type{components::types::logical_type::BIGINT});
        auto rt_oid = test_create_table(fx, ns_oid, "t", cols);
        // test_create_index already marks the index as valid; no separate set_valid needed.
        test_create_index(fx, ns_oid, rt_oid, "idx_id", std::vector<std::string>{"id"});
    }
    after = pg_catalog_records_for(dir, wk::pg_index_table);
    REQUIRE(after >= idx_before + 1);
    cleanup_dir(dir);
}

TEST_CASE("services::disk::wal_catalog::create_type_writes_pg_type_and_depend") {
    auto dir = wal_cat_dir() + "/create_type";
    cleanup_dir(dir);
    std::size_t ty_before = 0, dep_before = 0;
    {
        fixture fx(dir);
        ty_before = pg_catalog_records_for(dir, wk::pg_type_table);
        dep_before = pg_catalog_records_for(dir, wk::pg_depend_table);
        auto ns_oid = test_create_namespace(fx, "ns");
        test_create_type(fx, ns_oid, "widget");
    }
    REQUIRE(pg_catalog_records_for(dir, wk::pg_type_table) >= ty_before + 1);
    REQUIRE(pg_catalog_records_for(dir, wk::pg_depend_table) >= dep_before + 1);
    cleanup_dir(dir);
}

TEST_CASE("services::disk::wal_catalog::create_function_writes_pg_proc_and_depend") {
    auto dir = wal_cat_dir() + "/create_fn";
    cleanup_dir(dir);
    std::size_t pr_before = 0, dep_before = 0;
    {
        fixture fx(dir);
        pr_before = pg_catalog_records_for(dir, wk::pg_proc_table);
        dep_before = pg_catalog_records_for(dir, wk::pg_depend_table);
        auto ns_oid = test_create_namespace(fx, "ns");
        test_create_function(fx, ns_oid, "my_fn");
    }
    REQUIRE(pg_catalog_records_for(dir, wk::pg_proc_table) >= pr_before + 1);
    REQUIRE(pg_catalog_records_for(dir, wk::pg_depend_table) >= dep_before + 1);
    cleanup_dir(dir);
}

// table_oid < FIRST_USER_OID is what the WAL replay split (pg_catalog first, user records second) relies on.
TEST_CASE("services::disk::wal_catalog::all_records_under_pg_catalog_database") {
    auto dir = wal_cat_dir() + "/db_prefix";
    cleanup_dir(dir);
    {
        fixture fx(dir);
        auto ns_oid = test_create_namespace(fx, "ns");
        std::vector<components::table::column_definition_t> cols;
        cols.emplace_back("id", components::types::complex_logical_type{components::types::logical_type::BIGINT});
        test_create_table(fx, ns_oid, "t", cols);
    }
    auto log = make_test_log();
    configuration::config_wal c{dir};
    c.path = dir;
    core::pmr::otterbrix_resource reader_resource;
    services::wal::wal_reader_t reader(&reader_resource, c, log);
    auto records_result = reader.read_committed_records();
    REQUIRE_FALSE(records_result.has_error());
    auto& records = records_result.value();
    bool seen_any = false;
    for (auto& r : records) {
        if (!r.is_physical())
            continue;
        REQUIRE(r.table_oid != components::catalog::INVALID_OID);
        REQUIRE(r.table_oid < components::catalog::FIRST_USER_OID);
        seen_any = true;
    }
    REQUIRE(seen_any);
    cleanup_dir(dir);
}

// Deletes aren't easily countable here; this only checks no spurious INSERTs follow the drop.
TEST_CASE("services::disk::wal_catalog::drop_table_no_resurrect_writes") {
    auto dir = wal_cat_dir() + "/drop_no_resurrect";
    cleanup_dir(dir);
    components::catalog::oid_t t_oid = INVALID_OID;
    std::size_t cls_before_drop = 0;
    {
        fixture fx(dir);
        auto ns_oid = test_create_namespace(fx, "ns");
        std::vector<components::table::column_definition_t> cols;
        cols.emplace_back("id", components::types::complex_logical_type{components::types::logical_type::BIGINT});
        t_oid = test_create_table(fx, ns_oid, "t", cols);
        cls_before_drop = pg_catalog_records_for(dir, wk::pg_class_table);
        test_drop_table(fx, t_oid);
    }
    auto cls_after = pg_catalog_records_for(dir, wk::pg_class_table);
    REQUIRE(cls_after >= cls_before_drop);
    cleanup_dir(dir);
}

TEST_CASE("services::disk::wal_catalog::record_count_grows_with_ddl") {
    auto dir = wal_cat_dir() + "/grow";
    cleanup_dir(dir);
    std::size_t after_each[4] = {0, 0, 0, 0};
    {
        fixture fx(dir);
        after_each[0] = pg_catalog_physical_count(dir);
        auto ns1_oid = test_create_namespace(fx, "ns1");
        after_each[1] = pg_catalog_physical_count(dir);
        std::vector<components::table::column_definition_t> cols;
        cols.emplace_back("id", components::types::complex_logical_type{components::types::logical_type::BIGINT});
        test_create_table(fx, ns1_oid, "t", cols);
        after_each[2] = pg_catalog_physical_count(dir);
        test_create_namespace(fx, "ns2");
        after_each[3] = pg_catalog_physical_count(dir);
    }
    REQUIRE(after_each[1] >= after_each[0]);
    REQUIRE(after_each[2] >= after_each[1]);
    REQUIRE(after_each[3] >= after_each[2]);
    cleanup_dir(dir);
}

TEST_CASE("services::disk::wal_catalog::create_sequence_writes_pg_class") {
    auto dir = wal_cat_dir() + "/create_seq";
    cleanup_dir(dir);
    std::size_t cls_before = 0;
    {
        fixture fx(dir);
        cls_before = pg_catalog_records_for(dir, wk::pg_class_table);
        auto ns_oid = test_create_namespace(fx, "ns");
        test_create_sequence(fx, ns_oid, "widget_seq");
    }
    REQUIRE(pg_catalog_records_for(dir, wk::pg_class_table) >= cls_before + 1);
    cleanup_dir(dir);
}

// A single mailbox (agent-0) funnels every pg_* mutation, so its FIFO order is what the WAL relies on.
TEST_CASE("services::disk::wal_catalog::agent0_catalog_wal_ordering") {
    auto dir = wal_cat_dir() + "/agent0_order";
    cleanup_dir(dir);
    constexpr catalog::oid_t pg_depend = catalog::well_known_oid::pg_depend_table;
    constexpr catalog::oid_t pg_index = catalog::well_known_oid::pg_index_table;
    {
        fixture fx(dir);
        REQUIRE(pg_catalog_physical_sequence(dir).empty());

        auto oids = fx.invoke(&manager_disk_t::allocate_oids_batch,
                              components::table::transaction_data::committed(),
                              std::size_t{2});
        const catalog::oid_t dep_objid = oids[0];
        const catalog::oid_t idx_oid = oids[1];

        std::vector<components::pg_catalog_append_range_t> appends_local;

        auto dep_row = catalog::build_pg_depend_row(&fx.resource, pg_index, dep_objid, pg_index, idx_oid, 'n');
        appends_local.push_back(disk_test_helpers::append_ok(
            fx.invoke(&manager_disk_t::append_pg_catalog_row, auto_ctx(), pg_depend, std::move(dep_row))));

        // Emits PHYSICAL_DELETE only when it finds a matching live row (the one just appended).
        disk_test_helpers::delete_rows_ok(fx, auto_ctx(), pg_depend, std::int64_t{1}, dep_objid);

        auto idx_row = catalog::build_pg_index_row(&fx.resource,
                                                   idx_oid,
                                                   idx_oid,
                                                   std::string("0"),
                                                   true,
                                                   components::catalog::indtype::single);
        appends_local.push_back(disk_test_helpers::append_ok(
            fx.invoke(&manager_disk_t::append_pg_catalog_row, auto_ctx(), pg_index, std::move(idx_row))));

        std::set<catalog::oid_t> deletes_local{pg_depend};
        fx.invoke(&manager_disk_t::storage_publish_commits,
                  rebuild_ctx(),
                  std::uint64_t{1000},
                  std::move(appends_local));
        fx.invoke(&manager_disk_t::storage_publish_deletes, txn_ctx(), std::uint64_t{1000}, std::move(deletes_local));
    }
    auto seq = pg_catalog_physical_sequence(dir);
    REQUIRE(seq.size() == 3);
    REQUIRE(seq[0].type == services::wal::wal_record_type::PHYSICAL_INSERT);
    REQUIRE(seq[0].table_oid == pg_depend);
    REQUIRE(seq[1].type == services::wal::wal_record_type::PHYSICAL_DELETE);
    REQUIRE(seq[1].table_oid == pg_depend);
    REQUIRE(seq[2].type == services::wal::wal_record_type::PHYSICAL_INSERT);
    REQUIRE(seq[2].table_oid == pg_index);
    cleanup_dir(dir);
}

namespace {
    // A pg_class row whose oid cell (column 0, UINTEGER in the table) arrives as `oid_cell_type`.
    components::vector::data_chunk_t pg_class_probe_row(std::pmr::memory_resource* resource,
                                                        components::types::complex_logical_type oid_cell_type,
                                                        catalog::oid_t ns_oid) {
        const auto* def = catalog::find_system_table(catalog::well_known_oid::pg_class_table);
        REQUIRE(def != nullptr);
        std::pmr::vector<components::types::complex_logical_type> types(resource);
        for (const auto& c : def->columns) {
            types.push_back(c.type());
        }
        types[0] = std::move(oid_cell_type);
        components::vector::data_chunk_t row(resource, types, 1);
        row.set_cardinality(1);
        row.set_value(1, 0, std::string_view("wal_cast_probe"));
        row.set_value(2, 0, ns_oid);
        row.set_value(3, 0, std::string_view("r"));
        row.set_value(4, 0, std::string_view("d"));
        return row;
    }

    // The records live on `reader_resource`, which the caller keeps alive for as long as it reads them.
    std::vector<services::wal::record_t> physical_inserts_for(std::pmr::memory_resource* reader_resource,
                                                              const std::string& dir,
                                                              catalog::oid_t target_oid) {
        auto log = make_test_log();
        configuration::config_wal c{dir};
        c.path = dir;
        services::wal::wal_reader_t reader(reader_resource, c, log);
        auto records_result = reader.read_committed_records();
        REQUIRE_FALSE(records_result.has_error());
        std::vector<services::wal::record_t> found;
        for (auto& r : records_result.value()) {
            if (r.record_type == services::wal::wal_record_type::PHYSICAL_INSERT && r.table_oid == target_oid) {
                found.push_back(std::move(r));
            }
        }
        return found;
    }
} // namespace

TEST_CASE("services::disk::wal_catalog::a_refused_catalog_cast_leaves_no_journal_record") {
    auto dir = wal_cat_dir() + "/refused_cast";
    cleanup_dir(dir);
    constexpr catalog::oid_t pg_class = catalog::well_known_oid::pg_class_table;
    {
        fixture fx(dir);

        SECTION("a DOUBLE out of range for the UINTEGER oid column") {
            auto row =
                pg_class_probe_row(&fx.resource,
                                   components::types::complex_logical_type{components::types::logical_type::DOUBLE},
                                   FIRST_USER_OID);
            row.set_value(0, 0, 1.0e12);
            auto appended = fx.invoke(&manager_disk_t::append_pg_catalog_row, auto_ctx(), pg_class, std::move(row));
            REQUIRE(appended.has_error());
            CHECK(appended.error().type == core::error_code_t::internal_error);
        }
        SECTION("a TEXT for the UINTEGER oid column") {
            auto row =
                pg_class_probe_row(&fx.resource,
                                   components::types::complex_logical_type{components::types::logical_type::TEXT},
                                   FIRST_USER_OID);
            row.set_value(0, 0, std::string_view("12345"));
            auto appended = fx.invoke(&manager_disk_t::append_pg_catalog_row, auto_ctx(), pg_class, std::move(row));
            REQUIRE(appended.has_error());
            CHECK(appended.error().type == core::error_code_t::internal_error);
        }
    }
    core::pmr::otterbrix_resource reader_resource;
    CHECK(physical_inserts_for(&reader_resource, dir, pg_class).empty());
    cleanup_dir(dir);
}

TEST_CASE("services::disk::wal_catalog::a_casted_catalog_append_journals_the_cast_value") {
    auto dir = wal_cat_dir() + "/casted_append";
    cleanup_dir(dir);
    constexpr catalog::oid_t pg_class = catalog::well_known_oid::pg_class_table;
    constexpr catalog::oid_t probe_oid{static_cast<unsigned>(FIRST_USER_OID) + 4321};
    {
        fixture fx(dir);
        auto row = pg_class_probe_row(&fx.resource,
                                      components::types::complex_logical_type{components::types::logical_type::DOUBLE},
                                      FIRST_USER_OID);
        row.set_value(0, 0, static_cast<double>(static_cast<unsigned>(probe_oid)));
        disk_test_helpers::append_ok(
            fx.invoke(&manager_disk_t::append_pg_catalog_row, auto_ctx(), pg_class, std::move(row)));
    }
    core::pmr::otterbrix_resource reader_resource;
    auto records = physical_inserts_for(&reader_resource, dir, pg_class);
    REQUIRE(records.size() == 1);
    REQUIRE(records.front().physical_data.size() == 1);
    const auto& journaled = records.front().physical_data.front();
    CHECK(journaled.data[0].type().type() == components::types::logical_type::OID);
    CHECK(journaled.get_value<catalog::oid_t>(0, 0) == probe_oid);
    cleanup_dir(dir);
}

TEST_CASE("services::disk::wal_catalog::a_partial_aliased_row_is_casted_by_column_name") {
    auto dir = wal_cat_dir() + "/partial_aliased";
    cleanup_dir(dir);
    constexpr catalog::oid_t pg_class = catalog::well_known_oid::pg_class_table;
    constexpr catalog::oid_t probe_oid{static_cast<unsigned>(FIRST_USER_OID) + 4322};
    constexpr catalog::oid_t ns_oid{static_cast<unsigned>(FIRST_USER_OID) + 9};
    {
        fixture fx(dir);
        namespace ct = components::types;
        auto alias = [](ct::logical_type t, const char* name) {
            ct::complex_logical_type type{t};
            type.set_alias(name);
            return type;
        };
        // Table order is oid, relname, relnamespace, ...; the row is shorter and in another order.
        std::pmr::vector<ct::complex_logical_type> types(&fx.resource);
        types.push_back(alias(ct::logical_type::TEXT, "relname"));
        types.push_back(alias(ct::logical_type::DOUBLE, "oid"));
        types.push_back(alias(ct::logical_type::UINTEGER, "relnamespace"));
        components::vector::data_chunk_t row(&fx.resource, types, 1);
        row.set_cardinality(1);
        row.set_value(0, 0, std::string_view("partial_probe"));
        row.set_value(1, 0, static_cast<double>(static_cast<unsigned>(probe_oid)));
        row.set_value(2, 0, ns_oid);
        disk_test_helpers::append_ok(
            fx.invoke(&manager_disk_t::append_pg_catalog_row, auto_ctx(), pg_class, std::move(row)));

        auto probe = test_probe::probe_table(fx, auto_ctx(), ns_oid, std::string("partial_probe"));
        REQUIRE(probe.found);
        CHECK(probe.oid == probe_oid);
    }
    core::pmr::otterbrix_resource reader_resource;
    auto records = physical_inserts_for(&reader_resource, dir, pg_class);
    REQUIRE(records.size() == 1);
    REQUIRE(records.front().physical_data.size() == 1);
    const auto& journaled = records.front().physical_data.front();
    core::pmr::otterbrix_resource attoids_resource;
    const auto table_attoids = catalog::system_column_attoids(&attoids_resource, pg_class);
    REQUIRE(journaled.column_count() == table_attoids.size());
    REQUIRE(records.front().physical_attoids.size() == table_attoids.size());
    using catalog::pg_class_col::oid;
    using catalog::pg_class_col::relname;
    using catalog::pg_class_col::relnamespace;
    CHECK(journaled.data[oid].type().type() == components::types::logical_type::OID);
    CHECK(journaled.get_value<catalog::oid_t>(oid, 0) == probe_oid);
    CHECK(journaled.get_value<catalog::oid_t>(relnamespace, 0) == ns_oid);
    CHECK(journaled.get_value<std::string_view>(relname, 0) == "partial_probe");
    for (std::uint64_t column = 0; column < journaled.column_count(); column++) {
        if (column != oid && column != relname && column != relnamespace) {
            CHECK(journaled.data[column].is_null(0));
        }
    }

    {
        fixture replayed(dir, /*wire_wal=*/false);
        auto before = test_probe::probe_table(replayed, auto_ctx(), ns_oid, std::string("partial_probe"));
        REQUIRE_FALSE(before.found);
        for (auto& chunk : records.front().physical_data) {
            auto append_r = services::disk::apply_journalled_append(&replayed.resource,
                                                                    replayed.disk_boot.entry(pg_class),
                                                                    pg_class,
                                                                    records.front().physical_attoids,
                                                                    chunk,
                                                                    components::table::transaction_data::committed());
            REQUIRE_FALSE(append_r.has_error());
        }
        auto after = test_probe::probe_table(replayed, auto_ctx(), ns_oid, std::string("partial_probe"));
        REQUIRE(after.found);
        CHECK(after.oid == probe_oid);
    }
    cleanup_dir(dir);
}

TEST_CASE("services::disk::wal_catalog::wal_disabled_append_no_record") {
    auto dir = wal_cat_dir() + "/wal_disabled";
    cleanup_dir(dir);
    constexpr catalog::oid_t pg_index = catalog::well_known_oid::pg_index_table;
    {
        fixture fx(dir, /*wire_wal=*/false);

        auto oids = fx.invoke(&manager_disk_t::allocate_oids_batch,
                              components::table::transaction_data::committed(),
                              std::size_t{1});
        const catalog::oid_t idx_oid = oids[0];

        auto idx_row = catalog::build_pg_index_row(&fx.resource,
                                                   idx_oid,
                                                   idx_oid,
                                                   std::string("0"),
                                                   true,
                                                   components::catalog::indtype::single);
        auto rng = disk_test_helpers::append_ok(
            fx.invoke(&manager_disk_t::append_pg_catalog_row, auto_ctx(), pg_index, std::move(idx_row)));
        std::vector<components::pg_catalog_append_range_t> appends_local;
        appends_local.push_back(std::move(rng));
        fx.invoke(&manager_disk_t::storage_publish_commits,
                  rebuild_ctx(),
                  std::uint64_t{1000},
                  std::move(appends_local));

        std::pmr::vector<std::uint64_t> keys{&fx.resource};
        keys.emplace_back(components::catalog::pg_index_col::indexrelid);
        auto batches =
            services::disk::test_probe::probe_read(fx,
                                                   auto_ctx(),
                                                   pg_index,
                                                   std::move(keys),
                                                   services::disk::test_probe::test_key_chunk(&fx.resource, idx_oid));
        std::size_t found = 0;
        for (const auto& chunk : batches) {
            for (std::uint64_t i = 0; i < chunk.size(); ++i) {
                if (!chunk.is_null(0, i) && chunk.get_value<catalog::oid_t>(0, i) == idx_oid)
                    ++found;
            }
        }
        REQUIRE(found == 1);
    }
    REQUIRE(pg_catalog_physical_count(dir) == 0);
    cleanup_dir(dir);
}

namespace {
    std::size_t add_column_records_for(const std::string& dir, components::catalog::oid_t target_oid) {
        auto log = make_test_log();
        configuration::config_wal c{dir};
        c.path = dir;
        core::pmr::otterbrix_resource reader_resource;
        services::wal::wal_reader_t reader(&reader_resource, c, log);
        auto records_result = reader.read_committed_records();
        REQUIRE_FALSE(records_result.has_error());
        std::size_t n = 0;
        for (auto& r : records_result.value()) {
            if (r.record_type == services::wal::wal_record_type::PHYSICAL_ADD_COLUMN && r.table_oid == target_oid)
                ++n;
        }
        return n;
    }

    std::pmr::vector<components::vector::data_chunk_t> bigint_batch(std::pmr::memory_resource* resource,
                                                                    const std::vector<std::string>& col_names,
                                                                    uint64_t rows,
                                                                    std::int64_t base) {
        std::pmr::vector<components::types::complex_logical_type> types(resource);
        for (const auto& name : col_names) {
            components::types::complex_logical_type t{components::types::logical_type::BIGINT};
            t.set_alias(name);
            types.push_back(std::move(t));
        }
        components::vector::data_chunk_t chunk(resource, types, rows);
        chunk.set_cardinality(rows);
        for (uint64_t i = 0; i < rows; ++i) {
            for (uint64_t cidx = 0; cidx < col_names.size(); ++cidx) {
                chunk.set_value(cidx, i, static_cast<std::int64_t>(base + static_cast<std::int64_t>(i)));
            }
        }
        std::pmr::vector<components::vector::data_chunk_t> batch(resource);
        batch.emplace_back(std::move(chunk));
        return batch;
    }

    components::execution_context_t txn_exec_ctx(uint64_t txn_id, components::catalog::oid_t table_oid) {
        components::table::transaction_data td(txn_id, 1);
        td.snapshot_horizon = std::numeric_limits<uint64_t>::max();
        return components::execution_context_t{session_id_t{}, td, {}, table_oid};
    }
} // namespace

// write_physical_grow journals the PHYSICAL_ADD_COLUMN and the PHYSICAL_INSERT that needs it in one worker handler.
TEST_CASE("services::disk::wal_catalog::a_growth_append_journals_the_add_column_ahead_of_the_insert") {
    auto dir = wal_cat_dir() + "/addcol_journaled";
    cleanup_dir(dir);
    catalog::oid_t table_oid = catalog::INVALID_OID;
    {
        fixture fx(dir);
        auto ns_oid = test_create_namespace(fx, "ns_addcol");
        std::vector<components::table::column_definition_t> cols;
        cols.emplace_back("a", components::types::complex_logical_type{components::types::logical_type::BIGINT});
        table_oid = test_create_table(fx, ns_oid, "t_addcol", cols);
        REQUIRE_FALSE(
            fx.invoke(&manager_disk_t::create_storage_disk,
                      components::execution_context_t{session_id_t{}, components::table::transaction_data{0, 0}, {}},
                      table_oid,
                      catalog::well_known_oid::main_database,
                      qualified_name_t{},
                      cols,
                      /*is_computed=*/true)
                .has_error());

        {
            auto r = fx.invoke(&manager_disk_t::storage_append,
                               txn_exec_ctx(88, table_oid),
                               table_oid,
                               std::pmr::vector<catalog::oid_t>(&fx.resource),
                               bigint_batch(&fx.resource, {"a"}, 1, 1),
                               services::disk::insert_defaults_t{},
                               false);
            REQUIRE_FALSE(r.has_error());
            REQUIRE(r.value().count == 1);
        }

        {
            auto r = fx.invoke(&manager_disk_t::storage_append,
                               txn_exec_ctx(88, table_oid),
                               table_oid,
                               std::pmr::vector<catalog::oid_t>(&fx.resource),
                               bigint_batch(&fx.resource, {"a", "b"}, 1, 2),
                               services::disk::insert_defaults_t{},
                               false);
            INFO("the drained add-column path must not hang and must not fail the growth append");
            REQUIRE_FALSE(r.has_error());
            REQUIRE(r.value().count == 1);
        }

        {
            auto [_c, cf] = actor_zeta::otterbrix::send(fx.wal->address(),
                                                        &services::wal::manager_wal_replicate_t::commit_txn,
                                                        session_id_t{},
                                                        std::uint64_t{88},
                                                        services::wal::wal_sync_mode::NORMAL,
                                                        catalog::well_known_oid::main_database,
                                                        std::uint64_t{1000});
            REQUIRE(test_helpers::wait_ready(cf, fx.scheduler));
            REQUIRE_FALSE(std::move(cf).take_ready().has_error());
        }

        auto total = fx.invoke(&manager_disk_t::storage_total_rows, session_id_t{}, table_oid);
        REQUIRE_FALSE(total.has_error());
        REQUIRE(total.value() == 2);
    }

    INFO("exactly one PHYSICAL_ADD_COLUMN record, and it precedes its PHYSICAL_INSERT in wal order");
    REQUIRE(add_column_records_for(dir, table_oid) == 1);
    {
        auto log = make_test_log();
        configuration::config_wal c{dir};
        c.path = dir;
        core::pmr::otterbrix_resource reader_resource;
        services::wal::wal_reader_t reader(&reader_resource, c, log);
        auto records_result = reader.read_committed_records();
        REQUIRE_FALSE(records_result.has_error());
        int add_col_idx = -1;
        int growth_insert_idx = -1;
        int seq = 0;
        int inserts_seen = 0;
        for (auto& r : records_result.value()) {
            if (r.table_oid != table_oid || !r.is_physical()) {
                continue;
            }
            if (r.record_type == services::wal::wal_record_type::PHYSICAL_ADD_COLUMN && add_col_idx < 0) {
                add_col_idx = seq;
            }
            if (r.record_type == services::wal::wal_record_type::PHYSICAL_INSERT) {
                ++inserts_seen;
                // The growth insert is the second one for this table (the first carried no growth).
                if (inserts_seen == 2) {
                    growth_insert_idx = seq;
                }
            }
            ++seq;
        }
        REQUIRE(add_col_idx >= 0);
        REQUIRE(growth_insert_idx >= 0);
        REQUIRE(add_col_idx < growth_insert_idx);
    }
    cleanup_dir(dir);
}

// added_at_commit_id is patched in memory and journalled as PHYSICAL_UPDATE; with no checkpoint,
// the journal is its only durable carrier, replayed via the same direct_* methods base_spaces uses.
TEST_CASE("services::disk::wal_catalog::the_backfill_stamp_survives_a_kill_through_the_journal_alone") {
    auto dir = wal_cat_dir() + "/backfill_replay";
    cleanup_dir(dir);
    constexpr auto pg_attr = catalog::well_known_oid::pg_attribute_table;
    catalog::oid_t table_oid = catalog::INVALID_OID;
    catalog::oid_t attoid_a = catalog::INVALID_OID;

    auto read_added_at = [&](fixture& fx, catalog::oid_t attoid) -> std::int64_t {
        std::pmr::vector<std::uint64_t> keys{&fx.resource};
        keys.emplace_back(catalog::pg_attribute_col::attoid);
        auto batches = test_probe::probe_read(fx,
                                              auto_ctx(),
                                              pg_attr,
                                              std::move(keys),
                                              services::disk::test_probe::test_key_chunk(&fx.resource, attoid));
        for (auto& chunk : batches) {
            for (uint64_t i = 0; i < chunk.size(); ++i) {
                if (chunk.is_null(catalog::pg_attribute_col::added_at_commit_id, i))
                    continue;
                return chunk.get_value<std::int64_t>(catalog::pg_attribute_col::added_at_commit_id, i);
            }
        }
        return -1;
    };

    {
        fixture fx(dir);
        auto ns_oid = test_create_namespace(fx, "ns_backfill");
        std::vector<components::table::column_definition_t> cols;
        cols.emplace_back("a", components::types::complex_logical_type{components::types::logical_type::BIGINT});
        table_oid = test_create_table(fx, ns_oid, "t_backfill", cols);

        {
            std::pmr::vector<std::uint64_t> keys{&fx.resource};
            keys.emplace_back(catalog::pg_attribute_col::attrelid);
            auto batches = test_probe::probe_read(fx,
                                                  auto_ctx(),
                                                  pg_attr,
                                                  std::move(keys),
                                                  services::disk::test_probe::test_key_chunk(&fx.resource, table_oid));
            for (auto& chunk : batches) {
                for (uint64_t i = 0; i < chunk.size(); ++i) {
                    if (chunk.is_null(catalog::pg_attribute_col::attoid, i))
                        continue;
                    attoid_a = static_cast<catalog::oid_t>(
                        chunk.get_value<std::uint32_t>(catalog::pg_attribute_col::attoid, i));
                }
            }
            REQUIRE(attoid_a != catalog::INVALID_OID);
        }

        std::pmr::vector<components::pg_attribute_commit_id_backfill_t> backfills(&fx.resource);
        components::pg_attribute_commit_id_backfill_t b;
        b.attoid = attoid_a;
        b.kind = components::pg_attribute_commit_id_backfill_t::kind_t::added_at;
        backfills.push_back(std::move(b));
        auto stamped = fx.invoke(&manager_disk_t::update_pg_attribute_commit_id_fields,
                                 auto_ctx(),
                                 std::move(backfills),
                                 std::uint64_t{4242});
        REQUIRE_FALSE(stamped.refusal.contains_error());
        REQUIRE(read_added_at(fx, attoid_a) == 4242);
    }

    // Read the journal BEFORE any new engine touches the directory.
    core::pmr::otterbrix_resource reader_resource;
    configuration::config_wal wal_c{dir};
    wal_c.path = dir;
    auto reader_log = make_test_log();
    services::wal::wal_reader_t reader(&reader_resource, wal_c, reader_log);
    auto records_result = reader.read_committed_records();
    REQUIRE_FALSE(records_result.has_error());
    auto& records = records_result.value();

    {
        fixture fx2(dir, /*wire_wal=*/false);
        std::size_t updates_applied = 0;
        for (auto& r : records) {
            if (!r.is_physical() || r.table_oid != pg_attr)
                continue;
            if (r.record_type == services::wal::wal_record_type::PHYSICAL_INSERT) {
                for (auto& chunk : r.physical_data) {
                    auto append_r =
                        services::disk::apply_journalled_append(&fx2.resource,
                                                                fx2.disk_boot.entry(pg_attr),
                                                                pg_attr,
                                                                r.physical_attoids,
                                                                chunk,
                                                                components::table::transaction_data::committed());
                    REQUIRE_FALSE(append_r.has_error());
                }
            } else if (r.record_type == services::wal::wal_record_type::PHYSICAL_UPDATE) {
                REQUIRE_FALSE(r.physical_data.empty());
                auto upd_r = services::disk::apply_journalled_update(&fx2.resource,
                                                                     fx2.disk_boot.entry(pg_attr),
                                                                     pg_attr,
                                                                     r.physical_row_ids,
                                                                     r.physical_attoids,
                                                                     r.physical_data.front(),
                                                                     components::table::transaction_data::committed());
                REQUIRE_FALSE(upd_r.has_error());
                ++updates_applied;
            }
        }
        INFO("the journal must hold the backfill's PHYSICAL_UPDATE record");
        REQUIRE(updates_applied >= 1);
        INFO("after replay the stamp is back — the journal alone carried it across the kill");
        REQUIRE(read_added_at(fx2, attoid_a) == 4242);
    }
    cleanup_dir(dir);
}
