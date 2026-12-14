// clang-format off
// <actor-zeta/spawn.hpp> requires std::unique_ptr, but does not include it itself
#include <memory>
#include <memory_resource>
#include <actor-zeta/spawn.hpp>
// clang-format on

#include <catch2/catch_test_macros.hpp>
#include <components/context/context.hpp>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <set>
#include <string>
#include <thread>
#include <unistd.h>

#include <components/catalog/catalog_oids.hpp>
#include <components/configuration/configuration.hpp>
#include <components/log/log.hpp>
#include <components/session/session.hpp>
#include <components/table/test/fault_injection_file.hpp>
#include <components/tests/generaty.hpp>
#include <core/config.hpp>
#include <core/executor.hpp>
#include <core/pmr.hpp>
#include <services/wal/manager_wal_replicate.hpp>
#include <services/wal/wal_page.hpp>
#include <services/wal/wal_reader.hpp>
#include "wal_test_attoids.hpp"
#include <components/log/test/test_log.hpp>
#include <core/tests/wait_ready.hpp>
#include <services/wal/tests/wal_test_journal.hpp>

// Injected via services::wal::dev_set_wal_file_interposer: nullptr models an unopenable segment
// (the same value local_file_system.cpp's open_file returns for it), and
// otterbrix_test::faulty_file_handle_t models a device refusing writes/fsyncs.

using namespace services;
using namespace services::wal;
namespace catalog = components::catalog;

namespace {

    using session_id_t = components::session::session_id_t;
    using data_chunk_t = components::vector::data_chunk_t;

    constexpr auto kMainDb = catalog::well_known_oid::main_database;
    constexpr catalog::oid_t kTestTableOid{16700};

    std::filesystem::path base_path() {
        static std::filesystem::path p =
            std::filesystem::temp_directory_path() / ("test_wal_refusal_" + std::to_string(::getpid()));
        return p;
    }

    class wal_fault_scope_t final : public wal_file_interposer_t {
    public:
        wal_fault_scope_t() { dev_set_wal_file_interposer(this); }
        ~wal_fault_scope_t() override { dev_set_wal_file_interposer(nullptr); }

        wal_fault_scope_t(const wal_fault_scope_t&) = delete;
        wal_fault_scope_t& operator=(const wal_fault_scope_t&) = delete;

        std::string refuse_open_marker;
        std::string faulty_marker;
        otterbrix_test::fault_plan_t plan;

        std::unique_ptr<core::filesystem::file_handle_t>
        wrap(const std::filesystem::path& path, std::unique_ptr<core::filesystem::file_handle_t> inner) override {
            const auto name = path.string();
            if (!refuse_open_marker.empty() && name.find(refuse_open_marker) != std::string::npos) {
                return nullptr;
            }
            if (inner != nullptr && !faulty_marker.empty() && name.find(faulty_marker) != std::string::npos) {
                return std::make_unique<otterbrix_test::faulty_file_handle_t>(std::move(inner), plan);
            }
            return inner;
        }
    };

    void break_page_crc(const std::filesystem::path& seg, size_t data_page_index) {
        std::fstream file(seg, std::ios::in | std::ios::out | std::ios::binary);
        REQUIRE(file.is_open());
        const auto offset = static_cast<std::streamoff>(data_page_index * PAGE_SIZE + PAGE_HEADER_SIZE + 7);
        file.seekg(offset);
        char byte = 0;
        file.read(&byte, 1);
        REQUIRE(file.good());
        byte = static_cast<char>(byte ^ 0x5a);
        file.seekp(offset);
        file.write(&byte, 1);
        file.flush();
        REQUIRE(file.good());
    }

    template<typename F>
    decltype(auto) await_ready(F& fut) {
        REQUIRE(test_helpers::wait_ready(fut));
        return std::move(fut).take_ready();
    }

    std::pmr::vector<data_chunk_t> one_chunk(std::pmr::memory_resource* arena, size_t rows) {
        std::pmr::vector<data_chunk_t> chunks(arena);
        chunks.emplace_back(gen_data_chunk(rows, arena));
        return chunks;
    }

    std::string segment_name(uint32_t index) {
        std::string suffix = std::to_string(index);
        suffix.insert(suffix.begin(), 6 - suffix.size(), '0');
        return "wal_" + std::to_string(static_cast<unsigned>(kMainDb)) + "_" + suffix;
    }

    configuration::config_wal make_config(const std::filesystem::path& path, size_t max_segment_size, bool wipe) {
        if (wipe) {
            std::filesystem::remove_all(path);
        }
        std::filesystem::create_directories(path);
        configuration::config_wal config(path);
        if (max_segment_size != 0) {
            config.max_segment_size = max_segment_size;
        }
        return config;
    }

    struct wal_env_t {
        explicit wal_env_t(const std::filesystem::path& path, size_t max_segment_size = 0, bool wipe = true)
            : path_(path)
            , log_(make_test_log())
            , scheduler_(new actor_zeta::shared_work(2, 1000))
            , config_(make_config(path, max_segment_size, wipe))
            , manager_(actor_zeta::spawn<manager_wal_replicate_t>(
                  &resource_,
                  scheduler_.get(),
                  config_,
                  log_,
                  components::pipeline::no_mailbox(),
                  components::pipeline::no_mailbox(),
                  configuration::pump_intervals_t{},
                  wal_test::journal_ends_on_disk(&resource_, config_, log_))) {
            scheduler_->start();
        }

        ~wal_env_t() {
            scheduler_->stop();
            manager_.reset();
        }

        std::pmr::vector<data_chunk_t> make_insert_batch(size_t rows) { return one_chunk(&resource_, rows); }

        auto send_insert(uint64_t txn_id, size_t rows, uint64_t row_start = 0) {
            auto [ns, fut] = actor_zeta::otterbrix::send(manager_->address(),
                                                         &manager_wal_replicate_t::write_physical_insert,
                                                         session_id_t::generate_uid(),
                                                         kTestTableOid,
                                                         wal_test::attoids_for(make_insert_batch(rows)),
                                                         make_insert_batch(rows),
                                                         row_start,
                                                         static_cast<uint64_t>(rows),
                                                         txn_id,
                                                         uint64_t{0},
                                                         kMainDb);
            return std::move(fut);
        }

        auto send_commit(uint64_t txn_id, wal_sync_mode mode, uint64_t commit_id = 0) {
            auto [ns, fut] = actor_zeta::otterbrix::send(manager_->address(),
                                                         &manager_wal_replicate_t::commit_txn,
                                                         session_id_t::generate_uid(),
                                                         txn_id,
                                                         mode,
                                                         kMainDb,
                                                         commit_id);
            return std::move(fut);
        }

        auto send_current_wal_id() {
            auto [ns, fut] = actor_zeta::otterbrix::send(manager_->address(),
                                                         &manager_wal_replicate_t::current_wal_id,
                                                         session_id_t::generate_uid());
            return std::move(fut);
        }

        auto send_truncate_before(services::wal::id_t checkpoint_id) {
            auto [ns, fut] = actor_zeta::otterbrix::send(manager_->address(),
                                                         &manager_wal_replicate_t::truncate_before,
                                                         session_id_t::generate_uid(),
                                                         checkpoint_id);
            return std::move(fut);
        }

        std::filesystem::path path_;
        core::pmr::otterbrix_resource resource_;
        log_t log_;
        actor_zeta::scheduler_ptr scheduler_;
        configuration::config_wal config_;
        std::unique_ptr<manager_wal_replicate_t, actor_zeta::pmr::deleter_t> manager_;
    };

} // namespace

// A refused page write must not surface as a wal_id: the record is 500 rows (over PAGE_DATA_SIZE)
// so append() flushes mid-record, the exact call whose bool answer must not be dropped.
TEST_CASE("wal::refusal::a_refused_page_write_is_not_reported_as_a_written_record") {
    wal_fault_scope_t fault;
    fault.faulty_marker = "wal_";
    fault.plan.fail_after_writes = 1; // counts allowed successes: 1 lets the header land, then refuses

    wal_env_t env(base_path() / "refused_page_write");

    auto fut = env.send_insert(/*txn_id=*/100, /*rows=*/500);
    auto result = await_ready(fut);

    INFO("a record the page writer refused must not be answered with its wal_id");
    REQUIRE(result.has_error());
    REQUIRE(result.error().type == core::error_code_t::io_error);
    REQUIRE(fault.plan.writes_seen > 1);
}

// A failed fsync under FULL must refuse the commit: a dropped flush_and_sync() would report a
// durable commit over an unsynced page, when FULL's whole meaning is that the marker is on disk.
TEST_CASE("wal::refusal::a_failed_fsync_under_full_sync_refuses_the_commit") {
    wal_fault_scope_t fault;
    fault.faulty_marker = "wal_";
    fault.plan.fail_syncs_from = 1; // 1-based: the very first sync fails

    wal_env_t env(base_path() / "failed_fsync");

    auto insert_fut = env.send_insert(/*txn_id=*/200, /*rows=*/4);
    auto insert_result = await_ready(insert_fut);
    REQUIRE_FALSE(insert_result.has_error());

    auto commit_fut = env.send_commit(/*txn_id=*/200, wal_sync_mode::FULL);
    auto commit_result = await_ready(commit_fut);

    INFO("FULL sync means the marker is on the device; a failed fsync cannot report a commit");
    REQUIRE(commit_result.has_error());
    REQUIRE(commit_result.error().type == core::error_code_t::io_error);
    REQUIRE(fault.plan.syncs_seen >= 1);
}

// A refused COMMIT marker is an abort the journal agrees with: neither the written-but-unsynced page nor the page
// still buffered after a refused write may bring the transaction back on reopen.
TEST_CASE("wal::refusal::a_refused_commit_marker_is_not_replayed") {
    struct scenario_t {
        const char* name;
        bool fsync_refused;
        bool later_commit;
    };
    for (const auto& scenario : {scenario_t{"fsync_alone", true, false},
                                 scenario_t{"fsync_then_commit", true, true},
                                 scenario_t{"write_alone", false, false},
                                 scenario_t{"write_then_commit", false, true}}) {
        INFO(scenario.name);
        const auto path = base_path() / (std::string("refused_marker_") + scenario.name);
        {
            wal_fault_scope_t fault;
            fault.faulty_marker = "wal_";
            wal_env_t env(path);

            auto insert_fut = env.send_insert(/*txn_id=*/200, /*rows=*/4);
            REQUIRE_FALSE(await_ready(insert_fut).has_error());
            if (scenario.fsync_refused) {
                fault.plan.fail_syncs_from = 1;
            } else {
                fault.plan.fail_writes_from = fault.plan.writes_seen + 1;
            }
            auto refused_fut = env.send_commit(/*txn_id=*/200, wal_sync_mode::FULL, /*commit_id=*/10);
            REQUIRE(await_ready(refused_fut).has_error());
            fault.plan.fail_syncs_from = 0;
            fault.plan.fail_writes_from = 0;

            if (scenario.later_commit) {
                auto later_insert_fut = env.send_insert(/*txn_id=*/201, /*rows=*/3);
                REQUIRE_FALSE(await_ready(later_insert_fut).has_error());
                auto later_commit_fut = env.send_commit(/*txn_id=*/201, wal_sync_mode::FULL, /*commit_id=*/11);
                REQUIRE_FALSE(await_ready(later_commit_fut).has_error());
            }
        }

        auto log = make_test_log();
        core::pmr::otterbrix_resource resource;
        configuration::config_wal config(path);
        wal_reader_t reader(&resource, config, log);
        std::set<std::uint64_t> commit_ids;
        auto records = reader.read_committed_records(&commit_ids);
        REQUIRE_FALSE(records.has_error());
        CHECK_FALSE(commit_ids.contains(10));
        CHECK(commit_ids.contains(11) == scenario.later_commit);
        bool refused_replayed = false;
        bool later_replayed = false;
        for (const auto& record : records.value()) {
            refused_replayed = refused_replayed || record.transaction_id == 200;
            later_replayed = later_replayed || (record.transaction_id == 201 && record.is_physical());
        }
        CHECK_FALSE(refused_replayed);
        CHECK(later_replayed == scenario.later_commit);
    }
}

// Truncation must refuse a segment it cannot read, not delete it: "unreadable" and "empty" both
// read as page_count()==0, so the empty branch could unlink an unaccountable segment. The
// assertion is on the filesystem, not the returned status.
TEST_CASE("wal::refusal::truncation_keeps_a_segment_it_cannot_read") {
    wal_fault_scope_t fault;

    wal_env_t env(base_path() / "truncate_refusal", /*max_segment_size=*/8192);

    for (uint64_t i = 0; i < 12; ++i) {
        auto fut = env.send_insert(/*txn_id=*/300 + i, /*rows=*/40, i * 40);
        auto result = await_ready(fut);
        REQUIRE_FALSE(result.has_error());
    }

    const auto db_dir = env.config_.path / std::to_string(static_cast<unsigned>(kMainDb));
    const auto first_segment = db_dir / segment_name(0);
    REQUIRE(std::filesystem::exists(first_segment));
    REQUIRE(std::filesystem::exists(db_dir / segment_name(1)));

    auto cur_fut = env.send_current_wal_id();
    auto checkpoint_r = await_ready(cur_fut);
    REQUIRE_FALSE(checkpoint_r.has_error());
    const auto checkpoint_id = checkpoint_r.value();
    REQUIRE(checkpoint_id > 0);

    fault.refuse_open_marker = segment_name(0);

    auto truncate_fut = env.send_truncate_before(checkpoint_id);
    auto truncate_error = await_ready(truncate_fut);

    fault.refuse_open_marker.clear();
    const bool segment_survived = std::filesystem::exists(first_segment);
    const auto surviving_size = segment_survived ? std::filesystem::file_size(first_segment) : 0;

    INFO("a segment that cannot be READ is not a segment that is EMPTY");
    REQUIRE(segment_survived);
    REQUIRE(surviving_size > 0);

    REQUIRE(truncate_error.contains_error());
    REQUIRE(truncate_error.type == core::error_code_t::io_error);
}

// The control half (no fault) proves records exist, so an empty answer in the fault half can
// only be the refusal, not an empty journal.
TEST_CASE("wal::refusal::startup_replay_refuses_a_segment_that_will_not_open") {
    const auto path = base_path() / "replay_refusal";
    auto log = make_test_log();
    core::pmr::otterbrix_resource resource;
    configuration::config_wal config(path);

    {
        wal_env_t env(path);
        auto insert_fut = env.send_insert(/*txn_id=*/400, /*rows=*/6);
        REQUIRE_FALSE(await_ready(insert_fut).has_error());
        auto commit_fut = env.send_commit(/*txn_id=*/400, wal_sync_mode::FULL);
        REQUIRE_FALSE(await_ready(commit_fut).has_error());
    }

    {
        wal_reader_t reader(&resource, config, log);
        auto records = reader.read_committed_records();
        REQUIRE_FALSE(records.has_error());
        REQUIRE_FALSE(records.value().empty());
    }

    {
        wal_fault_scope_t fault;
        fault.refuse_open_marker = segment_name(0);

        wal_reader_t reader(&resource, config, log);
        auto records = reader.read_committed_records();

        INFO("replay that cannot read a segment must refuse, not answer 'there was nothing'");
        REQUIRE(records.has_error());
        REQUIRE(records.error().type == core::error_code_t::io_error);
    }
}

TEST_CASE("wal::refusal::the_insert_payload_is_built_on_the_fixture_arena") {
    const auto path = base_path() / "payload_arena";
    std::filesystem::remove_all(path);
    std::filesystem::create_directories(path);
    wal_env_t env(path);

    auto batch = env.make_insert_batch(4);
    REQUIRE(batch.size() == 1);
    REQUIRE(batch.get_allocator().resource() == &env.resource_);
    REQUIRE(batch.front().resource() == &env.resource_);
}

// The reader refuses a record whose attoid count differs from a chunk's column count, and the engine then
// cannot start: the writer must refuse that shape before anything reaches the journal.
TEST_CASE("wal::refusal::an_insert_whose_attoids_do_not_match_its_columns_is_refused_at_write") {
    const auto path = base_path() / "attoid_shape";
    auto log = make_test_log();
    core::pmr::otterbrix_resource resource;
    configuration::config_wal config(path);

    {
        wal_env_t env(path);
        auto good_fut = env.send_insert(/*txn_id=*/600, /*rows=*/3);
        REQUIRE_FALSE(await_ready(good_fut).has_error());

        auto batch = env.make_insert_batch(3);
        auto attoids = wal_test::attoids_for(batch);
        attoids.pop_back();
        auto [ns, bad_fut] = actor_zeta::otterbrix::send(env.manager_->address(),
                                                         &manager_wal_replicate_t::write_physical_insert,
                                                         session_id_t::generate_uid(),
                                                         kTestTableOid,
                                                         std::move(attoids),
                                                         std::move(batch),
                                                         uint64_t{3},
                                                         uint64_t{3},
                                                         uint64_t{601},
                                                         uint64_t{0},
                                                         kMainDb);
        auto bad_result = await_ready(bad_fut);
        INFO("attoids narrower than the chunk are the record the reader cannot open");
        REQUIRE(bad_result.has_error());
        REQUIRE(bad_result.error().type == core::error_code_t::internal_error);

        auto commit_good = env.send_commit(/*txn_id=*/600, wal_sync_mode::FULL);
        REQUIRE_FALSE(await_ready(commit_good).has_error());
        auto commit_bad = env.send_commit(/*txn_id=*/601, wal_sync_mode::FULL);
        REQUIRE_FALSE(await_ready(commit_bad).has_error());
    }

    wal_reader_t reader(&resource, config, log);
    auto records = reader.read_committed_records();
    REQUIRE_FALSE(records.has_error());
    size_t inserts = 0;
    for (const auto& record : records.value()) {
        if (record.record_type == wal_record_type::PHYSICAL_INSERT) {
            REQUIRE(record.transaction_id == 600);
            inserts++;
        }
    }
    REQUIRE(inserts == 1);
}

namespace {

    size_t committed_records_of(const std::filesystem::path& path, wal_record_type type, uint64_t txn_id) {
        auto log = make_test_log();
        core::pmr::otterbrix_resource resource;
        configuration::config_wal config(path);
        wal_reader_t reader(&resource, config, log);
        auto records = reader.read_committed_records();
        REQUIRE_FALSE(records.has_error());
        size_t found = 0;
        for (const auto& record : records.value()) {
            if (record.record_type == type && record.transaction_id == txn_id) {
                found++;
            }
        }
        return found;
    }

    std::unique_ptr<data_chunk_t> one_column_schema(std::pmr::memory_resource* arena) {
        std::pmr::vector<components::types::complex_logical_type> types(arena);
        types.emplace_back(components::types::logical_type::BIGINT);
        auto chunk = std::make_unique<data_chunk_t>(arena, types, 1);
        chunk->set_cardinality(1);
        chunk->set_value(0, 0, int64_t{1});
        return chunk;
    }

} // namespace

// The ADD_COLUMN half of a grow is appended before the insert half is looked at, so a wrong insert shape must be
// refused up front or the schema-growth record stays in the journal alone.
TEST_CASE("wal::refusal::a_grow_whose_insert_shape_is_wrong_journals_nothing") {
    const auto path = base_path() / "grow_shape";
    {
        wal_env_t env(path);
        auto batch = env.make_insert_batch(3);
        auto attoids = wal_test::attoids_for(batch);
        attoids.pop_back();
        auto [ns, fut] = actor_zeta::otterbrix::send(env.manager_->address(),
                                                     &manager_wal_replicate_t::write_physical_grow,
                                                     session_id_t::generate_uid(),
                                                     kTestTableOid,
                                                     one_column_schema(&env.resource_),
                                                     uint64_t{0},
                                                     std::move(attoids),
                                                     std::move(batch),
                                                     uint64_t{0},
                                                     uint64_t{3},
                                                     uint64_t{700},
                                                     uint64_t{0},
                                                     kMainDb);
        auto result = await_ready(fut);
        REQUIRE(result.has_error());
        REQUIRE(result.error().type == core::error_code_t::internal_error);
        auto commit = env.send_commit(/*txn_id=*/700, wal_sync_mode::FULL);
        REQUIRE_FALSE(await_ready(commit).has_error());
    }
    CHECK(committed_records_of(path, wal_record_type::PHYSICAL_ADD_COLUMN, 700) == 0);
    CHECK(committed_records_of(path, wal_record_type::PHYSICAL_INSERT, 700) == 0);
}

// Without the guard the update is journaled with one attoid short of its chunk, the shape the reader refuses.
TEST_CASE("wal::refusal::an_update_whose_attoids_do_not_match_its_columns_is_refused_at_write") {
    const auto path = base_path() / "update_shape";
    {
        wal_env_t env(path);
        auto send_update = [&](uint64_t txn_id, bool break_shape) {
            auto batch = env.make_insert_batch(3);
            auto attoids = wal_test::attoids_for(batch);
            if (break_shape) {
                attoids.pop_back();
            }
            std::pmr::vector<int64_t> row_ids({0, 1, 2}, &env.resource_);
            auto [ns, fut] = actor_zeta::otterbrix::send(env.manager_->address(),
                                                         &manager_wal_replicate_t::write_physical_update,
                                                         session_id_t::generate_uid(),
                                                         kTestTableOid,
                                                         std::move(row_ids),
                                                         std::move(attoids),
                                                         std::move(batch),
                                                         uint64_t{3},
                                                         txn_id,
                                                         uint64_t{0},
                                                         kMainDb);
            return std::move(fut);
        };
        auto good = send_update(800, false);
        REQUIRE_FALSE(await_ready(good).has_error());
        auto bad = send_update(801, true);
        auto bad_result = await_ready(bad);
        REQUIRE(bad_result.has_error());
        REQUIRE(bad_result.error().type == core::error_code_t::internal_error);
        auto commit_good = env.send_commit(800, wal_sync_mode::FULL);
        REQUIRE_FALSE(await_ready(commit_good).has_error());
        auto commit_bad = env.send_commit(801, wal_sync_mode::FULL);
        REQUIRE_FALSE(await_ready(commit_bad).has_error());
    }
    CHECK(committed_records_of(path, wal_record_type::PHYSICAL_UPDATE, 800) == 1);
    CHECK(committed_records_of(path, wal_record_type::PHYSICAL_UPDATE, 801) == 0);
}

// Without the guard the record carries a 1-column schema chunk under 2 attoids, which the reader refuses.
TEST_CASE("wal::refusal::an_add_column_whose_attoids_do_not_match_its_columns_is_refused_at_write") {
    const auto path = base_path() / "add_column_shape";
    {
        wal_env_t env(path);
        auto send_add_column = [&](uint64_t txn_id, size_t attoid_count) {
            column_attoids_t attoids(&env.resource_);
            for (size_t i = 0; i < attoid_count; i++) {
                attoids.push_back(catalog::oid_t{static_cast<unsigned>(catalog::FIRST_USER_OID) + 100 +
                                                 static_cast<std::uint32_t>(i)});
            }
            auto [ns, fut] = actor_zeta::otterbrix::send(env.manager_->address(),
                                                         &manager_wal_replicate_t::write_physical_add_column,
                                                         session_id_t::generate_uid(),
                                                         kTestTableOid,
                                                         std::move(attoids),
                                                         one_column_schema(&env.resource_),
                                                         uint64_t{0},
                                                         txn_id,
                                                         uint64_t{0},
                                                         kMainDb);
            return std::move(fut);
        };
        auto good = send_add_column(900, 1);
        REQUIRE_FALSE(await_ready(good).has_error());
        auto bad = send_add_column(901, 2);
        auto bad_result = await_ready(bad);
        REQUIRE(bad_result.has_error());
        REQUIRE(bad_result.error().type == core::error_code_t::internal_error);
        auto commit_good = env.send_commit(900, wal_sync_mode::FULL);
        REQUIRE_FALSE(await_ready(commit_good).has_error());
        auto commit_bad = env.send_commit(901, wal_sync_mode::FULL);
        REQUIRE_FALSE(await_ready(commit_bad).has_error());
    }
    CHECK(committed_records_of(path, wal_record_type::PHYSICAL_ADD_COLUMN, 900) == 1);
    CHECK(committed_records_of(path, wal_record_type::PHYSICAL_ADD_COLUMN, 901) == 0);
}

TEST_CASE("wal::refusal::current_wal_id_under_a_recovery_error") {
    const auto path = base_path() / "current_id_recovery_error";
    const auto db_dir = configuration::config_wal(path).path / std::to_string(static_cast<unsigned>(kMainDb));
    {
        wal_env_t env(path, /*max_segment_size=*/8192);
        for (uint64_t i = 0; i < 20; ++i) {
            auto fut = env.send_insert(/*txn_id=*/1000 + i, /*rows=*/40, i * 40);
            REQUIRE_FALSE(await_ready(fut).has_error());
        }
    }
    REQUIRE(std::filesystem::exists(db_dir / segment_name(2)));
    break_page_crc(db_dir / segment_name(0), 1);

    // Behind the break replay does not reach it, so the startup scan does not refuse; the journal end does.
    wal_fault_scope_t fault;
    fault.refuse_open_marker = segment_name(2);
    wal_env_t env(path, /*max_segment_size=*/0, /*wipe=*/false);
    auto cur_fut = env.send_current_wal_id();
    REQUIRE(await_ready(cur_fut).has_error());
}

TEST_CASE("wal::refusal::a_segment_replay_needs_that_does_not_open_refuses_the_startup_scan") {
    const auto path = base_path() / "scan_refuses_unopened_segment";
    const auto db_dir = configuration::config_wal(path).path / std::to_string(static_cast<unsigned>(kMainDb));
    {
        wal_env_t env(path, /*max_segment_size=*/8192);
        for (uint64_t i = 0; i < 20; ++i) {
            auto fut = env.send_insert(/*txn_id=*/1100 + i, /*rows=*/40, i * 40);
            REQUIRE_FALSE(await_ready(fut).has_error());
        }
    }
    REQUIRE(std::filesystem::exists(db_dir / segment_name(2)));

    wal_fault_scope_t fault;
    fault.refuse_open_marker = segment_name(2);
    core::pmr::otterbrix_resource resource;
    auto log = make_test_log();
    wal_reader_t reader(&resource, configuration::config_wal(path), log);
    REQUIRE(reader.scan_committed_records().has_error());
}
