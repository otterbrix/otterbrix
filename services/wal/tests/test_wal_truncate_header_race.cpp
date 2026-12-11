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
#include <string>
#include <thread>
#include <unistd.h>

#include <components/catalog/catalog_oids.hpp>
#include <components/configuration/configuration.hpp>
#include <components/log/log.hpp>
#include <components/session/session.hpp>
#include <components/tests/generaty.hpp>
#include <core/config.hpp>
#include <core/executor.hpp>
#include <core/file/file_handle.hpp>
#include <core/pmr.hpp>
#include <services/wal/manager_wal_replicate.hpp>
#include <services/wal/wal_page.hpp>
#include "wal_test_attoids.hpp"
#include <services/wal/wal_page_reader.hpp>
#include <components/log/test/test_log.hpp>
#include <core/tests/wait_ready.hpp>
#include <services/wal/tests/wal_test_journal.hpp>

// ONE PAGE, ONE READ: deciding a segment's fate from TWO reads of the same page (verify, then a
// second read_page_header that swallows its own failure into a zeroed header) lets a read that
// fails only the second time produce page_end_lsn==0, which unlinks a segment whose records sit
// ABOVE the checkpoint. The injection below allows the first read and refuses the second.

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
            std::filesystem::temp_directory_path() / ("test_wal_truncate_header_race_" + std::to_string(::getpid()));
        return p;
    }

    // Fails the Nth and every later positional read that covers one byte offset, as a bad sector fails every read
    // that spans it; all other I/O delegates untouched. Counting is what fault_plan_t cannot express — its
    // fail_reads_at_location refuses EVERY read at the offset, which would fail the checksum
    // pass too and never open the window this file is about.
    class nth_read_at_offset_fails_t final : public core::filesystem::file_handle_t {
    public:
        nth_read_at_offset_fails_t(std::unique_ptr<core::filesystem::file_handle_t> inner,
                                   uint64_t target_offset,
                                   uint64_t fail_from_nth,
                                   uint64_t& reads_at_offset)
            : core::filesystem::file_handle_t(inner->fs_, inner->path())
            , inner_(std::move(inner))
            , target_offset_(target_offset)
            , fail_from_nth_(fail_from_nth)
            , reads_at_offset_(reads_at_offset) {}

        bool read(void* buffer, uint64_t nr_bytes, uint64_t location) override {
            if (location <= target_offset_ && target_offset_ < location + nr_bytes) {
                ++reads_at_offset_;
                if (reads_at_offset_ >= fail_from_nth_) {
                    return false;
                }
            }
            return inner_->read(buffer, nr_bytes, location);
        }

        int64_t read(void* buffer, uint64_t nr_bytes) override { return inner_->read(buffer, nr_bytes); }
        core::filesystem::write_result_t write(void* buffer, uint64_t nr_bytes) override {
            return inner_->write(buffer, nr_bytes);
        }
        bool write(void* buffer, uint64_t nr_bytes, uint64_t location) override {
            return inner_->write(buffer, nr_bytes, location);
        }
        bool seek(uint64_t location) override { return inner_->seek(location); }
        uint64_t seek_position() override { return inner_->seek_position(); }
        bool sync() override { return inner_->sync(); }
        bool truncate(int64_t new_size) override { return inner_->truncate(new_size); }
        bool trim(uint64_t offset_bytes, uint64_t length_bytes) override {
            return inner_->trim(offset_bytes, length_bytes);
        }
        uint64_t file_size() override { return inner_->file_size(); }
        // Delegating, and it must FORWARD the refusal: a slot of its own answering "no error"
        // while the wrapped handle refused would be a new liar (core/file/file_handle.hpp).
        core::error_t close() override { return inner_->close(); }

    private:
        std::unique_ptr<core::filesystem::file_handle_t> inner_;
        uint64_t target_offset_;
        uint64_t fail_from_nth_;
        uint64_t& reads_at_offset_;
    };

    class second_read_fault_scope_t final : public wal_file_interposer_t {
    public:
        second_read_fault_scope_t() { dev_set_wal_file_interposer(this); }
        ~second_read_fault_scope_t() override { dev_set_wal_file_interposer(nullptr); }

        second_read_fault_scope_t(const second_read_fault_scope_t&) = delete;
        second_read_fault_scope_t& operator=(const second_read_fault_scope_t&) = delete;

        std::string marker;          // segment files matching this get the wrapper
        uint64_t target_offset{0};   // the last data page's byte offset
        uint64_t fail_from_nth{2};   // let the checksum pass through, refuse the re-read
        uint64_t reads_at_offset{0}; // diagnostics: how many reads hit the offset

        std::unique_ptr<core::filesystem::file_handle_t>
        wrap(const std::filesystem::path& path, std::unique_ptr<core::filesystem::file_handle_t> inner) override {
            if (inner != nullptr && !marker.empty() && path.string().find(marker) != std::string::npos) {
                return std::make_unique<nth_read_at_offset_fails_t>(std::move(inner),
                                                                    target_offset,
                                                                    fail_from_nth,
                                                                    reads_at_offset);
            }
            return inner;
        }
    };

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

    configuration::config_wal make_config(const std::filesystem::path& path, size_t max_segment_size) {
        std::filesystem::remove_all(path);
        std::filesystem::create_directories(path);
        configuration::config_wal config(path);
        if (max_segment_size != 0) {
            config.max_segment_size = max_segment_size;
        }
        return config;
    }

    struct wal_env_t {
        explicit wal_env_t(const std::filesystem::path& path, size_t max_segment_size = 0)
            : path_(path)
            , log_(make_test_log())
            , scheduler_(new actor_zeta::shared_work(2, 1000))
            , config_(make_config(path, max_segment_size))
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

        // Built on the fixture's own arena (core::pmr::otterbrix_resource, resource_tracer_t under
        // ASAN), mirroring production (agent_disk_t::storage_append_inner builds off resource()).
        // resource_ is declared FIRST so it outlives ~wal_env_t's teardown of manager_. Extracted
        // so a test can assert the ARENA of a REAL payload before it's moved into the message.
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

        auto send_commit(uint64_t txn_id) {
            auto [ns, fut] = actor_zeta::otterbrix::send(manager_->address(),
                                                         &manager_wal_replicate_t::commit_txn,
                                                         session_id_t::generate_uid(),
                                                         txn_id,
                                                         wal_sync_mode::NORMAL,
                                                         kMainDb,
                                                         uint64_t{0});
            return std::move(fut);
        }

        auto send_truncate_before(services::wal::id_t checkpoint_id) {
            auto [ns, fut] = actor_zeta::otterbrix::send(manager_->address(),
                                                         &manager_wal_replicate_t::truncate_before,
                                                         session_id_t::generate_uid(),
                                                         checkpoint_id);
            return std::move(fut);
        }

        std::filesystem::path db_dir() const { return config_.path / std::to_string(static_cast<unsigned>(kMainDb)); }

        std::filesystem::path path_;
        core::pmr::otterbrix_resource resource_;
        log_t log_;
        actor_zeta::scheduler_ptr scheduler_;
        configuration::config_wal config_;
        std::unique_ptr<manager_wal_replicate_t, actor_zeta::pmr::deleter_t> manager_;
    };

} // namespace

// A header re-read that fails between verify and decide must not unlink the segment: checkpoint
// id 1 sits below every id the closed segment holds, so a zeroed header answering
// page_end_lsn==0<=1 would destroy the file instead of skipping it.
// BEFORE: segment 000000 was unlinked with every record above the checkpoint in it.
TEST_CASE("wal::truncate::a_failed_header_reread_does_not_unlink_a_live_segment") {
    second_read_fault_scope_t fault;

    // Small segments force a rotation so segment 000000 is closed (a truncation candidate).
    wal_env_t env(base_path() / "header_race", /*max_segment_size=*/8192);

    for (uint64_t i = 0; i < 12; ++i) {
        auto fut = env.send_insert(/*txn_id=*/100 + i, /*rows=*/40, i * 40);
        auto result = await_ready(fut);
        REQUIRE_FALSE(result.has_error());
    }
    {
        auto fut = env.send_commit(/*txn_id=*/112);
        auto result = await_ready(fut);
        REQUIRE_FALSE(result.has_error());
    }

    const auto first_segment = env.db_dir() / segment_name(0);
    REQUIRE(std::filesystem::exists(first_segment));
    REQUIRE(std::filesystem::exists(env.db_dir() / segment_name(1)));

    // The last data page of segment 000000: page indices count the file header page at 0.
    const auto seg_size = std::filesystem::file_size(first_segment);
    REQUIRE(seg_size > PAGE_SIZE);
    const uint64_t last_data_page = (seg_size / PAGE_SIZE) - 1;
    fault.target_offset = last_data_page * PAGE_SIZE;
    fault.fail_from_nth = 2; // the checksum pass reads it once; the re-read is refused
    fault.marker = segment_name(0);

    auto truncate_fut = env.send_truncate_before(/*checkpoint_wal_id=*/1);
    auto truncate_error = await_ready(truncate_fut);
    fault.marker.clear();

    INFO("reads that hit the last data page of segment 000000: " << fault.reads_at_offset);
    INFO("a header whose re-read failed is not a header of zeros; the segment holds ids above "
         "checkpoint 1 and must survive");
    REQUIRE(std::filesystem::exists(first_segment));
    REQUIRE_FALSE(truncate_error.contains_error());
}

// A data page that cannot be read is not the end of the segment: the records on it and after it may be
// committed transactions, so the read is refused instead of answered as a shorter journal.
TEST_CASE("wal::read::an_unreadable_data_page_refuses_the_segment") {
    second_read_fault_scope_t fault;
    wal_env_t env(base_path() / "unreadable_page");

    for (uint64_t i = 0; i < 3; ++i) {
        auto fut = env.send_insert(/*txn_id=*/200 + i, /*rows=*/10, i * 10);
        auto result = await_ready(fut);
        REQUIRE_FALSE(result.has_error());
    }
    {
        auto fut = env.send_commit(/*txn_id=*/202);
        auto result = await_ready(fut);
        REQUIRE_FALSE(result.has_error());
    }

    const auto segment = env.db_dir() / segment_name(0);
    REQUIRE(std::filesystem::file_size(segment) > PAGE_SIZE);
    {
        wal_page_reader_t reader(&env.resource_, segment);
        auto records = reader.read_all_records(services::wal::id_t{0});
        REQUIRE_FALSE(records.has_error());
        REQUIRE_FALSE(records.value().empty());
    }

    fault.target_offset = PAGE_SIZE; // the first data page
    fault.fail_from_nth = 1;
    fault.marker = segment_name(0);
    wal_page_reader_t reader(&env.resource_, segment);
    auto records = reader.read_all_records(services::wal::id_t{0});
    fault.marker.clear();

    INFO("reads that hit the first data page: " << fault.reads_at_offset);
    REQUIRE(records.has_error());
    CHECK(records.error().type == core::error_code_t::io_error);
}

// Pages are read many at a time; a read that fails must not take the readable pages it covers down with the bad one:
// past a break, every page that verifies still bounds the ids the segment holds.
TEST_CASE("wal::read::an_unreadable_page_hides_none_of_its_neighbours") {
    second_read_fault_scope_t fault;
    wal_env_t env(base_path() / "unreadable_neighbours");

    for (uint64_t i = 0; i < 60; ++i) {
        auto fut = env.send_insert(/*txn_id=*/400 + i, /*rows=*/40, i * 40);
        auto result = await_ready(fut);
        REQUIRE_FALSE(result.has_error());
    }
    {
        auto fut = env.send_commit(/*txn_id=*/459);
        auto result = await_ready(fut);
        REQUIRE_FALSE(result.has_error());
    }

    const auto segment = env.db_dir() / segment_name(0);
    size_t count = 0;
    {
        wal_page_reader_t reader(&env.resource_, segment);
        count = reader.page_count();
    }
    REQUIRE(count >= 21);

    {
        std::fstream file(segment, std::ios::in | std::ios::out | std::ios::binary);
        REQUIRE(file.is_open());
        const auto offset = static_cast<std::streamoff>(2 * PAGE_SIZE + PAGE_HEADER_SIZE + 7);
        file.seekg(offset);
        char byte = 0;
        file.read(&byte, 1);
        byte = static_cast<char>(byte ^ 0x5a);
        file.seekp(offset);
        file.write(&byte, 1);
        file.flush();
        REQUIRE(file.good());
    }

    fault.target_offset = 10 * PAGE_SIZE;
    fault.fail_from_nth = 1;
    fault.marker = segment_name(0);
    wal_page_reader_t reader(&env.resource_, segment);
    const auto scan = reader.scan_pages();
    fault.marker.clear();

    REQUIRE(scan.first_broken_page == 2);
    REQUIRE(scan.verified_pages_after_break == count - 3);
}

// Insert payload built on the fixture's own arena (see make_insert_batch above); the batch is
// unobservable after send, so the assertion is made on make_insert_batch's own output.
TEST_CASE("wal::truncate::the_insert_payload_is_built_on_the_fixture_arena") {
    const auto path = base_path() / "payload_arena";
    std::filesystem::remove_all(path);
    std::filesystem::create_directories(path);
    wal_env_t env(path);

    auto batch = env.make_insert_batch(4);
    REQUIRE(batch.size() == 1);
    REQUIRE(batch.get_allocator().resource() == &env.resource_);
    REQUIRE(batch.front().resource() == &env.resource_);
}
