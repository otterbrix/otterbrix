#include "integration_fixture_path.hpp"
#include "test_config.hpp"

#include <catch2/catch_test_macros.hpp>

#include <services/wal/wal_page.hpp>

#include <cstddef>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>

// The open returns before the user tables have replayed their WAL; a replay failing after it refuses every statement.
// A crash is a copy of the live directory, taken while the engine is up.

namespace {
    constexpr int kRows = 37;

    void copy_dir_as_crash(const std::filesystem::path& from, const std::filesystem::path& to) {
        std::filesystem::remove_all(to);
        std::filesystem::create_directories(to.parent_path());
        std::filesystem::copy(from, to, std::filesystem::copy_options::recursive);
    }

    // Tables a and b with kRows rows each, every one of them only in the WAL.
    std::filesystem::path seed_and_crash(const std::string& leaf) {
        const auto orig = integration_fixture_path("test_recovery_hold/" + leaf + "/orig");
        const auto crash = integration_fixture_path("test_recovery_hold/" + leaf + "/crash");
        auto config = test_helpers::make_test_config(orig);
        config.log.level = log_t::level::off;
        test_spaces space(config);
        auto* dispatcher = space.dispatcher();
        REQUIRE(test_helpers::ok(dispatcher, "CREATE SCHEMA r;"));
        for (const char* table : {"a", "b"}) {
            REQUIRE(test_helpers::ok(dispatcher, std::string("CREATE TABLE r.") + table + " (id BIGINT);"));
        }
        REQUIRE(test_helpers::ok(dispatcher, "CHECKPOINT;"));
        for (const char* table : {"a", "b"}) {
            for (int row = 1; row <= kRows; ++row) {
                REQUIRE(test_helpers::ok(dispatcher,
                                         std::string("INSERT INTO r.") + table + " (id) VALUES (" +
                                             std::to_string(row) + ");"));
            }
        }
        copy_dir_as_crash(config.main_path, crash);
        return crash;
    }

    // Opens the directory as it is: make_test_config would clear it.
    configuration::config crash_config(const std::filesystem::path& crash) {
        auto config = test_create_config(crash);
        config.log.level = log_t::level::off;
        return config;
    }

    // -1: the scan was refused.
    std::int64_t rows_of(otterbrix::wrapper_dispatcher_t* dispatcher, const std::string& table) {
        auto cursor = test_helpers::exec(dispatcher, "SELECT id FROM r." + table + ";");
        return cursor->is_success() ? static_cast<std::int64_t>(cursor->size()) : -1;
    }

    // Refuses every WAL segment open made off the thread that installed it: the startup's own reads run on the opening
    // thread, a replay's on an executor.
    class open_refusal_t final : public services::wal::wal_file_interposer_t {
    public:
        open_refusal_t()
            : owner_(std::this_thread::get_id()) {
            services::wal::dev_set_wal_file_interposer(this);
        }
        ~open_refusal_t() override { services::wal::dev_set_wal_file_interposer(nullptr); }
        open_refusal_t(const open_refusal_t&) = delete;
        open_refusal_t& operator=(const open_refusal_t&) = delete;

        std::unique_ptr<core::filesystem::file_handle_t>
        wrap(const std::filesystem::path&, std::unique_ptr<core::filesystem::file_handle_t> inner) override {
            return std::this_thread::get_id() == owner_ ? std::move(inner) : nullptr;
        }

    private:
        const std::thread::id owner_;
    };
} // namespace

TEST_CASE("integration::cpp::recovery_hold::a_failed_replay_refuses_every_statement") {
    const auto crash = seed_and_crash("refused");
    {
        open_refusal_t refusal;
        test_spaces space(crash_config(crash));
        auto* dispatcher = space.dispatcher();
        INFO("a table's statement, and one naming no table, are both refused");
        CHECK(rows_of(dispatcher, "a") == -1);
        CHECK_FALSE(test_helpers::ok(dispatcher, "SELECT 1;"));
    }
    INFO("the shutdown skipped its checkpoint: the next start replays the whole journal");
    test_spaces space(crash_config(crash));
    CHECK(rows_of(space.dispatcher(), "a") == kRows);
    CHECK(rows_of(space.dispatcher(), "b") == kRows);
}
