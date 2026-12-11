#include "integration_fixture_path.hpp"
#include "test_config.hpp"

#include <catch2/catch_test_macros.hpp>

#include <components/cursor/cursor.hpp>
#include <components/physical_plan/operators/operator_checkpoint.hpp>

#include <services/index/manager_index.hpp>

#include <atomic>
#include <core/tests/wait_ready.hpp>
#include <cstdint>
#include <string>
#include <string_view>
#include <thread>

// The rebuild a CHECKPOINT owes must read the ALL-COMMITTED snapshot, not the checkpointing statement's own:
// repopulate_table clears every store before refilling it, so a row committed by a neighbour session after
// that snapshot would be invisible to the refill scan and silently dropped from the index while the table
// keeps it -- indexed lookups would answer a SUBSET, which no downstream filter can repair (same contract as
// test_index_delete_horizon). Only a compacted table is rebuilt, and compaction needs every stamp below the
// watermark, so the neighbour commits inside the round: after the compaction, before the rebuild.

namespace {
    struct repopulate_hold_gate_t final : components::operators::checkpoint_repopulate_gate_t {
        std::atomic<bool> reached{false};
        std::atomic<bool> released{false};

        bool hold() override {
            reached.store(true, std::memory_order_release);
            return !released.load(std::memory_order_acquire);
        }
    };

    struct gate_guard_t {
        repopulate_hold_gate_t gate;
        gate_guard_t() { components::operators::dev_set_checkpoint_repopulate_gate(&gate); }
        ~gate_guard_t() { components::operators::dev_set_checkpoint_repopulate_gate(nullptr); }
        gate_guard_t(const gate_guard_t&) = delete;
        gate_guard_t& operator=(const gate_guard_t&) = delete;
    };

    constexpr int64_t kRows = 2000;
    constexpr int64_t kNewId = 5000;
    constexpr int64_t kNewKey = 50000; // k = 10*id for the seed, so 50000 is outside its range

    std::string plan_text(const components::cursor::cursor_t_ptr& cur) {
        std::string out;
        for (std::size_t r = 0; r < cur->size(); ++r) {
            auto cell0 = cur->get<std::string_view>(0, r);
            REQUIRE_FALSE(cell0.has_error());
            out += std::string(cell0.value());
            out += '\n';
        }
        return out;
    }
} // namespace

TEST_CASE("integration::cpp::checkpoint_rebuild_snapshot::a_commit_after_the_statements_snapshot_stays_indexed") {
    auto config = test_create_config(integration_fixture_path("test_checkpoint_rebuild_snapshot"));
    test_clear_directory(config);
    config.log.level = log_t::level::off;
    // Far above anything this case writes, so an automatic round can't silently repair the very loss under test.
    config.wal.auto_checkpoint_threshold_bytes = 1024ull * 1024ull * 1024ull;

    test_spaces space(config);
    auto* d = space.dispatcher();
    auto exec_fresh = [&](const std::string& sql) {
        auto session = otterbrix::session_id_t();
        return d->execute_sql(session, sql);
    };

    REQUIRE(exec_fresh("CREATE SCHEMA sdb;")->is_success());
    REQUIRE(exec_fresh("CREATE TABLE sdb.t (id bigint, k bigint);")->is_success());
    REQUIRE(exec_fresh("CREATE INDEX k_idx ON sdb.t (k);")->is_success());
    for (int64_t start = 1; start <= kRows; start += 500) {
        std::string sql = "INSERT INTO sdb.t (id, k) VALUES ";
        for (int64_t i = start; i < start + 500 && i <= kRows; ++i) {
            if (i != start) {
                sql += ", ";
            }
            sql += "(" + std::to_string(i) + ", " + std::to_string(10 * i) + ")";
        }
        sql += ";";
        REQUIRE(exec_fresh(sql)->is_success());
    }

    const std::string indexed = "SELECT id FROM sdb.t WHERE k = " + std::to_string(kNewKey) + ";";
    const std::string control = "SELECT k FROM sdb.t WHERE id = " + std::to_string(kNewId) + ";";

    INFO("the indexed query must be an Index Scan, or this file tests a full scan");
    {
        auto plan = exec_fresh("EXPLAIN " + indexed);
        REQUIRE(plan->is_success());
        const auto text = plan_text(plan);
        INFO("plan for the indexed query:\n" << text);
        REQUIRE(text.find("Index Scan") != std::string::npos);
    }
    INFO("and the control must NOT be, or the control proves nothing");
    {
        auto plan = exec_fresh("EXPLAIN " + control);
        REQUIRE(plan->is_success());
        const auto text = plan_text(plan);
        INFO("plan for the control query:\n" << text);
        REQUIRE(text.find("Index Scan") == std::string::npos);
    }

    services::index::reset_index_repopulations();
    {
        // Declared after the engine: a seam outliving it keeps the hold loop spinning during teardown.
        gate_guard_t guard;
        auto checkpoint_session = otterbrix::session_id_t();
        components::cursor::cursor_t_ptr checkpoint_cursor;
        std::thread checkpointer([&] { checkpoint_cursor = d->execute_sql(checkpoint_session, "CHECKPOINT;"); });

        INFO("the round must park between its compaction and its index rebuild");
        const bool parked = test_helpers::wait_until([&] { return guard.gate.reached.load(); });

        // B commits after the checkpointing statement's snapshot was taken
        components::cursor::cursor_t_ptr insert_cursor;
        std::atomic<bool> inserted{false};
        std::thread writer([&] {
            insert_cursor = exec_fresh("INSERT INTO sdb.t (id, k) VALUES (" + std::to_string(kNewId) + ", " +
                                       std::to_string(kNewKey) + ");");
            inserted.store(true);
        });
        const bool committed_in_window = test_helpers::wait_until([&] { return inserted.load(); });
        guard.gate.released.store(true, std::memory_order_release);
        writer.join();
        checkpointer.join();

        REQUIRE(parked);
        REQUIRE(committed_in_window);
        REQUIRE(insert_cursor->is_success());
        REQUIRE(checkpoint_cursor->is_success());
    }

    INFO("NOT VACUOUS: the round must have cleared-and-refilled at least one index");
    REQUIRE(services::index::index_repopulations() > 0);

    INFO("the full scan is the truth: B's commit is real after the round");
    {
        auto cur = exec_fresh(control);
        REQUIRE(cur->is_success());
        REQUIRE(cur->size() == 1);
        auto cell2 = cur->get<int64_t>(0, 0);
        REQUIRE_FALSE(cell2.has_error());
        CHECK(cell2.value() == kNewKey);
    }

    INFO("the indexed route must still be an Index Scan after the round");
    {
        auto plan = exec_fresh("EXPLAIN " + indexed);
        REQUIRE(plan->is_success());
        const auto text = plan_text(plan);
        INFO("plan for the indexed query:\n" << text);
        REQUIRE(text.find("Index Scan") != std::string::npos);
    }

    INFO("and the index must agree with the full scan");
    {
        auto cur = exec_fresh(indexed);
        REQUIRE(cur->is_success());
        REQUIRE(cur->size() == 1);
        auto cell3 = cur->get<int64_t>(0, 0);
        REQUIRE_FALSE(cell3.has_error());
        CHECK(cell3.value() == kNewId);
    }
}
