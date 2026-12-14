#include "integration_fixture_path.hpp"
#include "test_config.hpp"

#include <catch2/catch_test_macros.hpp>

#include <components/table/test/fault_injection_file.hpp>
#include <services/index/manager_index.hpp>
#include <services/wal/wal_page.hpp>

#include <chrono>
#include <core/tests/wait_ready.hpp>
#include <filesystem>
#include <memory>
#include <sstream>
#include <string>
#include <thread>

// operator_commit_transaction adds commit_id to transaction_manager_t::in_flight_commits_ on its first
// hop and removes it on its last, so a co_return between them leaks it past ROLLBACK; since the set is
// private, the leak is asserted indirectly via index_deferred_deletes() and index_repopulations().
// The compaction half is proved in components/table/test/test_mvcc_operations.cpp
// ("orphaned_commit_blocks_compaction") and not repeated here, because CHECKPOINT rebuilds every
// indexed table regardless of a refused compact, so no counter at this level distinguishes the two.

namespace {

    using namespace test_helpers;

    class wal_fault_scope_t final : public services::wal::wal_file_interposer_t {
    public:
        wal_fault_scope_t() { services::wal::dev_set_wal_file_interposer(this); }
        ~wal_fault_scope_t() override { services::wal::dev_set_wal_file_interposer(nullptr); }

        wal_fault_scope_t(const wal_fault_scope_t&) = delete;
        wal_fault_scope_t& operator=(const wal_fault_scope_t&) = delete;

        std::string faulty_marker;
        otterbrix_test::fault_plan_t plan;

        std::unique_ptr<core::filesystem::file_handle_t>
        wrap(const std::filesystem::path& path, std::unique_ptr<core::filesystem::file_handle_t> inner) override {
            const auto name = path.string();
            if (inner != nullptr && !faulty_marker.empty() && name.find(faulty_marker) != std::string::npos) {
                return std::make_unique<otterbrix_test::faulty_file_handle_t>(std::move(inner), plan);
            }
            return inner;
        }
    };

    // > row_group_size (1024) so the rows under test are not all in the first row group.
    constexpr unsigned kSeedRows = 2000;

    void seed(otterbrix::wrapper_dispatcher_t* dispatcher, const std::string& table) {
        std::stringstream q;
        q << "INSERT INTO " << table << " (id, v) VALUES ";
        for (unsigned i = 0; i < kSeedRows; ++i) {
            q << "(" << i << ", " << i << ")" << (i + 1 == kSeedRows ? ";" : ", ");
        }
        auto cur = exec(dispatcher, q.str());
        REQUIRE(cur->is_success());
    }

    bool await_deferred_deletes_at(uint64_t target) {
        return test_helpers::wait_until([target] { return services::index::index_deferred_deletes() <= target; });
    }

} // namespace

// try_trigger_cleanup_if_horizon_advanced's `new_lowest > last_broadcast_horizon_` gate must
// re-fire after the discard, or the deferred-delete queue never drains again.
TEST_CASE("integration::cpp::commit_discard_horizon::an_orphaned_commit_id_stops_the_sweeps") {
    auto config = make_test_config(integration_fixture_path("test_commit_discard_horizon/sweeps"));
    config.log.level = log_t::level::off;

    wal_fault_scope_t fault;
    fault.faulty_marker = "wal_";

    test_spaces space(config);
    auto* dispatcher = space.dispatcher();

    REQUIRE(exec(dispatcher, "CREATE SCHEMA pin;")->is_success());
    REQUIRE(exec(dispatcher, "CREATE TABLE pin.t (id bigint, v bigint);")->is_success());
    seed(dispatcher, "pin.t");
    REQUIRE(exec(dispatcher, "CREATE INDEX pin_t_id ON pin.t (id);")->is_success());

    REQUIRE(exec(dispatcher, "DELETE FROM pin.t WHERE id = 1900;")->is_success());
    REQUIRE(await_deferred_deletes_at(0));

    const auto deferred_baseline = services::index::index_deferred_deletes();
    const auto repopulations_before = services::index::index_repopulations();

    auto doomed = otterbrix::session_id_t();
    REQUIRE(dispatcher->execute_sql(doomed, "BEGIN;")->is_success());
    REQUIRE(dispatcher->execute_sql(doomed, "DELETE FROM pin.t WHERE id = 1901;")->is_success());

    const auto syncs_before = fault.plan.syncs_seen;
    fault.plan.fail_syncs_from = fault.plan.syncs_seen + 1;
    auto commit_cursor = dispatcher->execute_sql(doomed, "COMMIT;");
    fault.plan.fail_syncs_from = 0;

    INFO("the COMMIT must FAIL -- that failure is the proof the run reached the early exit");
    REQUIRE(commit_cursor->is_error());
    REQUIRE(fault.plan.syncs_seen > syncs_before);

    REQUIRE(exec(dispatcher, "DELETE FROM pin.t WHERE id = 1902;")->is_success());

    INFO("the deferred index-delete queue must drain again after a discarded transaction");
    REQUIRE(await_deferred_deletes_at(deferred_baseline));

    INFO("un-pinning the horizon must not cost an index rebuild");
    CHECK(services::index::index_repopulations() == repopulations_before);
}

// The WAL marker must be the last step able to fail: the DROP-GC remap, the pg_attribute backfill,
// commit_deletes' queue entry, and both storage_publish_* calls all run after it, so none have run
// at this exit. Moving storage_publish_* above the marker would let the doomed rows carry the
// discarded id as added_at_commit_id, dragging published_horizon_ past it and silently publishing
// a transaction the engine refused.
TEST_CASE("integration::cpp::commit_discard_horizon::a_discarded_transactions_rows_never_appear") {
    auto config = make_test_config(integration_fixture_path("test_commit_discard_horizon/visibility"));
    config.log.level = log_t::level::off;

    wal_fault_scope_t fault;
    fault.faulty_marker = "wal_";

    test_spaces space(config);
    auto* dispatcher = space.dispatcher();

    REQUIRE(exec(dispatcher, "CREATE SCHEMA ghost;")->is_success());
    REQUIRE(exec(dispatcher, "CREATE TABLE ghost.t (id bigint, v bigint);")->is_success());
    REQUIRE(exec(dispatcher, "INSERT INTO ghost.t (id, v) VALUES (1, 1), (2, 2);")->is_success());

    auto doomed = otterbrix::session_id_t();
    REQUIRE(dispatcher->execute_sql(doomed, "BEGIN;")->is_success());
    REQUIRE(dispatcher->execute_sql(doomed, "INSERT INTO ghost.t (id, v) VALUES (777, 777);")->is_success());
    REQUIRE(dispatcher->execute_sql(doomed, "DELETE FROM ghost.t WHERE id = 1;")->is_success());
    fault.plan.fail_syncs_from = fault.plan.syncs_seen + 1;
    auto commit_cursor = dispatcher->execute_sql(doomed, "COMMIT;");
    fault.plan.fail_syncs_from = 0;
    REQUIRE(commit_cursor->is_error());

    REQUIRE(exec(dispatcher, "INSERT INTO ghost.t (id, v) VALUES (3, 3);")->is_success());

    INFO("the refused transaction's INSERT must never become visible");
    {
        auto cur = exec(dispatcher, "SELECT id FROM ghost.t WHERE id = 777;");
        REQUIRE(cur->is_success());
        REQUIRE(cur->size() == 0);
    }
    INFO("and its DELETE must never take effect");
    {
        auto cur = exec(dispatcher, "SELECT id FROM ghost.t WHERE id = 1;");
        REQUIRE(cur->is_success());
        REQUIRE(cur->size() == 1);
    }
}

// The ordered index stamps a transaction's entries after the WAL marker; stamped before it, a refused commit's
// delete would carry the discarded commit id, and once later commits pass that id the index hides the row from
// every reader while the table still holds it. The INSERT matters: only a table the transaction appended to got
// the early stamp.
TEST_CASE("integration::cpp::commit_discard_horizon::index") {
    auto config = make_test_config(integration_fixture_path("test_commit_discard_horizon/index"));
    config.log.level = log_t::level::off;

    wal_fault_scope_t fault;
    fault.faulty_marker = "wal_";

    test_spaces space(config);
    auto* dispatcher = space.dispatcher();

    REQUIRE(exec(dispatcher, "CREATE SCHEMA indexed;")->is_success());
    REQUIRE(exec(dispatcher, "CREATE TABLE indexed.t (id bigint, v bigint);")->is_success());
    REQUIRE(exec(dispatcher, "CREATE INDEX indexed_t_id ON indexed.t (id);")->is_success());
    REQUIRE(exec(dispatcher, "INSERT INTO indexed.t (id, v) VALUES (1, 1), (2, 2);")->is_success());

    {
        auto plan = exec(dispatcher, "EXPLAIN SELECT id FROM indexed.t WHERE id = 1;");
        REQUIRE(plan->is_success());
        std::string text;
        for (std::size_t row = 0; row < plan->size(); ++row) {
            auto cell = plan->get<std::string_view>(0, row);
            REQUIRE_FALSE(cell.has_error());
            text += std::string(cell.value());
        }
        INFO("the probe must read through the index:\n" << text);
        REQUIRE(text.find("Index Scan") != std::string::npos);
    }

    auto doomed = otterbrix::session_id_t();
    REQUIRE(dispatcher->execute_sql(doomed, "BEGIN;")->is_success());
    REQUIRE(dispatcher->execute_sql(doomed, "INSERT INTO indexed.t (id, v) VALUES (777, 777);")->is_success());
    REQUIRE(dispatcher->execute_sql(doomed, "DELETE FROM indexed.t WHERE id = 1;")->is_success());
    fault.plan.fail_syncs_from = fault.plan.syncs_seen + 1;
    auto commit_cursor = dispatcher->execute_sql(doomed, "COMMIT;");
    fault.plan.fail_syncs_from = 0;
    REQUIRE(commit_cursor->is_error());

    REQUIRE(exec(dispatcher, "INSERT INTO indexed.t (id, v) VALUES (3, 3);")->is_success());

    INFO("the refused DELETE must not take the row out of the index");
    auto cur = exec(dispatcher, "SELECT id FROM indexed.t WHERE id = 1;");
    REQUIRE(cur->is_success());
    REQUIRE(cur->size() == 1);
}

TEST_CASE("integration::cpp::commit_discard_horizon::a_refused_commit_leaves_its_rows_writable") {
    auto config = make_test_config(integration_fixture_path("test_commit_discard_horizon/writable"));
    config.log.level = log_t::level::off;

    wal_fault_scope_t fault;
    fault.faulty_marker = "wal_";

    test_spaces space(config);
    auto* dispatcher = space.dispatcher();

    REQUIRE(exec(dispatcher, "CREATE SCHEMA undone;")->is_success());
    REQUIRE(exec(dispatcher, "CREATE TABLE undone.t (id bigint, v bigint);")->is_success());
    REQUIRE(exec(dispatcher, "INSERT INTO undone.t (id, v) VALUES (1, 1), (2, 2);")->is_success());

    auto doomed = otterbrix::session_id_t();
    REQUIRE(dispatcher->execute_sql(doomed, "BEGIN;")->is_success());
    REQUIRE(dispatcher->execute_sql(doomed, "DELETE FROM undone.t WHERE id = 1;")->is_success());
    REQUIRE(dispatcher->execute_sql(doomed, "UPDATE undone.t SET v = 20 WHERE id = 2;")->is_success());
    fault.plan.fail_syncs_from = fault.plan.syncs_seen + 1;
    auto commit_cursor = dispatcher->execute_sql(doomed, "COMMIT;");
    fault.plan.fail_syncs_from = 0;
    REQUIRE(commit_cursor->is_error());

    // DELETE's reported count cannot tell: it counts the rows it matched, not the ones it stamped.
    REQUIRE(exec(dispatcher, "DELETE FROM undone.t WHERE id = 1;")->is_success());
    REQUIRE(exec(dispatcher, "UPDATE undone.t SET v = 200 WHERE id = 2;")->is_success());

    INFO("the row the refused transaction deleted is gone now, and the one it updated has one version");
    auto cur = exec(dispatcher, "SELECT id, v FROM undone.t;");
    REQUIRE(cur->is_success());
    REQUIRE(cur->size() == 1);
    const auto id = cur->get<int64_t>(0, 0);
    REQUIRE_FALSE(id.has_error());
    REQUIRE(id.value() == 2);
    const auto v = cur->get<int64_t>(1, 0);
    REQUIRE_FALSE(v.has_error());
    REQUIRE(v.value() == 200);
}
