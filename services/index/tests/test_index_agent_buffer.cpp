// clang-format off
// <actor-zeta/spawn.hpp> requires std::unique_ptr, but does not include it itself
#include <memory>
#include <memory_resource>
#include <actor-zeta/spawn.hpp>
// clang-format on

#include <catch2/catch_test_macros.hpp>

#include <components/expressions/compare_expression.hpp>
#include <components/log/log.hpp>
#include <components/session/session.hpp>
#include <components/table/row_version_manager.hpp>
#include <components/vector/vector_builders.hpp>
#include <core/executor.hpp>
#include <core/pmr.hpp>
#include <core/result_wrapper.hpp>
#include <core/tests/skip_under_root.hpp>

#include <services/index/bitcask_index_agent.hpp>
#include <services/index/btree_index_agent.hpp>
#include <services/index/index_agent_contract.hpp>

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <string>
#include <set>
#include <utility>
#include <vector>

#include "index_fixture_path.hpp"
#include <components/log/test/test_log.hpp>

using components::expressions::compare_type;
using components::session::session_id_t;
using components::table::TRANSACTION_ID_START;
using components::vector::make_scalar;
using services::index::bitcask_index_agent_t;
using services::index::btree_index_agent_t;
using services::index::index_agent_contract;

namespace {

    // Kept far from txn_id: reusing one number for both let a COMMIT marker from an earlier
    // incarnation vouch for a later frame under a recycled txn id (bitcask_index_disk.cpp). Below
    // TRANSACTION_ID_START, or a stamp reads as a pending transaction's.
    constexpr std::uint64_t commit_id_of(std::uint64_t txn_id) { return txn_id - TRANSACTION_ID_START + 500000; }

    // Reads every committed row
    components::table::transaction_data txn_of(uint64_t txn_id, uint64_t sub_id = 0, uint64_t command_id = 0) {
        components::table::transaction_data txn{txn_id, 0};
        txn.sub_id = sub_id;
        txn.command_id = command_id;
        return txn;
    }

    constexpr components::catalog::oid_t kTableOid{17300};
    constexpr components::catalog::oid_t kIndexOid{17301};

    std::filesystem::path fresh_index_root(const char* name) {
        const std::filesystem::path path{services::index::tests::index_fixture_path(name)};
        std::filesystem::remove_all(path);
        std::filesystem::create_directories(path / std::to_string(static_cast<unsigned>(kTableOid)) /
                                            std::to_string(static_cast<unsigned>(kIndexOid)));
        return path;
    }

    // TEST EXCLUSIVE, to simplify null setting
    constexpr int64_t kNullKey = std::numeric_limits<int64_t>::min();

    services::index::key_batch_t entries(std::pmr::memory_resource* resource,
                                         std::initializer_list<std::pair<int64_t, int64_t>> rows) {
        services::index::key_batch_t values(resource);
        if (rows.size() == 0) {
            return values;
        }
        components::vector::vector_t keys(resource, components::types::logical_type::BIGINT, rows.size());
        size_t row = 0;
        for (const auto& [key, row_id] : rows) {
            if (key == kNullKey) {
                keys.set_null(row, true);
            } else {
                keys.data<int64_t>()[row] = key;
            }
            ++row;
            values.ids.push_back(row_id);
        }
        values.keys.emplace_back(std::move(keys), rows.size());
        return values;
    }

    // Every handler under test is a straight-line coroutine with no cross-actor await,
    // so one resume finishes it.
    template<auto Handler, typename Agent, typename... Args>
    auto ask(Agent& agent, Args&&... args) {
        auto [needs_sched, future] =
            actor_zeta::otterbrix::send<Handler>(agent->address(), std::forward<Args>(args)...);
        auto info = agent->resume(1);
        REQUIRE(info.result == actor_zeta::scheduler::resume_result::awaiting);
        REQUIRE(future.is_ready());
        return std::move(future).take_ready();
    }

    // The engine's order: commit_inserts before the WAL commit marker, commit_deletes after it.
    template<typename Agent>
    void commit_writes(Agent& agent, session_id_t session, uint64_t txn_id, uint64_t commit_id) {
        REQUIRE_FALSE(ask<&index_agent_contract::commit_inserts>(agent, session, txn_id, commit_id).contains_error());
        REQUIRE_FALSE(ask<&index_agent_contract::commit_deletes>(agent, session, txn_id, commit_id).contains_error());
    }

    std::vector<int64_t> sorted(std::pmr::vector<int64_t> rows) {
        std::vector<int64_t> out(rows.begin(), rows.end());
        std::sort(out.begin(), out.end());
        return out;
    }

    // Restores the previous value rather than unsetting blindly, so a case can't leak an
    // arming into the rest of the run.
    struct env_var_guard_t {
        std::string name;
        bool had_value{false};
        std::string prev;

        env_var_guard_t(std::string env_name, const std::string& value)
            : name(std::move(env_name)) {
            if (const char* current = std::getenv(name.c_str()); current != nullptr) {
                had_value = true;
                prev = current;
            }
            setenv(name.c_str(), value.c_str(), 1);
        }

        ~env_var_guard_t() {
            if (had_value) {
                setenv(name.c_str(), prev.c_str(), 1);
            } else {
                unsetenv(name.c_str());
            }
        }

        env_var_guard_t(const env_var_guard_t&) = delete;
        env_var_guard_t& operator=(const env_var_guard_t&) = delete;
    };

} // namespace

// --- Transactions, over the ORDERED family -----------------------------------------

TEST_CASE("services::index::btree_index_agent_t transaction visibility") {
    auto resource = core::pmr::otterbrix_resource();
    auto log = make_test_log();
    const auto path = fresh_index_root("otterbrix_test_index_agent_buffer_btree");

    auto agent_result = btree_index_agent_t::create(&resource,
                                                    path,
                                                    kTableOid,
                                                    kIndexOid,
                                                    /*flush_threshold=*/1000,
                                                    std::numeric_limits<uint64_t>::max(),
                                                    log);
    REQUIRE_FALSE(agent_result.has_error());
    auto agent = std::move(agent_result.value());

    const auto session = session_id_t::generate_uid();
    const uint64_t txn1 = TRANSACTION_ID_START + 1;
    const uint64_t txn2 = TRANSACTION_ID_START + 2;
    const auto val42 = make_scalar(&resource, int64_t{42});

    auto read_as = [&](const components::table::transaction_data& reader) {
        auto answer = ask<&index_agent_contract::read_rows>(agent, session, compare_type::eq, val42, reader);
        REQUIRE_FALSE(answer.has_error());
        return sorted(std::move(answer.value()));
    };
    auto read = [&](uint64_t txn_id, compare_type compare) {
        auto answer = ask<&index_agent_contract::read_rows>(agent, session, compare, val42, txn_of(txn_id));
        REQUIRE_FALSE(answer.has_error());
        return sorted(std::move(answer.value()));
    };
    auto stage_inserts = [&](const components::table::transaction_data& txn, int64_t row_id) {
        REQUIRE_FALSE(ask<&index_agent_contract::stage_inserts>(agent, session, txn, entries(&resource, {{42, row_id}}))
                          .contains_error());
    };
    auto stage_deletes = [&](const components::table::transaction_data& txn, int64_t row_id) {
        REQUIRE_FALSE(ask<&index_agent_contract::stage_deletes>(agent, session, txn, entries(&resource, {{42, row_id}}))
                          .contains_error());
    };
    auto commit = [&](uint64_t txn_id) { commit_writes(agent, session, txn_id, commit_id_of(txn_id)); };
    auto revert_from = [&](uint64_t txn_id, components::table::revert_from_t from) {
        REQUIRE_FALSE(ask<&index_agent_contract::revert_inserts>(agent, session, txn_id, from).contains_error());
    };
    auto rollback_to = [&](uint64_t txn_id, uint64_t from_sub_id) {
        revert_from(txn_id, components::table::revert_from_t{from_sub_id, 0});
    };

    SECTION("a transaction sees its own staged insert, and nobody else does") {
        REQUIRE_FALSE(
            ask<&index_agent_contract::stage_inserts>(agent, session, txn_of(txn1), entries(&resource, {{42, 0}}))
                .contains_error());
        CHECK(read(txn1, compare_type::eq) == std::vector<int64_t>{0});
        CHECK(read(txn2, compare_type::eq).empty());
    }

    SECTION("a commit makes the insert visible to everyone") {
        REQUIRE_FALSE(
            ask<&index_agent_contract::stage_inserts>(agent, session, txn_of(txn1), entries(&resource, {{42, 0}}))
                .contains_error());
        commit(txn1);
        CHECK(read(txn2, compare_type::eq) == std::vector<int64_t>{0});
        CHECK(read(0, compare_type::eq) == std::vector<int64_t>{0});
    }

    SECTION("a rollback hides the insert from everyone") {
        REQUIRE_FALSE(
            ask<&index_agent_contract::stage_inserts>(agent, session, txn_of(txn1), entries(&resource, {{42, 0}}))
                .contains_error());
        REQUIRE(read(txn1, compare_type::eq).size() == 1);
        REQUIRE_FALSE(
            ask<&index_agent_contract::revert_inserts>(agent, session, txn1, components::table::revert_from_t{})
                .contains_error());
        CHECK(read(txn1, compare_type::eq).empty());
        CHECK(read(txn2, compare_type::eq).empty());
    }

    SECTION("a staged delete hides a committed row from the transaction that staged it") {
        REQUIRE_FALSE(
            ask<&index_agent_contract::stage_inserts>(agent, session, txn_of(txn1), entries(&resource, {{42, 7}}))
                .contains_error());
        commit(txn1);
        REQUIRE(read(txn2, compare_type::eq) == std::vector<int64_t>{7});

        REQUIRE_FALSE(
            ask<&index_agent_contract::stage_deletes>(agent, session, txn_of(txn2), entries(&resource, {{42, 7}}))
                .contains_error());
        INFO("the deleting transaction must stop seeing the row");
        CHECK(read(txn2, compare_type::eq).empty());
        INFO("and everyone else must still see it, because the delete is not committed");
        CHECK(read(TRANSACTION_ID_START + 3, compare_type::eq) == std::vector<int64_t>{7});

        REQUIRE_FALSE(
            ask<&index_agent_contract::commit_deletes>(agent, session, txn2, commit_id_of(txn2)).contains_error());
        CHECK(read(TRANSACTION_ID_START + 3, compare_type::eq).empty());
    }

    SECTION("a row inserted AND deleted by one transaction ends up absent") {
        REQUIRE_FALSE(
            ask<&index_agent_contract::stage_inserts>(agent, session, txn_of(txn1), entries(&resource, {{42, 5}}))
                .contains_error());
        REQUIRE_FALSE(
            ask<&index_agent_contract::stage_deletes>(agent, session, txn_of(txn1), entries(&resource, {{42, 5}}))
                .contains_error());
        CHECK(read(txn1, compare_type::eq).empty());
    }

    SECTION("clear() keeps other transactions' pending writes") {
        REQUIRE_FALSE(
            ask<&index_agent_contract::stage_inserts>(agent, session, txn_of(txn1), entries(&resource, {{42, 1}}))
                .contains_error());
        commit(txn1);
        REQUIRE_FALSE(
            ask<&index_agent_contract::stage_inserts>(agent, session, txn_of(txn2), entries(&resource, {{42, 2}}))
                .contains_error());
        REQUIRE(read(txn2, compare_type::eq).size() == 2);

        REQUIRE_FALSE(ask<&index_agent_contract::clear>(agent, session).contains_error());

        INFO("the committed row must not survive the clear");
        CHECK(read(txn1, compare_type::eq).empty());

        // Dropping txn2's pending insert would let its later commit report success over a missing entry -- a
        // short answer, worse than a superset. Owner's decision, 2026-09-05; see test_index_agent_rebuild_clear.cpp.
        INFO("a live writer's staged keys are its own and must outlive a rebuild's clear");
        auto own = read(txn2, compare_type::eq);
        REQUIRE(own.size() == 1);
        CHECK(own.front() == 2);
    }

    SECTION("an own insert deleted by its transaction stays absent after the commit") {
        stage_inserts(txn_of(txn1), 5);
        stage_inserts(txn_of(txn1), 6);
        stage_deletes(txn_of(txn1), 5);
        commit(txn1);
        CHECK(read(txn2, compare_type::eq) == std::vector<int64_t>{6});
    }

    SECTION("ROLLBACK TO undoes the writes from the savepoint on") {
        stage_inserts(txn_of(txn2), 7);
        commit(txn2);

        stage_inserts(txn_of(txn1, 1), 1);
        stage_inserts(txn_of(txn1, 2), 2);
        stage_deletes(txn_of(txn1, 2), 7);
        REQUIRE(read(txn1, compare_type::eq) == std::vector<int64_t>{1, 2});

        rollback_to(txn1, 2);
        CHECK(read(txn1, compare_type::eq) == std::vector<int64_t>{1, 7});

        commit(txn1);
        CHECK(read(TRANSACTION_ID_START + 3, compare_type::eq) == std::vector<int64_t>{1, 7});
    }

    SECTION("ROLLBACK TO gives back an own insert its savepoint's delete took") {
        stage_inserts(txn_of(txn1, 1), 5);
        stage_deletes(txn_of(txn1, 2), 5);
        REQUIRE(read(txn1, compare_type::eq).empty());

        rollback_to(txn1, 2);
        CHECK(read(txn1, compare_type::eq) == std::vector<int64_t>{5});

        commit(txn1);
        CHECK(read(txn2, compare_type::eq) == std::vector<int64_t>{5});
    }

    SECTION("a statement's undo leaves the earlier statements of its sub-transaction") {
        stage_inserts(txn_of(txn2), 7);
        stage_inserts(txn_of(txn2), 8);
        commit(txn2);

        stage_inserts(txn_of(txn1, 0, 1), 1);
        stage_deletes(txn_of(txn1, 0, 2), 7);
        stage_inserts(txn_of(txn1, 0, 3), 2);
        stage_deletes(txn_of(txn1, 0, 3), 8);
        REQUIRE(read(txn1, compare_type::eq) == std::vector<int64_t>{1, 2});

        revert_from(txn1, components::table::revert_from_t{0, 3});
        CHECK(read(txn1, compare_type::eq) == std::vector<int64_t>{1, 8});

        commit(txn1);
        CHECK(read(TRANSACTION_ID_START + 3, compare_type::eq) == std::vector<int64_t>{1, 8});
    }

    SECTION("a portal reads its transaction's writes as of its DECLARE") {
        stage_inserts(txn_of(txn2), 7);
        commit(txn2);
        stage_inserts(txn_of(txn1, 0, 1), 1);
        stage_deletes(txn_of(txn1, 0, 2), 7);

        auto portal = txn_of(txn1);
        portal.sees_commands_before = 1;
        CHECK(read_as(portal) == std::vector<int64_t>{7});
        portal.sees_commands_before = 2;
        CHECK(read_as(portal) == std::vector<int64_t>{1, 7});
        portal.sees_commands_before = 3;
        CHECK(read_as(portal) == std::vector<int64_t>{1});
    }

    SECTION("a snapshot taken before the commit does not see it") {
        stage_inserts(txn_of(txn1), 3);
        commit(txn1);

        auto before = txn_of(txn2);
        before.snapshot_horizon = commit_id_of(txn1) - 1;
        CHECK(read_as(before).empty());
        auto in_flight = txn_of(txn2);
        in_flight.in_flight_snapshot.push_back(commit_id_of(txn1));
        CHECK(read_as(in_flight).empty());
        CHECK(read(txn2, compare_type::eq) == std::vector<int64_t>{3});
    }

    SECTION("VACUUM leaves an open transaction's writes") {
        const uint64_t txn3 = TRANSACTION_ID_START + 3;
        const uint64_t onlooker = TRANSACTION_ID_START + 4;
        stage_inserts(txn_of(txn1), 1);
        stage_inserts(txn_of(txn1), 2);
        commit(txn1);
        stage_deletes(txn_of(txn2), 1);
        stage_inserts(txn_of(txn2), 3);
        stage_inserts(txn_of(txn3), 4);
        rollback_to(txn3, 0);

        REQUIRE_FALSE(ask<&index_agent_contract::sweep_versions>(agent, session, commit_id_of(txn1)).contains_error());

        CHECK(read(txn2, compare_type::eq) == std::vector<int64_t>{2, 3});
        CHECK(read(onlooker, compare_type::eq) == std::vector<int64_t>{1, 2});
        commit(txn2);
        CHECK(read(onlooker, compare_type::eq) == std::vector<int64_t>{2, 3});
    }

    std::filesystem::remove_all(path);
}

// Ordered agents answer all six predicates over staged rows, not just equality --
// a merge that only knew equality would drop a transaction's own write from a range query.
TEST_CASE("services::index::btree_index_agent_t answers every predicate over staged rows") {
    auto resource = core::pmr::otterbrix_resource();
    auto log = make_test_log();
    const auto path = fresh_index_root("otterbrix_test_index_agent_buffer_btree_predicates");

    auto agent_result = btree_index_agent_t::create(&resource,
                                                    path,
                                                    kTableOid,
                                                    kIndexOid,
                                                    /*flush_threshold=*/1000,
                                                    std::numeric_limits<uint64_t>::max(),
                                                    log);
    REQUIRE_FALSE(agent_result.has_error());
    auto agent = std::move(agent_result.value());

    const auto session = session_id_t::generate_uid();
    const uint64_t txn = TRANSACTION_ID_START + 11;
    REQUIRE_FALSE(ask<&index_agent_contract::stage_inserts>(agent,
                                                            session,
                                                            txn_of(txn),
                                                            entries(&resource, {{3, 30}, {5, 50}, {7, 70}}))
                      .contains_error());

    auto probe = [&](compare_type compare, int64_t key) {
        auto answer =
            ask<&index_agent_contract::read_rows>(agent, session, compare, make_scalar(&resource, key), txn_of(txn));
        REQUIRE_FALSE(answer.has_error());
        return sorted(std::move(answer.value()));
    };

    CHECK(probe(compare_type::eq, 5) == std::vector<int64_t>{50});
    CHECK(probe(compare_type::ne, 5) == std::vector<int64_t>{30, 70});
    CHECK(probe(compare_type::lt, 5) == std::vector<int64_t>{30});
    CHECK(probe(compare_type::lte, 5) == std::vector<int64_t>{30, 50});
    CHECK(probe(compare_type::gt, 5) == std::vector<int64_t>{70});
    CHECK(probe(compare_type::gte, 5) == std::vector<int64_t>{50, 70});

    std::filesystem::remove_all(path);
}

// --- The txn buffer, over the HASHED family ---------------------------------------

TEST_CASE("services::index::bitcask_index_agent_t buffers a transaction's own writes") {
    auto resource = core::pmr::otterbrix_resource();
    auto log = make_test_log();
    const auto path = fresh_index_root("otterbrix_test_index_agent_buffer_bitcask");

    auto agent_result = bitcask_index_agent_t::create(&resource,
                                                      path,
                                                      kTableOid,
                                                      kIndexOid,
                                                      /*flush_threshold=*/1000,
                                                      /*segment_record_limit=*/100,
                                                      log,
                                                      std::pmr::set<std::uint64_t>(&resource));
    REQUIRE_FALSE(agent_result.has_error());
    auto agent = std::move(agent_result.value());

    const auto session = session_id_t::generate_uid();
    const uint64_t txn1 = TRANSACTION_ID_START + 1;
    const uint64_t txn2 = TRANSACTION_ID_START + 2;

    auto read = [&](uint64_t txn_id, const components::vector::vector_t& key) {
        auto answer = ask<&index_agent_contract::read_rows>(agent, session, compare_type::eq, key, txn_of(txn_id));
        REQUIRE_FALSE(answer.has_error());
        return sorted(std::move(answer.value()));
    };

    SECTION("own staged insert, then commit, then a staged delete") {
        const auto val42 = make_scalar(&resource, int64_t{42});
        REQUIRE_FALSE(
            ask<&index_agent_contract::stage_inserts>(agent, session, txn_of(txn1), entries(&resource, {{42, 7}}))
                .contains_error());
        CHECK(read(txn1, val42) == std::vector<int64_t>{7});
        CHECK(read(txn2, val42).empty());

        REQUIRE_FALSE(
            ask<&index_agent_contract::commit_inserts>(agent, session, txn1, commit_id_of(txn1)).contains_error());
        CHECK(read(txn2, val42) == std::vector<int64_t>{7});

        REQUIRE_FALSE(
            ask<&index_agent_contract::stage_deletes>(agent, session, txn_of(txn2), entries(&resource, {{42, 7}}))
                .contains_error());
        CHECK(read(txn2, val42).empty());
        CHECK(read(TRANSACTION_ID_START + 3, val42) == std::vector<int64_t>{7});

        REQUIRE_FALSE(
            ask<&index_agent_contract::commit_deletes>(agent, session, txn2, commit_id_of(txn2)).contains_error());
        CHECK(read(TRANSACTION_ID_START + 3, val42).empty());
    }

    SECTION("aborting erases the bucket") {
        const auto val77 = make_scalar(&resource, int64_t{77});
        REQUIRE_FALSE(
            ask<&index_agent_contract::stage_inserts>(agent, session, txn_of(txn1), entries(&resource, {{77, 9}}))
                .contains_error());
        REQUIRE(read(txn1, val77).size() == 1);
        REQUIRE_FALSE(
            ask<&index_agent_contract::revert_inserts>(agent, session, txn1, components::table::revert_from_t{})
                .contains_error());
        CHECK(read(txn1, val77).empty());
    }

    SECTION("a statement's undo drops the staged deletes, earlier statements' too") {
        const auto val42 = make_scalar(&resource, int64_t{42});
        REQUIRE_FALSE(
            ask<&index_agent_contract::stage_inserts>(agent, session, txn_of(txn1), entries(&resource, {{42, 7}}))
                .contains_error());
        REQUIRE_FALSE(
            ask<&index_agent_contract::commit_inserts>(agent, session, txn1, commit_id_of(txn1)).contains_error());

        REQUIRE_FALSE(
            ask<&index_agent_contract::stage_deletes>(agent, session, txn_of(txn2, 0, 1), entries(&resource, {{42, 7}}))
                .contains_error());
        REQUIRE_FALSE(
            ask<&index_agent_contract::revert_deletes>(agent, session, txn2, components::table::revert_from_t{0, 2})
                .contains_error());
        REQUIRE_FALSE(
            ask<&index_agent_contract::commit_deletes>(agent, session, txn2, commit_id_of(txn2)).contains_error());
        CHECK(read(TRANSACTION_ID_START + 3, val42) == std::vector<int64_t>{7});
    }

    std::filesystem::remove_all(path);
}

// manager_index_t routes on these statics; a family that stopped declaring them would take
// a range predicate all the way down to a store with no ordering to answer it.
TEST_CASE("services::index::each agent family states its backend and its ordering") {
    STATIC_REQUIRE(btree_index_agent_t::index_type_v == components::logical_plan::index_type::single);
    STATIC_REQUIRE(btree_index_agent_t::supports_ordered_probe_v);
    STATIC_REQUIRE(bitcask_index_agent_t::index_type_v == components::logical_plan::index_type::hashed);
    STATIC_REQUIRE_FALSE(bitcask_index_agent_t::supports_ordered_probe_v);
}

template<typename Agent>
void null_keys_answer_only_the_null_tests(Agent& agent, std::pmr::memory_resource* resource) {
    const auto session = session_id_t::generate_uid();
    const uint64_t writer = TRANSACTION_ID_START + 21;
    const uint64_t onlooker = TRANSACTION_ID_START + 22;

    // The null tests take a dummy key, exactly as transform_null_test hands one over.
    const auto dummy = [&] {
        return components::vector::make_null(
            resource,
            components::types::complex_logical_type{components::types::logical_type::NA});
    };
    const auto read = [&](compare_type compare, const components::vector::vector_t& key, uint64_t txn_id) {
        auto answer = ask<&index_agent_contract::read_rows>(agent, session, compare, key, txn_of(txn_id));
        REQUIRE_FALSE(answer.has_error());
        return sorted(std::move(answer.value()));
    };

    // Rows 2 and 4 hold NULL; rows 1 and 3 hold keys.
    REQUIRE_FALSE(
        ask<&index_agent_contract::stage_inserts>(agent,
                                                  session,
                                                  txn_of(writer),
                                                  entries(resource, {{9, 1}, {kNullKey, 2}, {21, 3}, {kNullKey, 4}}))
            .contains_error());

    SECTION("a staged NULL row answers the null tests inside the transaction that staged it") {
        CHECK(read(compare_type::is_null, dummy(), writer) == std::vector<int64_t>{2, 4});
        CHECK(read(compare_type::is_not_null, dummy(), writer) == std::vector<int64_t>{1, 3});
        CHECK(read(compare_type::is_null, dummy(), onlooker).empty());
        CHECK(read(compare_type::is_not_null, dummy(), onlooker).empty());
    }

    SECTION("committed NULL rows answer the null tests, and no value comparison answers them") {
        commit_writes(agent, session, writer, commit_id_of(writer));

        CHECK(read(compare_type::is_null, dummy(), onlooker) == std::vector<int64_t>{2, 4});
        CHECK(read(compare_type::is_not_null, dummy(), onlooker) == std::vector<int64_t>{1, 3});
        CHECK(read(compare_type::eq, make_scalar(resource, int64_t{9}), onlooker) == std::vector<int64_t>{1});
    }

    SECTION("deleting a NULL row takes it out of the null test's answer and leaves the other one") {
        commit_writes(agent, session, writer, commit_id_of(writer));

        const uint64_t deleter = TRANSACTION_ID_START + 23;
        REQUIRE_FALSE(ask<&index_agent_contract::stage_deletes>(agent,
                                                                session,
                                                                txn_of(deleter),
                                                                entries(resource, {{kNullKey, 2}}))
                          .contains_error());
        CHECK(read(compare_type::is_null, dummy(), deleter) == std::vector<int64_t>{4});
        CHECK(read(compare_type::is_null, dummy(), onlooker) == std::vector<int64_t>{2, 4});

        REQUIRE_FALSE(ask<&index_agent_contract::commit_deletes>(agent, session, deleter, commit_id_of(deleter))
                          .contains_error());
        CHECK(read(compare_type::is_null, dummy(), onlooker) == std::vector<int64_t>{4});
        CHECK(read(compare_type::is_not_null, dummy(), onlooker) == std::vector<int64_t>{1, 3});
    }
}

TEST_CASE("services::index::btree_index_agent_t answers the null tests over NULL keys") {
    auto resource = core::pmr::otterbrix_resource();
    auto log = make_test_log();
    const auto path = fresh_index_root("otterbrix_test_index_agent_buffer_null_key_btree");

    auto agent_result = btree_index_agent_t::create(&resource,
                                                    path,
                                                    kTableOid,
                                                    kIndexOid,
                                                    /*flush_threshold=*/1000,
                                                    std::numeric_limits<uint64_t>::max(),
                                                    log);
    REQUIRE_FALSE(agent_result.has_error());
    auto agent = std::move(agent_result.value());

    null_keys_answer_only_the_null_tests(agent, &resource);

    std::filesystem::remove_all(path);
}

TEST_CASE("services::index::bitcask_index_agent_t answers the null tests over NULL keys") {
    auto resource = core::pmr::otterbrix_resource();
    auto log = make_test_log();
    const auto path = fresh_index_root("otterbrix_test_index_agent_buffer_null_key_bitcask");

    auto agent_result = bitcask_index_agent_t::create(&resource,
                                                      path,
                                                      kTableOid,
                                                      kIndexOid,
                                                      /*flush_threshold=*/1000,
                                                      /*segment_record_limit=*/100,
                                                      log,
                                                      std::pmr::set<std::uint64_t>(&resource));
    REQUIRE_FALSE(agent_result.has_error());
    auto agent = std::move(agent_result.value());

    null_keys_answer_only_the_null_tests(agent, &resource);

    std::filesystem::remove_all(path);
}

// PostgreSQL 18 (hashsearch.c, nbtpreprocesskeys.c): a NULL constant in a value qual cannot match any item.
template<typename Agent>
void a_null_key_matches_no_value_comparison(Agent& agent, std::pmr::memory_resource* resource) {
    const auto session = session_id_t::generate_uid();
    const uint64_t writer = TRANSACTION_ID_START + 31;
    const uint64_t onlooker = TRANSACTION_ID_START + 32;

    std::vector<compare_type> compares{compare_type::eq};
    if constexpr (Agent::element_type::supports_ordered_probe_v) {
        compares = {compare_type::eq,
                    compare_type::ne,
                    compare_type::lt,
                    compare_type::lte,
                    compare_type::gt,
                    compare_type::gte};
    }
    // Both spellings of NULL: the parameter bound to a typed NULL, and the untyped NULL literal.
    const auto expect_nothing = [&](uint64_t txn_id) {
        for (const auto& null_type : {components::types::complex_logical_type{components::types::logical_type::BIGINT},
                                      components::types::complex_logical_type{components::types::logical_type::NA}}) {
            for (const auto compare : compares) {
                INFO("compare " << static_cast<int>(compare) << ", NULL key typed "
                                << static_cast<int>(null_type.type()));
                auto answer = ask<&index_agent_contract::read_rows>(agent,
                                                                    session,
                                                                    compare,
                                                                    components::vector::make_null(resource, null_type),
                                                                    txn_of(txn_id));
                REQUIRE_FALSE(answer.has_error());
                CHECK(answer.value().empty());
            }
        }
    };

    REQUIRE_FALSE(
        ask<&index_agent_contract::stage_inserts>(agent,
                                                  session,
                                                  txn_of(writer),
                                                  entries(resource, {{9, 1}, {kNullKey, 2}, {21, 3}, {kNullKey, 4}}))
            .contains_error());

    SECTION("staged NULL rows") { expect_nothing(writer); }

    SECTION("committed NULL rows") {
        commit_writes(agent, session, writer, commit_id_of(writer));
        expect_nothing(onlooker);
    }
}

TEST_CASE("services::index::btree_index_agent_t matches no row to a NULL key in a value comparison") {
    auto resource = core::pmr::otterbrix_resource();
    auto log = make_test_log();
    const auto path = fresh_index_root("otterbrix_test_index_agent_buffer_null_probe_btree");

    auto agent_result = btree_index_agent_t::create(&resource,
                                                    path,
                                                    kTableOid,
                                                    kIndexOid,
                                                    /*flush_threshold=*/1000,
                                                    std::numeric_limits<uint64_t>::max(),
                                                    log);
    REQUIRE_FALSE(agent_result.has_error());
    auto agent = std::move(agent_result.value());

    a_null_key_matches_no_value_comparison(agent, &resource);

    std::filesystem::remove_all(path);
}

TEST_CASE("services::index::bitcask_index_agent_t matches no row to a NULL key in a value comparison") {
    auto resource = core::pmr::otterbrix_resource();
    auto log = make_test_log();
    const auto path = fresh_index_root("otterbrix_test_index_agent_buffer_null_probe_bitcask");

    auto agent_result = bitcask_index_agent_t::create(&resource,
                                                      path,
                                                      kTableOid,
                                                      kIndexOid,
                                                      /*flush_threshold=*/1000,
                                                      /*segment_record_limit=*/100,
                                                      log,
                                                      std::pmr::set<std::uint64_t>(&resource));
    REQUIRE_FALSE(agent_result.has_error());
    auto agent = std::move(agent_result.value());

    a_null_key_matches_no_value_comparison(agent, &resource);

    std::filesystem::remove_all(path);
}

TEST_CASE("services::index::a NULL key is indexed properly") {
    auto resource = core::pmr::otterbrix_resource();
    auto log = make_test_log();
    const auto path = fresh_index_root("otterbrix_test_index_agent_buffer_null_key_ranges");

    auto agent_result = btree_index_agent_t::create(&resource,
                                                    path,
                                                    kTableOid,
                                                    kIndexOid,
                                                    /*flush_threshold=*/1000,
                                                    std::numeric_limits<uint64_t>::max(),
                                                    log);
    REQUIRE_FALSE(agent_result.has_error());
    auto agent = std::move(agent_result.value());

    const auto session = session_id_t::generate_uid();
    const uint64_t txn = TRANSACTION_ID_START + 24;

    REQUIRE_FALSE(ask<&index_agent_contract::stage_inserts>(agent,
                                                            session,
                                                            txn_of(txn),
                                                            entries(&resource, {{9, 2}, {kNullKey, 1}}))
                      .contains_error());
    commit_writes(agent, session, txn, commit_id_of(txn));

    const auto read = [&](compare_type compare, int64_t key) {
        auto answer =
            ask<&index_agent_contract::read_rows>(agent, session, compare, make_scalar(&resource, key), txn_of(txn));
        REQUIRE_FALSE(answer.has_error());
        return sorted(std::move(answer.value()));
    };

    CHECK(read(compare_type::gte, int64_t{9}) == std::vector<int64_t>{2});
    CHECK(read(compare_type::gt, int64_t{0}) == std::vector<int64_t>{2});
    CHECK(read(compare_type::ne, int64_t{9}).empty());
    CHECK(read(compare_type::lte, int64_t{9}) == std::vector<int64_t>{2});

    std::filesystem::remove_all(path);
}

// If clear() swallowed the store's error and returned no_error() unconditionally, a
// CHECKPOINT whose index rebuild refused would report a clean rebuild. Buckets must also
// be dropped on refusal, or the FIFO-queued commit right behind it would publish rows
// into an index this call failed to empty.
TEST_CASE("services::index::bitcask_index_agent_t hands back the store's refusal to clear") {
    auto resource = core::pmr::otterbrix_resource();
    auto log = make_test_log();
    const auto path = fresh_index_root("otterbrix_test_index_agent_refused_clear");

    auto agent_result = bitcask_index_agent_t::create(&resource,
                                                      path,
                                                      kTableOid,
                                                      kIndexOid,
                                                      /*flush_threshold=*/1000,
                                                      /*segment_record_limit=*/100,
                                                      log,
                                                      std::pmr::set<std::uint64_t>(&resource));
    REQUIRE_FALSE(agent_result.has_error());
    auto agent = std::move(agent_result.value());

    const auto session = session_id_t::generate_uid();
    const uint64_t txn1 = TRANSACTION_ID_START + 1;

    REQUIRE_FALSE(ask<&index_agent_contract::stage_inserts>(agent, session, txn_of(txn1), entries(&resource, {{42, 1}}))
                      .contains_error());
    REQUIRE_FALSE(
        ask<&index_agent_contract::commit_inserts>(agent, session, txn1, commit_id_of(txn1)).contains_error());
    REQUIRE_FALSE(ask<&index_agent_contract::stage_inserts>(agent, session, txn_of(txn1), entries(&resource, {{42, 2}}))
                      .contains_error());

    {
        env_var_guard_t armed("OTTERBRIX_DISK_HASH_RESET_FAILPOINT", "1");
        const auto clear_error = ask<&index_agent_contract::clear>(agent, session);
        INFO("a rebuild the store could not finish has to reach the manager that awaits this");
        REQUIRE(clear_error.contains_error());

        const auto after = ask<&index_agent_contract::read_rows>(agent,
                                                                 session,
                                                                 compare_type::eq,
                                                                 make_scalar(&resource, int64_t{42}),
                                                                 txn_of(txn1));
        INFO("a read over a store whose rebuild refused is a refusal, not an empty answer");
        REQUIRE(after.has_error());

        REQUIRE_FALSE(
            ask<&index_agent_contract::stage_inserts>(agent, session, txn_of(0), entries(&resource, {{42, 3}}))
                .contains_error());
        REQUIRE(ask<&index_agent_contract::commit_inserts>(agent, session, uint64_t{0}, uint64_t{0}).contains_error());
    }

    // Disarmed: the agent is repairable in place.
    REQUIRE_FALSE(ask<&index_agent_contract::clear>(agent, session).contains_error());
    REQUIRE_FALSE(ask<&index_agent_contract::stage_inserts>(agent, session, txn_of(0), entries(&resource, {{42, 4}}))
                      .contains_error());
    REQUIRE_FALSE(
        ask<&index_agent_contract::commit_inserts>(agent, session, uint64_t{0}, uint64_t{0}).contains_error());
    {
        auto answer = ask<&index_agent_contract::read_rows>(agent,
                                                            session,
                                                            compare_type::eq,
                                                            make_scalar(&resource, int64_t{42}),
                                                            txn_of(0));
        REQUIRE_FALSE(answer.has_error());
        CHECK(sorted(std::move(answer.value())) == std::vector<int64_t>{4});
    }

    std::filesystem::remove_all(path);
}

// A merge refusal (pay_merge_debt -> merge_immutable_segments -> collect_segments) must
// surface in the round that met it, not get parked in pending_write_error_ for the next
// force_flush to report and mis-attribute.
TEST_CASE("services::index::bitcask_index_agent_t reports a merge refusal in the round that met it") {
    test_helpers::skip_under_root();
    auto resource = core::pmr::otterbrix_resource();
    auto log = make_test_log();
    const auto path = fresh_index_root("index_agent_merge_attribution");
    const auto index_dir =
        path / std::to_string(static_cast<unsigned>(kTableOid)) / std::to_string(static_cast<unsigned>(kIndexOid));

    auto agent_result = bitcask_index_agent_t::create(&resource,
                                                      path,
                                                      kTableOid,
                                                      kIndexOid,
                                                      /*flush_threshold=*/1000,
                                                      /*segment_record_limit=*/2,
                                                      log,
                                                      std::pmr::set<std::uint64_t>(&resource));
    REQUIRE_FALSE(agent_result.has_error());
    auto agent = std::move(agent_result.value());

    const auto session = session_id_t::generate_uid();
    const uint64_t txn1 = TRANSACTION_ID_START + 61;
    const uint64_t txn2 = TRANSACTION_ID_START + 62;

    // Round 1: enough records to rotate and arm a merge debt, paid while the directory
    // is still listable.
    REQUIRE_FALSE(
        ask<&index_agent_contract::stage_inserts>(agent,
                                                  session,
                                                  txn_of(txn1),
                                                  entries(&resource, {{1, 1}, {2, 2}, {3, 3}, {4, 4}, {5, 5}}))
            .contains_error());
    REQUIRE_FALSE(
        ask<&index_agent_contract::commit_inserts>(agent, session, txn1, commit_id_of(txn1)).contains_error());

    // Directory becomes unlistable but stays writable/executable, so every round-2 write
    // still lands and only collect_segments can refuse.
    std::filesystem::permissions(index_dir, std::filesystem::perms::owner_write | std::filesystem::perms::owner_exec);
    struct restore_perms_t {
        std::filesystem::path dir;
        ~restore_perms_t() { std::filesystem::permissions(dir, std::filesystem::perms::owner_all); }
    } restore{index_dir};

    REQUIRE_FALSE(ask<&index_agent_contract::stage_inserts>(agent,
                                                            session,
                                                            txn_of(txn2),
                                                            entries(&resource, {{6, 6}, {7, 7}, {8, 8}}))
                      .contains_error());
    auto commit2 = ask<&index_agent_contract::commit_inserts>(agent, session, txn2, commit_id_of(txn2));
    INFO("the merge met the unlistable directory inside THIS commit; the reply must say so");
    REQUIRE(commit2.contains_error());

    std::filesystem::permissions(index_dir, std::filesystem::perms::owner_all);
    auto flush = ask<&index_agent_contract::force_flush>(agent, session);
    INFO("a refusal already delivered must not be re-delivered by a later round");
    REQUIRE_FALSE(flush.contains_error());
}
