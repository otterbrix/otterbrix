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

#include <services/index/btree_index_agent.hpp>
#include <services/index/index_agent_contract.hpp>

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "index_fixture_path.hpp"
#include <components/log/test/test_log.hpp>

using components::expressions::compare_type;
using components::session::session_id_t;
using components::table::TRANSACTION_ID_START;
using components::vector::make_scalar;
using services::index::btree_index_agent_t;
using services::index::index_agent_contract;

namespace {

    constexpr components::catalog::oid_t kTableOid{17700};
    constexpr components::catalog::oid_t kIndexOid{17701};
    constexpr int64_t kKey = 42;

    std::filesystem::path fresh_index_root(const char* name) {
        const std::filesystem::path path{services::index::tests::index_fixture_path(name)};
        std::filesystem::remove_all(path);
        std::filesystem::create_directories(path / std::to_string(static_cast<unsigned>(kTableOid)) /
                                            std::to_string(static_cast<unsigned>(kIndexOid)));
        return path;
    }

    services::index::key_batch_t rows_of_key(std::pmr::memory_resource* resource, std::vector<int64_t> row_ids) {
        services::index::key_batch_t values(resource);
        components::vector::vector_t keys(resource, components::types::logical_type::BIGINT, row_ids.size());
        for (size_t row = 0; row < row_ids.size(); ++row) {
            keys.data<int64_t>()[row] = kKey;
            values.ids.push_back(row_ids[row]);
        }
        values.keys.emplace_back(std::move(keys), row_ids.size());
        return values;
    }

    // Every handler used here is a straight-line coroutine, so one resume finishes it.
    template<auto Handler, typename Agent, typename... Args>
    auto ask(Agent& agent, Args&&... args) {
        auto [needs_sched, future] =
            actor_zeta::otterbrix::send<Handler>(agent->address(), std::forward<Args>(args)...);
        auto info = agent->resume(1);
        REQUIRE(info.result == actor_zeta::scheduler::resume_result::awaiting);
        REQUIRE(future.is_ready());
        return std::move(future).take_ready();
    }

} // namespace

TEST_CASE("services::index::btree_index_agent_t txn log") {
    auto resource = core::pmr::otterbrix_resource();
    auto log = make_test_log();
    const auto path = fresh_index_root("otterbrix_test_index_agent_txn_log");
    const auto session = session_id_t::generate_uid();
    const uint64_t writer = TRANSACTION_ID_START + 1;
    const uint64_t other_writer = TRANSACTION_ID_START + 2;
    const uint64_t reader = TRANSACTION_ID_START + 3;
    const uint64_t commit_id = 700;
    const uint64_t other_commit_id = 701;

    const auto open = [&](std::set<uint64_t> commit_ids) {
        auto agent =
            btree_index_agent_t::create(&resource,
                                        path,
                                        kTableOid,
                                        kIndexOid,
                                        /*flush_threshold=*/1000,
                                        std::numeric_limits<uint64_t>::max(),
                                        log,
                                        std::pmr::set<uint64_t>(commit_ids.begin(), commit_ids.end(), &resource));
        REQUIRE_FALSE(agent.has_error());
        return std::move(agent.value());
    };
    const auto read = [&](btree_index_agent_t::agent_ptr_t& agent) {
        auto answer = ask<&index_agent_contract::read_rows>(agent,
                                                            session,
                                                            compare_type::eq,
                                                            make_scalar(&resource, kKey),
                                                            components::table::transaction_data{reader, 0});
        REQUIRE_FALSE(answer.has_error());
        std::vector<int64_t> rows(answer.value().begin(), answer.value().end());
        std::sort(rows.begin(), rows.end());
        return rows;
    };
    // 1, 2, 3 committed; the writer inserts 7 and 8, deletes 2 and 8
    const auto write = [&](btree_index_agent_t::agent_ptr_t& agent) {
        REQUIRE_FALSE(ask<&index_agent_contract::stage_inserts>(agent,
                                                                session,
                                                                components::table::transaction_data{0, 0},
                                                                rows_of_key(&resource, {1, 2, 3}))
                          .contains_error());
        REQUIRE_FALSE(
            ask<&index_agent_contract::commit_inserts>(agent, session, uint64_t{0}, uint64_t{0}).contains_error());
        const components::table::transaction_data txn{writer, 0};
        REQUIRE_FALSE(ask<&index_agent_contract::stage_inserts>(agent, session, txn, rows_of_key(&resource, {7, 8}))
                          .contains_error());
        REQUIRE_FALSE(ask<&index_agent_contract::stage_deletes>(agent, session, txn, rows_of_key(&resource, {2, 8}))
                          .contains_error());
        REQUIRE_FALSE(ask<&index_agent_contract::commit_inserts>(agent, session, writer, commit_id).contains_error());
    };
    const std::vector<int64_t> before{1, 2, 3};
    const std::vector<int64_t> after{1, 3, 7};

    SECTION("nothing of the commit reached disk") {
        {
            auto agent = open({});
            write(agent);
        }
        auto agent = open({commit_id});
        CHECK(read(agent) == after);
    }

    SECTION("the pending stamps reached disk") {
        {
            auto agent = open({});
            write(agent);
            REQUIRE_FALSE(ask<&index_agent_contract::force_flush>(agent, session).contains_error());
        }
        auto agent = open({commit_id});
        CHECK(read(agent) == after);
    }

    SECTION("the commit never reached its marker") {
        {
            auto agent = open({});
            write(agent);
            REQUIRE_FALSE(ask<&index_agent_contract::force_flush>(agent, session).contains_error());
        }
        auto agent = open({});
        CHECK(read(agent) == before);
    }

    SECTION("a published commit's frame outlives it") {
        {
            auto agent = open({});
            write(agent);
            REQUIRE_FALSE(
                ask<&index_agent_contract::stage_inserts>(agent,
                                                          session,
                                                          components::table::transaction_data{other_writer, 0},
                                                          rows_of_key(&resource, {9}))
                    .contains_error());
            REQUIRE_FALSE(ask<&index_agent_contract::commit_inserts>(agent, session, other_writer, other_commit_id)
                              .contains_error());
            INFO("the other writer's frame is still needed, so the log keeps the published one too");
            REQUIRE_FALSE(
                ask<&index_agent_contract::commit_deletes>(agent, session, writer, commit_id).contains_error());
        }
        auto agent = open({commit_id, other_commit_id});
        INFO("replaying a frame whose stamps are on disk must change nothing");
        CHECK(read(agent) == std::vector<int64_t>{1, 3, 7, 9});
    }

    SECTION("a published commit empties the log") {
        {
            auto agent = open({});
            write(agent);
            REQUIRE_FALSE(
                ask<&index_agent_contract::commit_deletes>(agent, session, writer, commit_id).contains_error());
        }
        CHECK(std::filesystem::file_size(path / std::to_string(static_cast<unsigned>(kTableOid)) /
                                         std::to_string(static_cast<unsigned>(kIndexOid)) / "btree.txn.log") == 0);
        auto agent = open({commit_id});
        CHECK(read(agent) == after);
    }

    std::filesystem::remove_all(path);
}
