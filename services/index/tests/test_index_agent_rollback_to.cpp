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

#include <services/index/bitcask_index_agent.hpp>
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
using components::table::revert_from_t;
using components::table::TRANSACTION_ID_START;
using components::vector::make_scalar;
using services::index::bitcask_index_agent_t;
using services::index::index_agent_contract;

namespace {

    constexpr components::catalog::oid_t kTableOid{17600};
    constexpr components::catalog::oid_t kIndexOid{17601};
    constexpr int64_t kKey = 42;

    std::filesystem::path fresh_index_root(const char* name) {
        const std::filesystem::path path{services::index::tests::index_fixture_path(name)};
        std::filesystem::remove_all(path);
        std::filesystem::create_directories(path / std::to_string(static_cast<unsigned>(kTableOid)) /
                                            std::to_string(static_cast<unsigned>(kIndexOid)));
        return path;
    }

    components::table::transaction_data write_of(uint64_t txn_id, uint64_t sub_id, uint64_t command_id) {
        components::table::transaction_data txn{txn_id, 0};
        txn.sub_id = sub_id;
        txn.command_id = command_id;
        return txn;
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

TEST_CASE("services::index::bitcask_index_agent_t partial undo") {
    auto resource = core::pmr::otterbrix_resource();
    auto log = make_test_log();
    const auto path = fresh_index_root("otterbrix_test_index_agent_rollback_to");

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
    const uint64_t writer = TRANSACTION_ID_START + 1;
    const uint64_t reader = TRANSACTION_ID_START + 2;
    const uint64_t commit_id = 700;

    const auto read = [&](uint64_t txn_id) {
        auto answer = ask<&index_agent_contract::read_rows>(agent,
                                                            session,
                                                            compare_type::eq,
                                                            make_scalar(&resource, kKey),
                                                            components::table::transaction_data{txn_id, 0});
        REQUIRE_FALSE(answer.has_error());
        std::vector<int64_t> rows(answer.value().begin(), answer.value().end());
        std::sort(rows.begin(), rows.end());
        return rows;
    };

    SECTION("an insert after the savepoint") {
        REQUIRE_FALSE(ask<&index_agent_contract::stage_inserts>(agent,
                                                                session,
                                                                write_of(writer, 1, 1),
                                                                rows_of_key(&resource, {7}))
                          .contains_error());
        REQUIRE_FALSE(ask<&index_agent_contract::stage_inserts>(agent,
                                                                session,
                                                                write_of(writer, 2, 2),
                                                                rows_of_key(&resource, {8}))
                          .contains_error());
        REQUIRE_FALSE(
            ask<&index_agent_contract::revert_inserts>(agent, session, writer, revert_from_t{2, 0}).contains_error());

        CHECK(read(writer) == std::vector<int64_t>{7});
        REQUIRE_FALSE(ask<&index_agent_contract::commit_inserts>(agent, session, writer, commit_id).contains_error());
        CHECK(read(reader) == std::vector<int64_t>{7});
    }

    SECTION("deletes on both sides of the savepoint, and of a failed statement") {
        REQUIRE_FALSE(ask<&index_agent_contract::stage_inserts>(agent,
                                                                session,
                                                                components::table::transaction_data{0, 0},
                                                                rows_of_key(&resource, {7, 8, 9}))
                          .contains_error());
        REQUIRE_FALSE(
            ask<&index_agent_contract::commit_inserts>(agent, session, uint64_t{0}, uint64_t{0}).contains_error());

        REQUIRE_FALSE(ask<&index_agent_contract::stage_deletes>(agent,
                                                                session,
                                                                write_of(writer, 1, 1),
                                                                rows_of_key(&resource, {7}))
                          .contains_error());
        REQUIRE_FALSE(ask<&index_agent_contract::stage_deletes>(agent,
                                                                session,
                                                                write_of(writer, 2, 2),
                                                                rows_of_key(&resource, {8}))
                          .contains_error());
        REQUIRE_FALSE(ask<&index_agent_contract::stage_deletes>(agent,
                                                                session,
                                                                write_of(writer, 2, 3),
                                                                rows_of_key(&resource, {9}))
                          .contains_error());

        INFO("the failed statement (command 3) gives back only its own delete");
        REQUIRE_FALSE(
            ask<&index_agent_contract::revert_deletes>(agent, session, writer, revert_from_t{0, 3}).contains_error());
        CHECK(read(writer) == std::vector<int64_t>{9});

        INFO("ROLLBACK TO the savepoint before command 2 keeps the delete made before it");
        REQUIRE_FALSE(
            ask<&index_agent_contract::revert_deletes>(agent, session, writer, revert_from_t{2, 0}).contains_error());
        CHECK(read(writer) == std::vector<int64_t>{8, 9});

        REQUIRE_FALSE(ask<&index_agent_contract::commit_deletes>(agent, session, writer, commit_id).contains_error());
        CHECK(read(reader) == std::vector<int64_t>{8, 9});
    }

    std::filesystem::remove_all(path);
}
