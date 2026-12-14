#pragma once

#include "btree_index_disk.hpp"
#include "btree_record_codec.hpp"
#include "btree_txn_log.hpp"
#include "index_agent_contract.hpp"

#include <core/result_wrapper.hpp>

#include <actor-zeta.hpp>
#include <actor-zeta/actor/actor_mixin.hpp>
#include <actor-zeta/actor/dispatch.hpp>
#include <actor-zeta/actor/dispatch_traits.hpp>
#include <actor-zeta/actor/implements.hpp>
#include <actor-zeta/detail/future.hpp>

#include <components/catalog/catalog_codes.hpp>
#include <components/catalog/catalog_oids.hpp>
#include <components/expressions/compare_expression.hpp>
#include <components/log/log.hpp>
#include <components/logical_plan/node_create_index.hpp>
#include <components/session/session.hpp>

#include <cstdint>
#include <filesystem>
#include <memory>
#include <memory_resource>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace services::index {

    // manager_index_t's unregister_collection sends the same drop() to every agent when the table is dropped.
    class btree_index_agent_t final : public actor_zeta::basic_actor<btree_index_agent_t> {
        using path_t = std::filesystem::path;
        using session_id_t = index_agent_contract::session_id_t;

    public:
        template<typename T>
        using unique_future = actor_zeta::unique_future<T>;

        // Must name the concrete class: actor_zeta::pmr::deleter_t deallocates sizeof(static type).
        using agent_ptr_t = std::unique_ptr<btree_index_agent_t, actor_zeta::pmr::deleter_t>;

        // Named `single` because SQL's only explicit spelling is `USING hash`; everything else defaults to `single`.
        static constexpr components::logical_plan::index_type index_type_v =
            components::logical_plan::index_type::single;

        // select_indexes (index_selection) gives lt/lte/gt/gte an index only when a non-hashed one covers the key.
        static constexpr bool supports_ordered_probe_v = true;

        // ${path_db}/${table_oid}/${index_oid}/; `commit_ids`: the commits the WAL holds
        [[nodiscard]] static core::result_wrapper_t<agent_ptr_t> create(std::pmr::memory_resource* resource,
                                                                        const path_t& path_db,
                                                                        components::catalog::oid_t table_oid,
                                                                        components::catalog::oid_t index_oid,
                                                                        uint64_t flush_threshold,
                                                                        uint64_t memory_limit,
                                                                        log_t& log,
                                                                        std::pmr::set<uint64_t> commit_ids);

        // btree_t::load() is void and cannot fail, so the store opens directly in the initializer
        // list (no deferred open, unlike the hashed family). Public: actor_zeta::spawn placement-news the actor.
        btree_index_agent_t(std::pmr::memory_resource* resource,
                            const path_t& path_db,
                            components::catalog::oid_t table_oid,
                            components::catalog::oid_t index_oid,
                            uint64_t flush_threshold,
                            uint64_t memory_limit,
                            log_t& log,
                            std::pmr::set<uint64_t> commit_ids);
        ~btree_index_agent_t();

        // Replays the committed frames; run by create()
        [[nodiscard]] core::error_t recover_log();

        [[nodiscard]] components::catalog::oid_t table_oid() const noexcept { return table_oid_; }

        unique_future<void> drop(session_id_t session);
        unique_future<core::error_t> clear(session_id_t session);
        // Writes go straight into the tree, stamped like the table's rows; transaction 0 writes for every reader.
        unique_future<core::error_t>
        stage_inserts(session_id_t session, components::table::transaction_data txn, key_batch_t values);
        unique_future<core::error_t>
        stage_deletes(session_id_t session, components::table::transaction_data txn, key_batch_t values);
        // commit_inserts journals (before the WAL marker), commit_deletes stamps (after it); txn 0 closes a rebuild
        unique_future<core::error_t> commit_inserts(session_id_t session, uint64_t txn_id, uint64_t commit_id);
        unique_future<core::error_t> commit_deletes(session_id_t session, uint64_t txn_id, uint64_t commit_id);
        // Either one undoes every write of txn_id that `from` covers.
        unique_future<core::error_t>
        revert_inserts(session_id_t session, uint64_t txn_id, components::table::revert_from_t from);
        unique_future<core::error_t>
        revert_deletes(session_id_t session, uint64_t txn_id, components::table::revert_from_t from);
        unique_future<core::result_wrapper_t<std::pmr::vector<int64_t>>>
        read_rows(session_id_t session,
                  components::expressions::compare_type compare,
                  components::vector::vector_t key,
                  components::table::transaction_data txn);
        unique_future<core::error_t> force_flush(session_id_t session);
        // Removes aborted inserts, deletes committed at or below `watermark` and a dead transaction's inserts, and
        // gives back the rows a dead transaction's deletes took; a transaction with a list here is alive.
        unique_future<core::error_t> sweep_versions(session_id_t session, uint64_t watermark);

        // Order must match bitcask_index_agent_t's dispatch_traits exactly -- msg_id positions are
        // what let manager_index_t send to a bare address across both families.
        using dispatch_traits = actor_zeta::implements<index_agent_contract,
                                                       &btree_index_agent_t::drop,
                                                       &btree_index_agent_t::clear,
                                                       &btree_index_agent_t::stage_inserts,
                                                       &btree_index_agent_t::stage_deletes,
                                                       &btree_index_agent_t::commit_inserts,
                                                       &btree_index_agent_t::commit_deletes,
                                                       &btree_index_agent_t::revert_inserts,
                                                       &btree_index_agent_t::revert_deletes,
                                                       &btree_index_agent_t::read_rows,
                                                       &btree_index_agent_t::force_flush,
                                                       &btree_index_agent_t::sweep_versions>;

        auto make_type() const noexcept -> const char*;
        actor_zeta::behavior_t behavior(actor_zeta::mailbox::message* msg);

    private:
        log_t log_;
        components::catalog::oid_t table_oid_;
        // Fixed type at compile time keeps the ordered scan_range contract reachable without a runtime question.
        btree_index_disk_t store_;
        btree_txn_log_t txn_log_;
        // Read by recover_log() only
        std::pmr::set<uint64_t> commit_ids_;
        // Logged and not yet published
        size_t logged_txns_{0};
        bool log_written_{false};
        bool is_dropped_{false};

        enum class write_kind_t : uint8_t
        {
            insert,
            remove,
        };

        // A pending write, kept for its commit and rollback; reads never consult it.
        struct staged_write_t {
            uint64_t sub_id;
            uint64_t command_id;
            write_kind_t kind;
            // The record as the tree holds it now, in txn_writes_t::records
            size_t offset;
            uint32_t size;
        };

        struct txn_writes_t {
            explicit txn_writes_t(std::pmr::memory_resource* resource)
                : writes(resource)
                , records(resource) {}

            // In the order they were made: sub ids and command ids never decrease along it
            std::pmr::vector<staged_write_t> writes;
            std::pmr::string records;
            // A clear() dropped the rows its deletes stamp; the rebuild's commit puts the stamps back.
            bool deletes_await_rebuild{false};
            bool logged{false};
            uint64_t commit_id{0};
        };

        std::pmr::unordered_map<uint64_t, txn_writes_t> txn_writes_;

        [[nodiscard]] core::error_t stage_insert_batch_(const components::table::transaction_data& txn,
                                                        const key_batch_t& values);
        [[nodiscard]] core::error_t stage_delete_batch_(const components::table::transaction_data& txn,
                                                        const key_batch_t& values);
        [[nodiscard]] core::error_t commit_writes_(uint64_t txn_id, uint64_t commit_id);
        [[nodiscard]] core::error_t revert_writes_(uint64_t txn_id, components::table::revert_from_t from);
        // After clear(): the records of the transactions' own inserts go back at once, their deletes of committed
        // rows wait for the rebuild to re-add those rows.
        [[nodiscard]] core::error_t restore_pending_after_clear_();
        [[nodiscard]] core::error_t restamp_deletes_after_rebuild_();
        // Replaces a pending write's record in the tree and in its list; a missing record is a broken invariant.
        [[nodiscard]] core::error_t
        rewrite_(txn_writes_t& writes, const staged_write_t& write, const record_stamps_t& stamps);
        [[nodiscard]] core::error_t log_writes_(uint64_t txn_id, const txn_writes_t& writes);
        // Flushes and empties the log once no logged transaction is left
        [[nodiscard]] core::error_t empty_log_if_done_();
        // Stamps one committed frame's writes, as commit_writes_ would have; idempotent
        [[nodiscard]] core::error_t apply_frame_(uint64_t txn_id, uint64_t commit_id, std::string_view payload);
    };

    // Catches a forgotten/mistyped/misordered handler here, not at the send site in manager_index.cpp.
    static_assert(index_agent_impl<btree_index_agent_t>,
                  "btree_index_agent_t does not satisfy the index agent contract");

    using btree_index_agent_ptr = btree_index_agent_t::agent_ptr_t;

} // namespace services::index
