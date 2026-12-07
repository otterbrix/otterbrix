#include "bitcask_index_agent.hpp"

#include <core/tracy/tracy.hpp>

#include <algorithm>
#include <cassert>
#include <cstdlib>
#include <string_view>

namespace services::index {

    namespace {

        // Byte equality, not value equality, so -0.0 and +0.0 don't collide across halves.
        bool key_satisfies(std::string_view stored, std::string_view probe) { return stored == probe; }

        // ${path_db}/${table_oid}/${index_oid}, oid-keyed (never name-keyed).
        std::filesystem::path index_directory(const std::filesystem::path& path_db,
                                              components::catalog::oid_t table_oid,
                                              components::catalog::oid_t index_oid) {
            return path_db / std::to_string(static_cast<unsigned>(table_oid)) /
                   std::to_string(static_cast<unsigned>(index_oid));
        }

    } // namespace

    core::result_wrapper_t<bitcask_index_agent_t::agent_ptr_t>
    bitcask_index_agent_t::create(std::pmr::memory_resource* resource,
                                  const path_t& path_db,
                                  components::catalog::oid_t table_oid,
                                  components::catalog::oid_t index_oid,
                                  uint64_t flush_threshold,
                                  uint64_t segment_record_limit,
                                  log_t& log,
                                  std::pmr::set<std::uint64_t> commit_ids) {
        // The open runs before anyone can address the actor, so a reachable agent always has an opened store.
        auto agent = actor_zeta::spawn<bitcask_index_agent_t>(resource,
                                                              path_db,
                                                              table_oid,
                                                              index_oid,
                                                              flush_threshold,
                                                              segment_record_limit,
                                                              log,
                                                              std::move(commit_ids));
        if (auto open_error = agent->open_store(); open_error.contains_error()) {
            return open_error;
        }
        return agent;
    }

    core::error_t bitcask_index_agent_t::open_store() { return store_.open(); }

    bitcask_index_agent_t::bitcask_index_agent_t(std::pmr::memory_resource* resource,
                                                 const path_t& path_db,
                                                 components::catalog::oid_t table_oid,
                                                 components::catalog::oid_t index_oid,
                                                 uint64_t flush_threshold,
                                                 uint64_t segment_record_limit,
                                                 log_t& log,
                                                 std::pmr::set<std::uint64_t> commit_ids)
        : actor_zeta::basic_actor<bitcask_index_agent_t>(resource)
        , log_(log.clone())
        , table_oid_(table_oid)
        // Deferred-open ctor: no I/O here, so nothing for a constructor to fail to report.
        , store_(index_directory(path_db, table_oid, index_oid),
                 resource,
                 flush_threshold,
                 segment_record_limit,
                 std::move(commit_ids),
                 bitcask_index_disk_t::deferred_open_t{})
        , pending_inserts_(resource)
        , pending_deletes_(resource) {
#ifdef DEV_MODE
        g_live_index_agents.fetch_add(1, std::memory_order_relaxed);
#endif
        trace(log_,
              "bitcask_index_agent::create index_oid={} (table_oid={})",
              static_cast<unsigned>(index_oid),
              static_cast<unsigned>(table_oid));
    }

    bitcask_index_agent_t::~bitcask_index_agent_t() {
#ifdef DEV_MODE
        g_live_index_agents.fetch_sub(1, std::memory_order_relaxed);
#endif
        trace(log_, "delete bitcask_index_agent_t");
    }

    actor_zeta::behavior_t bitcask_index_agent_t::behavior(actor_zeta::mailbox::message* msg) {
        switch (msg->command()) {
            case actor_zeta::msg_id<bitcask_index_agent_t, &bitcask_index_agent_t::drop>:
                co_await actor_zeta::dispatch(this, &bitcask_index_agent_t::drop, msg);
                break;
            case actor_zeta::msg_id<bitcask_index_agent_t, &bitcask_index_agent_t::clear>:
                co_await actor_zeta::dispatch(this, &bitcask_index_agent_t::clear, msg);
                break;
            case actor_zeta::msg_id<bitcask_index_agent_t, &bitcask_index_agent_t::stage_inserts>:
                co_await actor_zeta::dispatch(this, &bitcask_index_agent_t::stage_inserts, msg);
                break;
            case actor_zeta::msg_id<bitcask_index_agent_t, &bitcask_index_agent_t::stage_deletes>:
                co_await actor_zeta::dispatch(this, &bitcask_index_agent_t::stage_deletes, msg);
                break;
            case actor_zeta::msg_id<bitcask_index_agent_t, &bitcask_index_agent_t::commit_inserts>:
                co_await actor_zeta::dispatch(this, &bitcask_index_agent_t::commit_inserts, msg);
                break;
            case actor_zeta::msg_id<bitcask_index_agent_t, &bitcask_index_agent_t::commit_deletes>:
                co_await actor_zeta::dispatch(this, &bitcask_index_agent_t::commit_deletes, msg);
                break;
            case actor_zeta::msg_id<bitcask_index_agent_t, &bitcask_index_agent_t::revert_inserts>:
                co_await actor_zeta::dispatch(this, &bitcask_index_agent_t::revert_inserts, msg);
                break;
            case actor_zeta::msg_id<bitcask_index_agent_t, &bitcask_index_agent_t::revert_deletes>:
                co_await actor_zeta::dispatch(this, &bitcask_index_agent_t::revert_deletes, msg);
                break;
            case actor_zeta::msg_id<bitcask_index_agent_t, &bitcask_index_agent_t::read_rows>:
                co_await actor_zeta::dispatch(this, &bitcask_index_agent_t::read_rows, msg);
                break;
            case actor_zeta::msg_id<bitcask_index_agent_t, &bitcask_index_agent_t::force_flush>:
                co_await actor_zeta::dispatch(this, &bitcask_index_agent_t::force_flush, msg);
                break;
            case actor_zeta::msg_id<bitcask_index_agent_t, &bitcask_index_agent_t::sweep_versions>:
                co_await actor_zeta::dispatch(this, &bitcask_index_agent_t::sweep_versions, msg);
                break;
            default:
                break;
        }
    }

    auto bitcask_index_agent_t::make_type() const noexcept -> const char* { return "bitcask_index_agent"; }

    bitcask_index_agent_t::unique_future<void> bitcask_index_agent_t::drop(session_id_t session) {
        trace(log_, "bitcask_index_agent_t::drop, session: {}", session.data());
        {
            OTB_ZONE_N("bitcask_index_agent::drop");
            store_.drop();
            // A bucket left standing would be answered from by a read that arrived behind the drop.
            pending_inserts_.clear();
            pending_deletes_.clear();
            is_dropped_ = true;
        }
        co_return;
    }

    bitcask_index_agent_t::unique_future<core::error_t> bitcask_index_agent_t::clear(session_id_t session) {
        // Wipes stored data in place; the agent stays alive so repopulate can re-stage with txn_id == 0 right after.
        trace(log_, "bitcask_index_agent_t::clear, session: {}", session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"bitcask_index_agent_t::clear: the index has been dropped", resource()}};
        }
        core::error_t clear_error = core::error_t::no_error();
        {
            OTB_ZONE_N("bitcask_index_agent::clear");
            clear_error = store_.clear();
            // Bucket 0 erases even on a store refusal; only bucket 0 (pinned by test_index_agent_rebuild_clear.cpp).
            pending_inserts_.erase(0);
            pending_deletes_.erase(0);
        }
        // The store's own error, not no_error -- repopulate_table folds this into its first_error.
        co_return clear_error;
    }

    bitcask_index_agent_t::unique_future<core::error_t>
    bitcask_index_agent_t::stage_inserts(session_id_t session,
                                         components::table::transaction_data txn,
                                         key_batch_t values) {
        const uint64_t txn_id = txn.transaction_id;
        trace(log_,
              "bitcask_index_agent_t::stage_inserts: {}, txn_id: {}, session: {}",
              values.size(),
              txn_id,
              session.data());
        // A dropped agent keeps a live address, so a stale message can still arrive here.
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"bitcask_index_agent_t::stage_inserts: the index has been dropped", resource()}};
        }
        {
            OTB_ZONE_N("bitcask_index_agent::stage_inserts");
            stage_(pending_inserts_, txn, values);
        }
        co_return core::error_t::no_error();
    }

    bitcask_index_agent_t::unique_future<core::error_t>
    bitcask_index_agent_t::stage_deletes(session_id_t session,
                                         components::table::transaction_data txn,
                                         key_batch_t values) {
        const uint64_t txn_id = txn.transaction_id;
        trace(log_,
              "bitcask_index_agent_t::stage_deletes: {}, txn_id: {}, session: {}",
              values.size(),
              txn_id,
              session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"bitcask_index_agent_t::stage_deletes: the index has been dropped", resource()}};
        }
        {
            OTB_ZONE_N("bitcask_index_agent::stage_deletes");
            stage_(pending_deletes_, txn, values);
        }
        co_return core::error_t::no_error();
    }

    void bitcask_index_agent_t::stage_(pending_txn_map_t& buckets,
                                       const components::table::transaction_data& txn,
                                       const key_batch_t& values) {
        if (values.empty()) {
            return;
        }
        auto& parts = buckets.try_emplace(txn.transaction_id).first->second;
        if (parts.empty() || parts.back().sub_id != txn.sub_id || parts.back().command_id != txn.command_id) {
            parts.push_back(staged_part_t{txn.sub_id, txn.command_id, key_batch_t(resource())});
        }
        append_key_batch(&parts.back().values, values, resource());
    }

    void
    bitcask_index_agent_t::revert_(pending_txn_map_t& buckets, uint64_t txn_id, components::table::revert_from_t from) {
        auto it = buckets.find(txn_id);
        if (it == buckets.end()) {
            return;
        }
        auto& parts = it->second;
        while (!parts.empty() && from.covers(parts.back().sub_id, parts.back().command_id)) {
            parts.pop_back();
        }
        if (parts.empty()) {
            buckets.erase(it);
        }
    }

    key_batch_t& bitcask_index_agent_t::whole_batch_(staged_parts_t& parts, key_batch_t* merged) {
        if (parts.size() == 1) {
            return parts.front().values;
        }
        for (const auto& part : parts) {
            append_key_batch(merged, part.values, resource());
        }
        return *merged;
    }

    // Merges once per commit, not at rotation time (N segments would pay N compactions mid-record).
    core::error_t bitcask_index_agent_t::pay_merge_debt(core::error_t write_error) {
        OTB_ZONE_N("bitcask_index_agent::pay_merge_debt");
        if (write_error.contains_error()) {
            return write_error;
        }
        // Not parked in pending_write_error_, or it would surface on the wrong force_flush round.
        return store_.merge_pending_segments();
    }

    // ONE bucket, not bucket 0 too (pinned by test_index_agent_commit_retry.cpp).
    template<typename ApplyFn>
    core::error_t bitcask_index_agent_t::publish_buckets(pending_txn_map_t& buckets, uint64_t txn_id, ApplyFn&& apply) {
        if (auto it = buckets.find(txn_id); it != buckets.end()) {
            key_batch_t merged(resource());
            RETURN_IF_ERROR(apply(whole_batch_(it->second, &merged)));
        }
        // Erased only after the flush succeeds; re-publishing a kept bucket is safe since insert/remove are idempotent.
        auto flush_error = store_.force_flush();
        if (flush_error.contains_error()) {
            return flush_error;
        }
        buckets.erase(txn_id);
        return core::error_t::no_error();
    }

    bitcask_index_agent_t::unique_future<core::error_t>
    bitcask_index_agent_t::commit_inserts(session_id_t session, uint64_t txn_id, uint64_t commit_id) {
        trace(log_,
              "bitcask_index_agent_t::commit_inserts, txn_id: {}, commit_id: {}, session: {}",
              txn_id,
              commit_id,
              session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"bitcask_index_agent_t::commit_inserts: the index has been dropped", resource()}};
        }
        if (txn_id != 0) {
            auto it = pending_inserts_.find(txn_id);
            if (it == pending_inserts_.end() || it->second.empty()) {
                // erase empty inserts
                pending_inserts_.erase(txn_id);
                co_return core::error_t::no_error();
            }
            core::error_t apply_error = core::error_t::no_error();
            {
                OTB_ZONE_N("bitcask_index_agent::commit_inserts/apply_txn");
                key_batch_t merged(resource());
                apply_error = store_.apply_txn_inserts(txn_id, commit_id, whole_batch_(it->second, &merged));
            }
            if (!apply_error.contains_error()) {
                pending_inserts_.erase(txn_id);
            }
            co_return pay_merge_debt(std::move(apply_error));
        }
        // txn_id == 0: committed-for-everyone (rebuild feed), no journal.
        core::error_t publish_error = core::error_t::no_error();
        {
            OTB_ZONE_N("bitcask_index_agent::commit_inserts/publish");
            struct bulk_guard_t {
                bitcask_index_disk_t& store;
                ~bulk_guard_t() { store.set_bulk_mode(false); }
            } guard{store_};
            store_.set_bulk_mode(true);
            publish_error = publish_buckets(pending_inserts_, txn_id, [this](key_batch_t& batch) {
                return store_.apply_inserts(batch);
            });
        }
        // Outside the bulk window deliberately, or a merge would compact under a setting it's restoring.
        co_return pay_merge_debt(std::move(publish_error));
    }

    bitcask_index_agent_t::unique_future<core::error_t>
    bitcask_index_agent_t::commit_deletes(session_id_t session, uint64_t txn_id, uint64_t commit_id) {
        trace(log_,
              "bitcask_index_agent_t::commit_deletes, txn_id: {}, commit_id: {}, session: {}",
              txn_id,
              commit_id,
              session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"bitcask_index_agent_t::commit_deletes: the index has been dropped", resource()}};
        }
        if (txn_id != 0) {
            auto it = pending_deletes_.find(txn_id);
            if (it == pending_deletes_.end() || it->second.empty()) {
                // erase empty inserts
                pending_deletes_.erase(txn_id);
                co_return core::error_t::no_error();
            }
            core::error_t apply_error = core::error_t::no_error();
            {
                OTB_ZONE_N("bitcask_index_agent::commit_deletes/apply_txn");
                key_batch_t merged(resource());
                apply_error = store_.apply_txn_deletes(txn_id, commit_id, whole_batch_(it->second, &merged));
            }
            if (!apply_error.contains_error()) {
                pending_deletes_.erase(txn_id);
            }
            co_return pay_merge_debt(std::move(apply_error));
        }
        core::error_t publish_error = core::error_t::no_error();
        {
            OTB_ZONE_N("bitcask_index_agent::commit_deletes/publish");
            publish_error = publish_buckets(pending_deletes_, txn_id, [this](key_batch_t& batch) {
                return store_.apply_deletes(batch);
            });
        }
        co_return pay_merge_debt(std::move(publish_error));
    }

    bitcask_index_agent_t::unique_future<core::error_t>
    bitcask_index_agent_t::revert_inserts(session_id_t session,
                                          uint64_t txn_id,
                                          components::table::revert_from_t from) {
        trace(log_, "bitcask_index_agent_t::revert_inserts, txn_id: {}, session: {}", txn_id, session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"bitcask_index_agent_t::revert_inserts: the index has been dropped", resource()}};
        }
        // No write-through before commit, so an undo touches only the bucket.
        revert_(pending_inserts_, txn_id, from);
        co_return core::error_t::no_error();
    }

    bitcask_index_agent_t::unique_future<core::error_t>
    bitcask_index_agent_t::revert_deletes(session_id_t session,
                                          uint64_t txn_id,
                                          components::table::revert_from_t from) {
        trace(log_, "bitcask_index_agent_t::revert_deletes, txn_id: {}, session: {}", txn_id, session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"bitcask_index_agent_t::revert_deletes: the index has been dropped", resource()}};
        }
        revert_(pending_deletes_, txn_id, from);
        co_return core::error_t::no_error();
    }

    bitcask_index_agent_t::unique_future<core::result_wrapper_t<std::pmr::vector<int64_t>>>
    bitcask_index_agent_t::read_rows(session_id_t session,
                                     components::expressions::compare_type compare,
                                     components::vector::vector_t key,
                                     components::table::transaction_data txn) {
        trace(log_, "bitcask_index_agent_t::read_rows, session: {}", session.data());
        const uint64_t txn_id = txn.transaction_id;
        // A portal sees its transaction's deletes as of its DECLARE: the table answers which of those rows remain.
        const bool hides_own_deletes = txn.sees_commands_before == 0;
        if (is_dropped_) {
            // A dropped agent still has a live address, so a read in flight can arrive here.
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"bitcask_index_agent_t::read_rows: the index has been dropped", resource()}};
        }

        using components::expressions::compare_type;
        const bool is_null_test = compare == compare_type::is_null;
        const bool is_not_null_test = compare == compare_type::is_not_null;
        assert((compare == compare_type::eq || is_null_test || is_not_null_test) &&
               "bitcask_index_agent_t::read_rows: a hashed index has no ordering to answer a range predicate with");
        std::pmr::vector<int64_t> rows(resource());
        if (!is_null_test && !is_not_null_test && key_is_null(key)) {
            co_return std::move(rows);
        }
        // Keys compare encoded, so a staged key matches exactly when the store would match it.
        auto probe_result = [&]() -> core::result_wrapper_t<bitcask_key_t> {
            if (is_null_test || is_not_null_test) {
                return null_key(resource(), store_.hash_seed());
            }
            return key_of(resource(), key, store_.hash_seed());
        }();
        if (probe_result.has_error()) {
            co_return probe_result.error();
        }
        const auto& probe = probe_result.value();
        // find() unrolls the whole row list; the keydir alone keeps only `rows.back()` per key.
        // A committed half that could not be read is not an empty one, so the reason travels instead.
        core::error_t read_error = core::error_t::no_error();
        {
            OTB_ZONE_N("bitcask_index_agent::read_rows/lookup");
            if (is_not_null_test) {
                read_error = store_.find_not_null(rows);
            } else {
                read_error = store_.find(probe.hash, probe.bytes, rows);
            }
        }
        if (read_error.contains_error()) {
            co_return read_error;
        }

        std::pmr::string key_buffer(resource());

        const auto for_each_match = [&](const staged_parts_t& parts, auto&& on_match) -> core::error_t {
            for (const auto& part : parts) {
                size_t offset = 0;
                for (const auto& [keys, rows] : part.values.keys) {
                    const int64_t* ids = part.values.ids.data() + offset;
                    offset += rows;
                    RETURN_IF_ERROR(
                        for_each_key_bytes(keys, rows, &key_buffer, [&](size_t row, std::string_view staged_key) {
                            if (key_satisfies(staged_key, probe.bytes) != is_not_null_test) {
                                on_match(ids[row]);
                            }
                            return core::error_t::no_error();
                        }));
                }
            }
            return core::error_t::no_error();
        };
        const auto add_bucket = [&](uint64_t bucket_id) -> core::error_t {
            auto it = pending_inserts_.find(bucket_id);
            if (it == pending_inserts_.end()) {
                return core::error_t::no_error();
            }
            return for_each_match(it->second, [&](int64_t row_id) { rows.push_back(row_id); });
        };
        const auto drop_bucket = [&](uint64_t bucket_id) -> core::error_t {
            auto it = pending_deletes_.find(bucket_id);
            if (it == pending_deletes_.end()) {
                return core::error_t::no_error();
            }
            return for_each_match(it->second, [&](int64_t row_id) {
                rows.erase(std::remove(rows.begin(), rows.end(), row_id), rows.end());
            });
        };

        // Inserts first, then deletes, so a row both inserted and deleted ends up absent.
        core::error_t merge_error = core::error_t::no_error();
        {
            OTB_ZONE_N("bitcask_index_agent::read_rows/merge_staged");
            merge_error = add_bucket(0);
            if (!merge_error.contains_error() && txn_id != 0) {
                merge_error = add_bucket(txn_id);
            }
            if (!merge_error.contains_error()) {
                merge_error = drop_bucket(0);
            }
            if (!merge_error.contains_error() && txn_id != 0 && hides_own_deletes) {
                merge_error = drop_bucket(txn_id);
            }
        }
        if (merge_error.contains_error()) {
            co_return merge_error;
        }
        co_return std::move(rows);
    }

    bitcask_index_agent_t::unique_future<core::error_t> bitcask_index_agent_t::force_flush(session_id_t session) {
        // A dropped agent has no store -- flushing it would be a use-after-free, so skip.
        trace(log_, "bitcask_index_agent_t::force_flush, session: {}", session.data());
        if (is_dropped_) {
            co_return core::error_t::no_error();
        }
        // Hands back the sticky write error the void-returning write paths could not report themselves.
        core::error_t flush_error = core::error_t::no_error();
        {
            OTB_ZONE_N("bitcask_index_agent::force_flush");
            flush_error = store_.force_flush();
        }
        co_return flush_error;
    }

    bitcask_index_agent_t::unique_future<core::error_t> bitcask_index_agent_t::sweep_versions(session_id_t session,
                                                                                              uint64_t watermark) {
        trace(log_, "bitcask_index_agent_t::sweep_versions, watermark: {}, session: {}", watermark, session.data());
        co_return core::error_t::no_error();
    }

} // namespace services::index
