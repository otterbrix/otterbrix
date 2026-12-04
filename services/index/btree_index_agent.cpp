#include "btree_index_agent.hpp"
#include "btree_record_codec.hpp"

#include <components/index/binary_codec.hpp>
#include <core/tracy/tracy.hpp>

#include <algorithm>
#include <cassert>
#include <cstdlib>
#include <string_view>

namespace services::index {

    namespace {

        namespace codec = components::index::codec;

        // A TEXT physical_value is a VIEW into `encoded`; every use below keeps the owning buffer alive.
        components::types::physical_value decode_as_tree_key(std::string_view encoded, bool& ok) {
            size_t pos = 0;
            return codec::read_tagged_value(encoded.data(), encoded.size(), pos, &ok);
        }

        // Uses the same operators as btree_index_disk_t::scan_range, so staged and committed halves agree.
        bool predicate_holds(components::expressions::compare_type compare,
                             const components::types::physical_value& stored,
                             const components::types::physical_value& probe) {
            switch (compare) {
                case components::expressions::compare_type::eq:
                    return stored == probe;
                case components::expressions::compare_type::ne:
                    return stored != probe;
                case components::expressions::compare_type::lt:
                    return stored < probe;
                case components::expressions::compare_type::lte:
                    return stored <= probe;
                case components::expressions::compare_type::gt:
                    return stored > probe;
                case components::expressions::compare_type::gte:
                    return stored >= probe;
                default:
                    assert(false && "btree_index_agent_t: predicate is not a value comparison");
                    std::abort();
            }
        }

        // only for asserts
        [[maybe_unused]] bool is_value_comparison(components::expressions::compare_type compare) {
            switch (compare) {
                case components::expressions::compare_type::eq:
                case components::expressions::compare_type::ne:
                case components::expressions::compare_type::lt:
                case components::expressions::compare_type::lte:
                case components::expressions::compare_type::gt:
                case components::expressions::compare_type::gte:
                    return true;
                default:
                    return false;
            }
        }

        // ${path_db}/${table_oid}/${index_oid}, oid-keyed (never name-keyed).
        std::filesystem::path index_directory(const std::filesystem::path& path_db,
                                              components::catalog::oid_t table_oid,
                                              components::catalog::oid_t index_oid) {
            return path_db / std::to_string(static_cast<unsigned>(table_oid)) /
                   std::to_string(static_cast<unsigned>(index_oid));
        }

    } // namespace

    core::result_wrapper_t<btree_index_agent_t::agent_ptr_t>
    btree_index_agent_t::create(std::pmr::memory_resource* resource,
                                const path_t& path_db,
                                components::catalog::oid_t table_oid,
                                components::catalog::oid_t index_oid,
                                uint64_t flush_threshold,
                                uint64_t memory_limit,
                                log_t& log) {
        // Unlike bitcask, the tree opens in the ctor initializer list: btree_t::load() has no recoverable failure.
        return actor_zeta::spawn<btree_index_agent_t>(resource,
                                                      path_db,
                                                      table_oid,
                                                      index_oid,
                                                      flush_threshold,
                                                      memory_limit,
                                                      log);
    }

    btree_index_agent_t::btree_index_agent_t(std::pmr::memory_resource* resource,
                                             const path_t& path_db,
                                             components::catalog::oid_t table_oid,
                                             components::catalog::oid_t index_oid,
                                             uint64_t flush_threshold,
                                             uint64_t memory_limit,
                                             log_t& log)
        : actor_zeta::basic_actor<btree_index_agent_t>(resource)
        , log_(log.clone())
        , table_oid_(table_oid)
        // Loaded in place; see the ctor comment in the header for why no deferred open.
        , store_(index_directory(path_db, table_oid, index_oid), resource, flush_threshold, memory_limit)
        , pending_inserts_(resource)
        , pending_deletes_(resource) {
#ifdef DEV_MODE
        g_live_index_agents.fetch_add(1, std::memory_order_relaxed);
#endif
        trace(log_,
              "btree_index_agent::create index_oid={} (table_oid={})",
              static_cast<unsigned>(index_oid),
              static_cast<unsigned>(table_oid));
    }

    btree_index_agent_t::~btree_index_agent_t() {
#ifdef DEV_MODE
        g_live_index_agents.fetch_sub(1, std::memory_order_relaxed);
#endif
        trace(log_, "delete btree_index_agent_t");
    }

    actor_zeta::behavior_t btree_index_agent_t::behavior(actor_zeta::mailbox::message* msg) {
        switch (msg->command()) {
            case actor_zeta::msg_id<btree_index_agent_t, &btree_index_agent_t::drop>:
                co_await actor_zeta::dispatch(this, &btree_index_agent_t::drop, msg);
                break;
            case actor_zeta::msg_id<btree_index_agent_t, &btree_index_agent_t::clear>:
                co_await actor_zeta::dispatch(this, &btree_index_agent_t::clear, msg);
                break;
            case actor_zeta::msg_id<btree_index_agent_t, &btree_index_agent_t::stage_inserts>:
                co_await actor_zeta::dispatch(this, &btree_index_agent_t::stage_inserts, msg);
                break;
            case actor_zeta::msg_id<btree_index_agent_t, &btree_index_agent_t::stage_deletes>:
                co_await actor_zeta::dispatch(this, &btree_index_agent_t::stage_deletes, msg);
                break;
            case actor_zeta::msg_id<btree_index_agent_t, &btree_index_agent_t::commit_inserts>:
                co_await actor_zeta::dispatch(this, &btree_index_agent_t::commit_inserts, msg);
                break;
            case actor_zeta::msg_id<btree_index_agent_t, &btree_index_agent_t::commit_deletes>:
                co_await actor_zeta::dispatch(this, &btree_index_agent_t::commit_deletes, msg);
                break;
            case actor_zeta::msg_id<btree_index_agent_t, &btree_index_agent_t::revert_inserts>:
                co_await actor_zeta::dispatch(this, &btree_index_agent_t::revert_inserts, msg);
                break;
            case actor_zeta::msg_id<btree_index_agent_t, &btree_index_agent_t::revert_deletes>:
                co_await actor_zeta::dispatch(this, &btree_index_agent_t::revert_deletes, msg);
                break;
            case actor_zeta::msg_id<btree_index_agent_t, &btree_index_agent_t::read_rows>:
                co_await actor_zeta::dispatch(this, &btree_index_agent_t::read_rows, msg);
                break;
            case actor_zeta::msg_id<btree_index_agent_t, &btree_index_agent_t::force_flush>:
                co_await actor_zeta::dispatch(this, &btree_index_agent_t::force_flush, msg);
                break;
            default:
                break;
        }
    }

    auto btree_index_agent_t::make_type() const noexcept -> const char* { return "btree_index_agent"; }

    btree_index_agent_t::unique_future<void> btree_index_agent_t::drop(session_id_t session) {
        trace(log_, "btree_index_agent_t::drop, session: {}", session.data());
        {
            OTB_ZONE_N("btree_index_agent::drop");
            store_.drop();
            pending_inserts_.clear();
            pending_deletes_.clear();
            is_dropped_ = true;
        }
        co_return;
    }

    btree_index_agent_t::unique_future<core::error_t> btree_index_agent_t::clear(session_id_t session) {
        trace(log_, "btree_index_agent_t::clear, session: {}", session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"btree_index_agent_t::clear: the index has been dropped", resource()}};
        }
        core::error_t clear_error = core::error_t::no_error();
        {
            OTB_ZONE_N("btree_index_agent::clear");
            clear_error = store_.clear();
            pending_inserts_.erase(0);
            pending_deletes_.erase(0);
        }
        co_return clear_error;
    }

    btree_index_agent_t::unique_future<core::error_t>
    btree_index_agent_t::stage_inserts(session_id_t session, uint64_t txn_id, key_batch_t values) {
        trace(log_,
              "btree_index_agent_t::stage_inserts: {}, txn_id: {}, session: {}",
              values.size(),
              txn_id,
              session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"btree_index_agent_t::stage_inserts: the index has been dropped", resource()}};
        }
        {
            OTB_ZONE_N("btree_index_agent::stage_inserts");
            append_key_batch(&pending_inserts_.try_emplace(txn_id, resource()).first->second, values, resource());
        }
        co_return core::error_t::no_error();
    }

    btree_index_agent_t::unique_future<core::error_t>
    btree_index_agent_t::stage_deletes(session_id_t session, uint64_t txn_id, key_batch_t values) {
        trace(log_,
              "btree_index_agent_t::stage_deletes: {}, txn_id: {}, session: {}",
              values.size(),
              txn_id,
              session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"btree_index_agent_t::stage_deletes: the index has been dropped", resource()}};
        }
        {
            OTB_ZONE_N("btree_index_agent::stage_deletes");
            append_key_batch(&pending_deletes_.try_emplace(txn_id, resource()).first->second, values, resource());
        }
        co_return core::error_t::no_error();
    }

    // Publishes bucket `txn_id` AND bucket 0 (committed-but-not-durable), unlike bitcask's ONE-bucket route.
    template<typename ApplyFn>
    core::error_t btree_index_agent_t::publish_buckets(pending_txn_map_t& buckets, uint64_t txn_id, ApplyFn&& apply) {
        // Published entries are visible to every reader: the stamps of a direct write, the same bytes for insert and
        // remove
        std::pmr::string record_buffer(resource());
        const auto publish_one = [&](uint64_t bucket_id) -> core::error_t {
            auto it = buckets.find(bucket_id);
            if (it == buckets.end()) {
                return core::error_t::no_error();
            }
            const auto& bucket = it->second;
            size_t offset = 0;
            for (const auto& [keys, rows] : bucket.keys) {
                const int64_t* ids = bucket.ids.data() + offset;
                offset += rows;
                RETURN_IF_ERROR(for_each_key_bytes(keys, rows, &record_buffer, [&](size_t row, std::string_view) {
                    append_record_tail(&record_buffer, ids[row], direct_write_stamps);
                    return apply(core::b_plus_tree::btree_t::item_data{record_buffer.data(),
                                                                       static_cast<uint32_t>(record_buffer.size())});
                }));
            }
            buckets.erase(it);
            return core::error_t::no_error();
        };
        RETURN_IF_ERROR(publish_one(txn_id));
        if (txn_id != 0) {
            RETURN_IF_ERROR(publish_one(0));
        }
        return store_.force_flush();
    }

    btree_index_agent_t::unique_future<core::error_t>
    btree_index_agent_t::commit_inserts(session_id_t session, uint64_t txn_id, uint64_t commit_id) {
        trace(log_,
              "btree_index_agent_t::commit_inserts, txn_id: {}, commit_id: {}, session: {}",
              txn_id,
              commit_id,
              session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"btree_index_agent_t::commit_inserts: the index has been dropped", resource()}};
        }
        core::error_t publish_error = core::error_t::no_error();
        {
            OTB_ZONE_N("btree_index_agent::commit_inserts");
            publish_error =
                publish_buckets(pending_inserts_, txn_id, [this](core::b_plus_tree::btree_t::item_data record) {
                    return store_.insert_bulk_unchecked(record);
                });
        }
        co_return publish_error;
    }

    btree_index_agent_t::unique_future<core::error_t>
    btree_index_agent_t::commit_deletes(session_id_t session, uint64_t txn_id, uint64_t commit_id) {
        trace(log_,
              "btree_index_agent_t::commit_deletes, txn_id: {}, commit_id: {}, session: {}",
              txn_id,
              commit_id,
              session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"btree_index_agent_t::commit_deletes: the index has been dropped", resource()}};
        }
        core::error_t publish_error = core::error_t::no_error();
        {
            OTB_ZONE_N("btree_index_agent::commit_deletes");
            publish_error =
                publish_buckets(pending_deletes_, txn_id, [this](core::b_plus_tree::btree_t::item_data record) {
                    return store_.remove_bulk_unchecked(record);
                });
        }
        co_return publish_error;
    }

    btree_index_agent_t::unique_future<core::error_t> btree_index_agent_t::revert_inserts(session_id_t session,
                                                                                          uint64_t txn_id) {
        trace(log_, "btree_index_agent_t::revert_inserts, txn_id: {}, session: {}", txn_id, session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"btree_index_agent_t::revert_inserts: the index has been dropped", resource()}};
        }
        pending_inserts_.erase(txn_id);
        co_return core::error_t::no_error();
    }

    btree_index_agent_t::unique_future<core::error_t> btree_index_agent_t::revert_deletes(session_id_t session,
                                                                                          uint64_t txn_id) {
        trace(log_, "btree_index_agent_t::revert_deletes, txn_id: {}, session: {}", txn_id, session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"btree_index_agent_t::revert_deletes: the index has been dropped", resource()}};
        }
        pending_deletes_.erase(txn_id);
        co_return core::error_t::no_error();
    }

    btree_index_agent_t::unique_future<core::result_wrapper_t<std::pmr::vector<int64_t>>>
    btree_index_agent_t::read_rows(session_id_t session,
                                   components::expressions::compare_type compare,
                                   components::vector::vector_t key,
                                   uint64_t txn_id,
                                   bool hides_own_deletes) {
        trace(log_, "btree_index_agent_t::read_rows, session: {}", session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"btree_index_agent_t::read_rows: the index has been dropped", resource()}};
        }
        using components::expressions::compare_type;
        const bool null_test = compare == compare_type::is_null || compare == compare_type::is_not_null;
        auto store_compare = compare == compare_type::is_null       ? compare_type::eq
                             : compare == compare_type::is_not_null ? compare_type::ne
                                                                    : compare;
        assert(is_value_comparison(store_compare) &&
               "btree_index_agent_t::read_rows: the predicate is not a value comparison");
        std::pmr::vector<int64_t> rows(resource());
        if (!null_test && key_is_null(key)) {
            co_return std::move(rows);
        }

        // A TEXT physical_value is a VIEW into `encoded_probe`, which therefore outlives every use below.
        std::pmr::string encoded_probe(resource());
        components::types::physical_value probe;
        bool staged_ok = true;
        if (!null_test) {
            if (auto encode_error =
                    for_each_key_bytes(key,
                                       1,
                                       &encoded_probe,
                                       [](size_t, std::string_view) { return core::error_t::no_error(); });
                encode_error.contains_error()) {
                co_return encode_error;
            }
            probe = decode_as_tree_key(encoded_probe, staged_ok);
            if (!staged_ok) {
                co_return core::error_t{
                    core::error_code_t::internal_error,
                    std::pmr::string{"btree_index_agent_t::read_rows: the key type has no ordered encoding",
                                     resource()}};
            }
        }

        core::error_t read_error = core::error_t::no_error();
        {
            OTB_ZONE_N("btree_index_agent::read_rows/lookup");
            if (store_compare == compare_type::eq) {
                read_error = store_.find(probe, rows);
            } else {
                read_error = store_.scan_range(store_compare, probe, rows);
            }
        }
        if (read_error.contains_error()) {
            co_return read_error;
        }

        // Unlike the hashed family's merge, this compares decoded tree-key VALUES, not encoded bytes,
        // because the predicate here can be any of lt/lte/gt/gte/ne, not just `=`.
        std::pmr::string key_buffer(resource());

        const auto staged_matches = [&](const auto& stored) {
            const bool stored_is_null = stored.type() == components::types::physical_type::NA;
            if (null_test) {
                return stored_is_null == (compare == compare_type::is_null);
            }
            return !stored_is_null && predicate_holds(compare, stored, probe);
        };

        const auto for_each_match = [&](const key_batch_t& bucket, auto&& on_match) -> core::error_t {
            size_t offset = 0;
            for (const auto& [keys, rows] : bucket.keys) {
                const int64_t* ids = bucket.ids.data() + offset;
                offset += rows;
                RETURN_IF_ERROR(
                    for_each_key_bytes(keys, rows, &key_buffer, [&](size_t row, std::string_view staged_key) {
                        if (staged_matches(decode_as_tree_key(staged_key, staged_ok))) {
                            on_match(ids[row]);
                        }
                        return core::error_t::no_error();
                    }));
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

        core::error_t merge_error = core::error_t::no_error();
        {
            OTB_ZONE_N("btree_index_agent::read_rows/merge_staged");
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
        // A merge whose staged half couldn't be decoded is a wrong answer, not a smaller one.
        if (!staged_ok) {
            co_return core::error_t{
                core::error_code_t::data_corruption,
                std::pmr::string{"btree_index_agent_t::read_rows: a staged key could not be decoded", resource()}};
        }
        co_return std::move(rows);
    }

    btree_index_agent_t::unique_future<core::error_t> btree_index_agent_t::force_flush(session_id_t session) {
        // A dropped agent has no tree -- flushing it would be a use-after-free, so skip.
        trace(log_, "btree_index_agent_t::force_flush, session: {}", session.data());
        if (is_dropped_) {
            co_return core::error_t::no_error();
        }
        // Must propagate, or a checkpoint could truncate the WAL behind an index that never reached disk.
        core::error_t flush_error = core::error_t::no_error();
        {
            OTB_ZONE_N("btree_index_agent::force_flush");
            flush_error = store_.force_flush();
        }
        co_return flush_error;
    }

} // namespace services::index
