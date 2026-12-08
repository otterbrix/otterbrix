#include "btree_index_agent.hpp"

#include <components/index/binary_codec.hpp>
#include <core/tracy/tracy.hpp>

#include <algorithm>
#include <cassert>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <set>
#include <string_view>

namespace services::index {

    namespace {

        namespace codec = components::index::codec;
        using item_data = core::b_plus_tree::btree_t::item_data;

        // A TEXT physical_value is a VIEW into `encoded`; every use below keeps the owning buffer alive.
        components::types::physical_value decode_as_tree_key(std::string_view encoded, bool& ok) {
            size_t pos = 0;
            return codec::read_tagged_value(encoded.data(), encoded.size(), pos, &ok);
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

        item_data as_item(std::pmr::string& record) {
            return item_data{record.data(), static_cast<uint32_t>(record.size())};
        }

        // Records of the transaction's own inserts that its later deletes rewrote, as the inserts left them
        using rewritten_inserts_t = std::pmr::set<std::pmr::string, std::less<>>;

        // The record an own insert left, before the transaction's delete stamped it
        std::pmr::string
        undeleted(const item_data& deleted, const record_stamps_t& stamps, std::pmr::memory_resource* resource) {
            std::pmr::string record(deleted.data, deleted.size, resource);
            write_record_stamps(
                record.data(),
                record.size(),
                record_stamps_t{stamps.insert_id, components::table::NOT_DELETED_ID, stamps.insert_command, 0});
            return record;
        }

        core::error_t missing_record(std::pmr::memory_resource* resource) {
            return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"btree_index_agent_t: a pending write's record is missing from the index", resource}};
        }

        // Payload: [kind u8][size u32][record bytes] per write
        enum class frame_kind_t : uint8_t
        {
            insert = 1,
            remove = 2,
        };

        struct frame_write_t {
            frame_kind_t kind;
            std::string_view record;
        };

        bool read_frame_writes(std::string_view payload, std::pmr::vector<frame_write_t>* writes) {
            size_t pos = 0;
            while (pos < payload.size()) {
                if (payload.size() - pos < sizeof(frame_kind_t) + sizeof(uint32_t)) {
                    return false;
                }
                const auto kind = static_cast<frame_kind_t>(payload[pos]);
                uint32_t size = 0;
                std::memcpy(&size, payload.data() + pos + sizeof(frame_kind_t), sizeof(size));
                pos += sizeof(frame_kind_t) + sizeof(uint32_t);
                if ((kind != frame_kind_t::insert && kind != frame_kind_t::remove) || payload.size() - pos < size) {
                    return false;
                }
                writes->push_back(frame_write_t{kind, payload.substr(pos, size)});
                pos += size;
            }
            return true;
        }

    } // namespace

    core::result_wrapper_t<btree_index_agent_t::agent_ptr_t>
    btree_index_agent_t::create(std::pmr::memory_resource* resource,
                                const path_t& path_db,
                                components::catalog::oid_t table_oid,
                                components::catalog::oid_t index_oid,
                                uint64_t flush_threshold,
                                uint64_t memory_limit,
                                log_t& log,
                                std::pmr::set<uint64_t> commit_ids) {
        // Unlike bitcask, the tree opens in the ctor initializer list: btree_t::load() has no recoverable failure.
        auto agent = actor_zeta::spawn<btree_index_agent_t>(resource,
                                                            path_db,
                                                            table_oid,
                                                            index_oid,
                                                            flush_threshold,
                                                            memory_limit,
                                                            log,
                                                            std::move(commit_ids));
        if (auto recover_error = agent->recover_log(); recover_error.contains_error()) {
            return recover_error;
        }
        return agent;
    }

    btree_index_agent_t::btree_index_agent_t(std::pmr::memory_resource* resource,
                                             const path_t& path_db,
                                             components::catalog::oid_t table_oid,
                                             components::catalog::oid_t index_oid,
                                             uint64_t flush_threshold,
                                             uint64_t memory_limit,
                                             log_t& log,
                                             std::pmr::set<uint64_t> commit_ids)
        : actor_zeta::basic_actor<btree_index_agent_t>(resource)
        , log_(log.clone())
        , table_oid_(table_oid)
        // Loaded in place; see the ctor comment in the header for why no deferred open.
        , store_(index_directory(path_db, table_oid, index_oid), resource, flush_threshold, memory_limit)
        , txn_log_(index_directory(path_db, table_oid, index_oid), resource)
        , commit_ids_(commit_ids.begin(), commit_ids.end(), resource)
        , txn_writes_(resource) {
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
            case actor_zeta::msg_id<btree_index_agent_t, &btree_index_agent_t::sweep_versions>:
                co_await actor_zeta::dispatch(this, &btree_index_agent_t::sweep_versions, msg);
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
            txn_writes_.clear();
            logged_txns_ = 0;
            log_written_ = false;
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
            // The log went with the directory: unpublished frames are written again
            log_written_ = false;
            if (!clear_error.contains_error()) {
                clear_error = restore_pending_after_clear_();
            }
            for (auto entry = txn_writes_.begin(); entry != txn_writes_.end() && !clear_error.contains_error();
                 ++entry) {
                if (entry->second.logged) {
                    clear_error = log_writes_(entry->first, entry->second);
                }
            }
        }
        co_return clear_error;
    }

    core::error_t btree_index_agent_t::stage_insert_batch_(const components::table::transaction_data& txn,
                                                           const key_batch_t& values) {
        const bool direct = txn.transaction_id == components::table::DIRECT_WRITE_TXN_ID;
        const record_stamps_t stamps =
            direct ? direct_write_stamps
                   : record_stamps_t{txn.transaction_id, components::table::NOT_DELETED_ID, txn.command_id, 0};
        txn_writes_t* writes =
            direct ? nullptr : &txn_writes_.try_emplace(txn.transaction_id, resource()).first->second;
        std::pmr::string record(resource());
        size_t offset = 0;
        for (const auto& [keys, rows] : values.keys) {
            const int64_t* ids = values.ids.data() + offset;
            offset += rows;
            RETURN_IF_ERROR(for_each_key_bytes(keys, rows, &record, [&](size_t row, std::string_view) {
                append_record_tail(&record, ids[row], stamps);
                RETURN_IF_ERROR(store_.insert_bulk_unchecked(as_item(record)));
                if (writes != nullptr) {
                    writes->writes.push_back(staged_write_t{txn.sub_id,
                                                            txn.command_id,
                                                            write_kind_t::insert,
                                                            writes->records.size(),
                                                            static_cast<uint32_t>(record.size())});
                    writes->records.append(record);
                }
                return core::error_t::no_error();
            }));
        }
        return core::error_t::no_error();
    }

    core::error_t btree_index_agent_t::stage_delete_batch_(const components::table::transaction_data& txn,
                                                           const key_batch_t& values) {
        const bool direct = txn.transaction_id == components::table::DIRECT_WRITE_TXN_ID;
        txn_writes_t* writes =
            direct ? nullptr : &txn_writes_.try_emplace(txn.transaction_id, resource()).first->second;
        std::pmr::string key(resource());
        std::pmr::string found(resource());
        std::pmr::string deleted(resource());
        size_t offset = 0;
        for (const auto& [keys, rows] : values.keys) {
            const int64_t* ids = values.ids.data() + offset;
            offset += rows;
            RETURN_IF_ERROR(for_each_key_bytes(keys, rows, &key, [&](size_t row, std::string_view) {
                bool exists = false;
                RETURN_IF_ERROR(store_.find_live_record(as_item(key), ids[row], txn, &found, &exists));
                if (!exists) {
                    // A row the index never got (a CREATE INDEX still building) has nothing to stamp
                    return core::error_t::no_error();
                }
                bool ok = true;
                auto stamps = read_record_tail(as_item(found), &ok).stamps;
                assert(ok && "btree_index_agent_t: find_live_record handed out an undecodable record");
                stamps.delete_id = txn.transaction_id;
                stamps.delete_command = direct ? 0 : txn.command_id;
                deleted = found;
                write_record_stamps(deleted.data(), deleted.size(), stamps);
                bool updated = false;
                RETURN_IF_ERROR(store_.update(as_item(found), as_item(deleted), &updated));
                if (!updated) {
                    return missing_record(resource());
                }
                if (writes != nullptr) {
                    writes->writes.push_back(staged_write_t{txn.sub_id,
                                                            txn.command_id,
                                                            write_kind_t::remove,
                                                            writes->records.size(),
                                                            static_cast<uint32_t>(deleted.size())});
                    writes->records.append(deleted);
                }
                return core::error_t::no_error();
            }));
        }
        return core::error_t::no_error();
    }

    core::error_t
    btree_index_agent_t::rewrite_(txn_writes_t& writes, const staged_write_t& write, const record_stamps_t& stamps) {
        char* current = writes.records.data() + write.offset;
        std::pmr::string replaced(current, write.size, resource());
        write_record_stamps(replaced.data(), replaced.size(), stamps);
        bool updated = false;
        RETURN_IF_ERROR(store_.update(item_data{current, write.size}, as_item(replaced), &updated));
        if (!updated) {
            return missing_record(resource());
        }
        std::memcpy(current, replaced.data(), replaced.size());
        return core::error_t::no_error();
    }

    core::error_t btree_index_agent_t::commit_writes_(uint64_t txn_id, uint64_t commit_id) {
        auto it = txn_writes_.find(txn_id);
        if (it == txn_writes_.end()) {
            return core::error_t::no_error();
        }
        auto& writes = it->second;
        // Newest first, so a delete of an own insert is met before that insert, whose record it rewrote
        rewritten_inserts_t rewritten(resource());
        for (auto write = writes.writes.rbegin(); write != writes.writes.rend(); ++write) {
            const item_data current{writes.records.data() + write->offset, write->size};
            bool ok = true;
            auto stamps = read_record_tail(current, &ok).stamps;
            assert(ok && "btree_index_agent_t: a pending write's record does not decode");
            if (write->kind == write_kind_t::remove && stamps.insert_id == txn_id) {
                rewritten.insert(undeleted(current, stamps, resource()));
            } else if (write->kind == write_kind_t::insert &&
                       rewritten.find(std::string_view{current.data, current.size}) != rewritten.end()) {
                continue;
            }
            if (stamps.insert_id == txn_id) {
                stamps.insert_id = commit_id;
                stamps.insert_command = 0;
            }
            if (stamps.delete_id == txn_id) {
                stamps.delete_id = commit_id;
                stamps.delete_command = 0;
            }
            RETURN_IF_ERROR(rewrite_(writes, *write, stamps));
        }
        const bool logged = writes.logged;
        txn_writes_.erase(it);
        if (logged) {
            --logged_txns_;
        }
        RETURN_IF_ERROR(store_.force_flush());
        return empty_log_if_done_();
    }

    core::error_t btree_index_agent_t::revert_writes_(uint64_t txn_id, components::table::revert_from_t from) {
        auto it = txn_writes_.find(txn_id);
        if (it == txn_writes_.end()) {
            return core::error_t::no_error();
        }
        auto& writes = it->second;
        // Newest first: a delete of an own insert gives the insert its record back before the insert is undone
        while (!writes.writes.empty() && from.covers(writes.writes.back().sub_id, writes.writes.back().command_id)) {
            const auto write = writes.writes.back();
            bool ok = true;
            auto stamps = read_record_tail(item_data{writes.records.data() + write.offset, write.size}, &ok).stamps;
            assert(ok && "btree_index_agent_t: a pending write's record does not decode");
            // Never removed: a removal can be refused for memory, and ABORTED_ID is invisible to every snapshot
            if (write.kind == write_kind_t::remove) {
                stamps.delete_id = components::table::NOT_DELETED_ID;
                stamps.delete_command = 0;
            } else {
                stamps.insert_id = components::table::ABORTED_ID;
                stamps.insert_command = 0;
            }
            RETURN_IF_ERROR(rewrite_(writes, write, stamps));
            writes.records.resize(write.offset);
            writes.writes.pop_back();
        }
        if (writes.writes.empty()) {
            const bool logged = writes.logged;
            txn_writes_.erase(it);
            // Refused after its frame: the WAL never holds that commit id
            if (logged) {
                --logged_txns_;
                return empty_log_if_done_();
            }
        }
        return core::error_t::no_error();
    }

    core::error_t btree_index_agent_t::log_writes_(uint64_t txn_id, const txn_writes_t& writes) {
        std::pmr::string payload(resource());
        payload.reserve(writes.records.size() + writes.writes.size() * (sizeof(frame_kind_t) + sizeof(uint32_t)));
        for (const auto& write : writes.writes) {
            payload.push_back(
                static_cast<char>(write.kind == write_kind_t::insert ? frame_kind_t::insert : frame_kind_t::remove));
            payload.append(reinterpret_cast<const char*>(&write.size), sizeof(write.size));
            payload.append(writes.records.data() + write.offset, write.size);
        }
        RETURN_IF_ERROR(txn_log_.append(txn_id, writes.commit_id, payload));
        log_written_ = true;
        return core::error_t::no_error();
    }

    core::error_t btree_index_agent_t::empty_log_if_done_() {
        if (logged_txns_ != 0 || !log_written_) {
            return core::error_t::no_error();
        }
        RETURN_IF_ERROR(store_.force_flush());
        RETURN_IF_ERROR(txn_log_.truncate());
        log_written_ = false;
        return core::error_t::no_error();
    }

    core::error_t btree_index_agent_t::apply_frame_(uint64_t txn_id, uint64_t commit_id, std::string_view payload) {
        std::pmr::vector<frame_write_t> writes(resource());
        if (!read_frame_writes(payload, &writes)) {
            return core::error_t{
                core::error_code_t::data_corruption,
                std::pmr::string{"btree_index_agent_t: a committed txn-log frame does not decode", resource()}};
        }
        std::pmr::string committed(resource());
        std::pmr::string live(resource());
        // Newest first, as commit_writes_ walks the list
        rewritten_inserts_t rewritten(resource());
        for (auto write = writes.rbegin(); write != writes.rend(); ++write) {
            const item_data written{const_cast<char*>(write->record.data()),
                                    static_cast<uint32_t>(write->record.size())};
            bool ok = true;
            const auto tail = read_record_tail(written, &ok);
            if (!ok) {
                return core::error_t{
                    core::error_code_t::data_corruption,
                    std::pmr::string{"btree_index_agent_t: a txn-log record has no readable tail", resource()}};
            }
            auto stamps = tail.stamps;
            const bool own_insert = stamps.insert_id == txn_id;
            if (write->kind == frame_kind_t::remove && own_insert) {
                rewritten.insert(undeleted(written, stamps, resource()));
            } else if (write->kind == frame_kind_t::insert && rewritten.find(write->record) != rewritten.end()) {
                continue;
            }
            if (stamps.insert_id == txn_id) {
                stamps.insert_id = commit_id;
                stamps.insert_command = 0;
            }
            if (stamps.delete_id == txn_id) {
                stamps.delete_id = commit_id;
                stamps.delete_command = 0;
            }
            committed.assign(write->record.data(), write->record.size());
            write_record_stamps(committed.data(), committed.size(), stamps);
            bool updated = false;
            RETURN_IF_ERROR(store_.update(written, as_item(committed), &updated));
            if (updated) {
                continue;
            }
            // Already stamped on disk, or never flushed
            if (write->kind == frame_kind_t::insert) {
                RETURN_IF_ERROR(store_.insert_bulk_unchecked(as_item(committed)));
                continue;
            }
            if (own_insert) {
                // Inserted and deleted by one commit: no snapshot reads it
                continue;
            }
            bool exists = false;
            RETURN_IF_ERROR(store_.find_live_record(written,
                                                    tail.row_id,
                                                    components::table::transaction_data::committed(),
                                                    &live,
                                                    &exists));
            if (!exists) {
                continue;
            }
            committed = live;
            auto live_stamps = read_record_tail(as_item(live), &ok).stamps;
            live_stamps.delete_id = commit_id;
            live_stamps.delete_command = 0;
            write_record_stamps(committed.data(), committed.size(), live_stamps);
            RETURN_IF_ERROR(store_.update(as_item(live), as_item(committed), &updated));
            if (!updated) {
                return missing_record(resource());
            }
        }
        return core::error_t::no_error();
    }

    core::error_t btree_index_agent_t::recover_log() {
        OTB_ZONE_N("btree_index_agent::recover_log");
        bool replayed = false;
        RETURN_IF_ERROR(
            txn_log_.replay([this, &replayed](uint64_t txn_id, uint64_t commit_id, std::string_view payload) {
                // Not in the WAL: refused, or the marker never landed
                if (commit_id == 0 || commit_ids_.count(commit_id) == 0) {
                    return core::error_t::no_error();
                }
                replayed = true;
                return apply_frame_(txn_id, commit_id, payload);
            }));
        commit_ids_.clear();
        if (replayed) {
            RETURN_IF_ERROR(store_.force_flush());
        }
        return txn_log_.truncate();
    }

    core::error_t btree_index_agent_t::restore_pending_after_clear_() {
        for (auto& [txn_id, writes] : txn_writes_) {
            rewritten_inserts_t rewritten(resource());
            for (const auto& write : writes.writes) {
                if (write.kind != write_kind_t::remove) {
                    continue;
                }
                const item_data current{writes.records.data() + write.offset, write.size};
                bool ok = true;
                const auto stamps = read_record_tail(current, &ok).stamps;
                assert(ok && "btree_index_agent_t: a pending write's record does not decode");
                if (stamps.insert_id == txn_id) {
                    rewritten.insert(undeleted(current, stamps, resource()));
                } else {
                    // A committed row: the rebuild brings it back, without this delete
                    writes.deletes_await_rebuild = true;
                }
            }
            for (const auto& write : writes.writes) {
                const item_data current{writes.records.data() + write.offset, write.size};
                bool ok = true;
                const auto stamps = read_record_tail(current, &ok).stamps;
                assert(ok && "btree_index_agent_t: a pending write's record does not decode");
                const bool own_record =
                    write.kind == write_kind_t::insert
                        ? rewritten.find(std::string_view{current.data, current.size}) == rewritten.end()
                        : stamps.insert_id == txn_id;
                if (own_record) {
                    RETURN_IF_ERROR(store_.insert_bulk_unchecked(current));
                }
            }
        }
        return core::error_t::no_error();
    }

    core::error_t btree_index_agent_t::restamp_deletes_after_rebuild_() {
        for (auto& [txn_id, writes] : txn_writes_) {
            if (!writes.deletes_await_rebuild) {
                continue;
            }
            for (const auto& write : writes.writes) {
                if (write.kind != write_kind_t::remove) {
                    continue;
                }
                char* current = writes.records.data() + write.offset;
                bool ok = true;
                const auto stamps = read_record_tail(item_data{current, write.size}, &ok).stamps;
                assert(ok && "btree_index_agent_t: a pending write's record does not decode");
                if (stamps.insert_id == txn_id) {
                    continue;
                }
                // The rebuild added the row as a direct write
                write_record_stamps(current, write.size, direct_write_stamps);
                RETURN_IF_ERROR(rewrite_(
                    writes,
                    write,
                    record_stamps_t{components::table::DIRECT_WRITE_TXN_ID, txn_id, 0, stamps.delete_command}));
            }
            writes.deletes_await_rebuild = false;
        }
        return core::error_t::no_error();
    }

    btree_index_agent_t::unique_future<core::error_t>
    btree_index_agent_t::stage_inserts(session_id_t session,
                                       components::table::transaction_data txn,
                                       key_batch_t values) {
        trace(log_,
              "btree_index_agent_t::stage_inserts: {}, txn_id: {}, session: {}",
              values.size(),
              txn.transaction_id,
              session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"btree_index_agent_t::stage_inserts: the index has been dropped", resource()}};
        }
        core::error_t stage_error = core::error_t::no_error();
        {
            OTB_ZONE_N("btree_index_agent::stage_inserts");
            stage_error = stage_insert_batch_(txn, values);
        }
        co_return stage_error;
    }

    btree_index_agent_t::unique_future<core::error_t>
    btree_index_agent_t::stage_deletes(session_id_t session,
                                       components::table::transaction_data txn,
                                       key_batch_t values) {
        trace(log_,
              "btree_index_agent_t::stage_deletes: {}, txn_id: {}, session: {}",
              values.size(),
              txn.transaction_id,
              session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"btree_index_agent_t::stage_deletes: the index has been dropped", resource()}};
        }
        core::error_t stage_error = core::error_t::no_error();
        {
            OTB_ZONE_N("btree_index_agent::stage_deletes");
            stage_error = stage_delete_batch_(txn, values);
        }
        co_return stage_error;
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
        core::error_t commit_error = core::error_t::no_error();
        {
            OTB_ZONE_N("btree_index_agent::commit_inserts");
            if (txn_id == components::table::DIRECT_WRITE_TXN_ID) {
                commit_error = restamp_deletes_after_rebuild_();
                if (!commit_error.contains_error()) {
                    commit_error = store_.force_flush();
                }
            } else if (auto it = txn_writes_.find(txn_id); it != txn_writes_.end()) {
                it->second.commit_id = commit_id;
                commit_error = log_writes_(txn_id, it->second);
                if (!commit_error.contains_error() && !it->second.logged) {
                    it->second.logged = true;
                    ++logged_txns_;
                }
            }
        }
        co_return commit_error;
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
        core::error_t commit_error = core::error_t::no_error();
        {
            OTB_ZONE_N("btree_index_agent::commit_deletes");
            commit_error = txn_id == components::table::DIRECT_WRITE_TXN_ID ? store_.force_flush()
                                                                            : commit_writes_(txn_id, commit_id);
        }
        co_return commit_error;
    }

    btree_index_agent_t::unique_future<core::error_t>
    btree_index_agent_t::revert_inserts(session_id_t session, uint64_t txn_id, components::table::revert_from_t from) {
        trace(log_, "btree_index_agent_t::revert_inserts, txn_id: {}, session: {}", txn_id, session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"btree_index_agent_t::revert_inserts: the index has been dropped", resource()}};
        }
        core::error_t revert_error = core::error_t::no_error();
        {
            OTB_ZONE_N("btree_index_agent::revert_inserts");
            revert_error = revert_writes_(txn_id, from);
        }
        co_return revert_error;
    }

    btree_index_agent_t::unique_future<core::error_t>
    btree_index_agent_t::revert_deletes(session_id_t session, uint64_t txn_id, components::table::revert_from_t from) {
        trace(log_, "btree_index_agent_t::revert_deletes, txn_id: {}, session: {}", txn_id, session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"btree_index_agent_t::revert_deletes: the index has been dropped", resource()}};
        }
        core::error_t revert_error = core::error_t::no_error();
        {
            OTB_ZONE_N("btree_index_agent::revert_deletes");
            revert_error = revert_writes_(txn_id, from);
        }
        co_return revert_error;
    }

    btree_index_agent_t::unique_future<core::result_wrapper_t<std::pmr::vector<int64_t>>>
    btree_index_agent_t::read_rows(session_id_t session,
                                   components::expressions::compare_type compare,
                                   components::vector::vector_t key,
                                   components::table::transaction_data txn) {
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
        if (!null_test) {
            if (auto encode_error =
                    for_each_key_bytes(key,
                                       1,
                                       &encoded_probe,
                                       [](size_t, std::string_view) { return core::error_t::no_error(); });
                encode_error.contains_error()) {
                co_return encode_error;
            }
            bool probe_ok = true;
            probe = decode_as_tree_key(encoded_probe, probe_ok);
            if (!probe_ok) {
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
                read_error = store_.find(probe, txn, rows);
            } else {
                read_error = store_.scan_range(store_compare, probe, txn, rows);
            }
        }
        if (read_error.contains_error()) {
            co_return read_error;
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

    btree_index_agent_t::unique_future<core::error_t> btree_index_agent_t::sweep_versions(session_id_t session,
                                                                                          uint64_t watermark) {
        trace(log_, "btree_index_agent_t::sweep_versions, watermark: {}, session: {}", watermark, session.data());
        if (is_dropped_) {
            co_return core::error_t{
                core::error_code_t::internal_error,
                std::pmr::string{"btree_index_agent_t::sweep_versions: the index has been dropped", resource()}};
        }
        core::error_t sweep_error = core::error_t::no_error();
        {
            OTB_ZONE_N("btree_index_agent::sweep_versions");
            std::pmr::vector<uint64_t> live_txns(resource());
            live_txns.reserve(txn_writes_.size());
            for (const auto& entry : txn_writes_) {
                live_txns.push_back(entry.first);
            }
            std::sort(live_txns.begin(), live_txns.end());
            sweep_counts_t counts;
            sweep_error = store_.sweep_versions(watermark, live_txns, &counts);
            if (!sweep_error.contains_error()) {
                sweep_error = store_.force_flush();
            }
            trace(log_,
                  "btree_index_agent_t::sweep_versions: removed {}, given back {}",
                  counts.removed,
                  counts.given_back);
        }
        co_return sweep_error;
    }

} // namespace services::index
