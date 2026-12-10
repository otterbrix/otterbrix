#include "table_replay.hpp"
#include "manager_disk.hpp"

#include <core/tracy/tracy.hpp>

namespace services::disk {

    table_replay_t::table_replay_t(std::pmr::memory_resource* resource,
                                   log_t& log,
                                   components::catalog::oid_t table_oid,
                                   replay_storage_source_t& source)
        : resource_(resource)
        , log_(log)
        , table_oid_(table_oid)
        , source_(source)
        , pending_delete_commits_(resource) {}

    void table_replay_t::apply(wal::record_t& record) {
        if (refused_) {
            return;
        }
        switch (record.record_type) {
            case wal::wal_record_type::PHYSICAL_INSERT:
                apply_insert(record);
                break;
            case wal::wal_record_type::PHYSICAL_ADD_COLUMN:
                apply_add_column(record);
                break;
            case wal::wal_record_type::PHYSICAL_DELETE:
                apply_delete(record);
                break;
            case wal::wal_record_type::PHYSICAL_UPDATE:
                apply_update(record);
                break;
            default:
                break;
        }
    }

    void table_replay_t::finish() {
        if (refused_) {
            return;
        }
        for (const auto& [txn_id, commit_id] : pending_delete_commits_) {
            commit_delete_group(txn_id, commit_id);
        }
        pending_delete_commits_.clear();
    }

    table_replay_t::storage_state_t table_replay_t::ensure_storage(const wal::record_t& record) {
        if (source_.entry() != nullptr) {
            return storage_state_t::existed;
        }
        // A failed load isn't an absent file: don't create a storage over committed rows.
        if (auto load_err = source_.load(); load_err.contains_error()) {
            error(log_,
                  "replay: table oid={} has a file that did not load ({}) — records for this table are NOT "
                  "replayed, and no storage is created over it",
                  static_cast<unsigned>(table_oid_),
                  load_err.what);
            return storage_state_t::refused;
        }
        if (source_.entry() != nullptr) {
            return storage_state_t::existed;
        }
        auto types = record.physical_data.front().types();
        std::vector<components::table::column_definition_t> columns;
        columns.reserve(types.size());
        for (size_t column = 0; column < types.size(); ++column) {
            const auto& type = types[column];
            columns.emplace_back(type.has_alias() ? type.alias() : std::string{}, type);
            columns.back().set_attoid(record.physical_attoids[column]);
        }
        if (auto create_err = source_.create(std::move(columns)); create_err.contains_error()) {
            error(log_,
                  "replay: table oid={} could not be created ({}) — records for this table are NOT replayed",
                  static_cast<unsigned>(table_oid_),
                  create_err.what);
            return storage_state_t::refused;
        }
        return storage_state_t::created;
    }

    // No row chunk to create a storage from: a still-missing storage is logged by the change that needs it.
    void table_replay_t::load_if_missing() {
        if (source_.entry() != nullptr) {
            return;
        }
        if (auto load_err = source_.load(); load_err.contains_error()) {
            error(log_, "replay: {}", load_err.what);
        }
    }

    void table_replay_t::apply_insert(wal::record_t& record) {
        if (record.physical_data.empty()) {
            return;
        }
        if (ensure_storage(record) == storage_state_t::refused) {
            refused_ = true;
            return;
        }
        for (auto& chunk : record.physical_data) {
            const auto chunk_count = static_cast<uint64_t>(chunk.size());
            auto appended = apply_journalled_append(resource_,
                                                    source_.entry(),
                                                    table_oid_,
                                                    record.physical_attoids,
                                                    chunk,
                                                    components::table::transaction_data{record.transaction_id, 0});
            if (appended.has_error()) {
                error(log_,
                      "replay: {} committed row(s) for table oid={} were not restored: {}",
                      chunk.size(),
                      static_cast<unsigned>(table_oid_),
                      appended.error().what);
                continue;
            }
            if (record.transaction_id == 0) {
                continue;
            }
            commit_appended(record.commit_id, static_cast<int64_t>(appended.value()), chunk_count);
        }
    }

    // Applies before the dependent PHYSICAL_INSERT (higher wal_id, replays after).
    void table_replay_t::apply_add_column(wal::record_t& record) {
        if (record.physical_data.empty()) {
            return;
        }
        const auto storage = ensure_storage(record);
        if (storage == storage_state_t::refused) {
            refused_ = true;
            return;
        }
        // A storage created from this record already has the added column.
        if (storage == storage_state_t::created) {
            return;
        }
        if (auto add_err = apply_journalled_add_columns(resource_,
                                                        source_.entry(),
                                                        table_oid_,
                                                        record.physical_attoids,
                                                        record.physical_data.front(),
                                                        record.physical_row_start);
            add_err.contains_error()) {
            error(log_, "replay: {}", add_err.what);
        }
    }

    void table_replay_t::apply_delete(wal::record_t& record) {
        load_if_missing();
        flush_delete_commit(record.transaction_id, record.commit_id);
        if (auto del_err = apply_journalled_delete(resource_,
                                                   source_.entry(),
                                                   table_oid_,
                                                   record.physical_row_ids,
                                                   record.physical_row_count,
                                                   components::table::transaction_data{record.transaction_id, 0});
            del_err.contains_error()) {
            error(log_, "replay: {}", del_err.what);
            return;
        }
        if (record.transaction_id != 0) {
            pending_delete_commits_[record.transaction_id] = record.commit_id;
        }
    }

    void table_replay_t::apply_update(wal::record_t& record) {
        if (record.physical_data.empty()) {
            return;
        }
        load_if_missing();
        // A torn record can name fewer ids than rows; truncate rather than misread.
        std::size_t id_base = 0;
        for (auto& chunk : record.physical_data) {
            const std::size_t rows = chunk.size();
            const std::size_t have =
                record.physical_row_ids.size() > id_base ? record.physical_row_ids.size() - id_base : 0;
            const std::size_t take = std::min(rows, have);
            if (take < rows) {
                error(log_,
                      "replay: PHYSICAL_UPDATE for table oid={} carries {} row(s) in a chunk but only {} row id(s) "
                      "for them; {} committed row update(s) are NOT replayed",
                      static_cast<unsigned>(table_oid_),
                      rows,
                      take,
                      rows - take);
            }
            id_base += rows;
            if (take == 0) {
                continue;
            }
            std::pmr::vector<int64_t> ids(record.physical_row_ids.get_allocator().resource());
            ids.reserve(take);
            for (std::size_t index = 0; index < take; ++index) {
                ids.push_back(record.physical_row_ids[id_base - rows + index]);
            }
            if (take < rows) {
                chunk.set_cardinality(take);
            }
            flush_delete_commit(record.transaction_id, record.commit_id);
            auto updated = apply_journalled_update(resource_,
                                                   source_.entry(),
                                                   table_oid_,
                                                   ids,
                                                   record.physical_attoids,
                                                   chunk,
                                                   components::table::transaction_data{record.transaction_id, 0});
            if (updated.has_error()) {
                error(log_, "replay: {}", updated.error().what);
                continue;
            }
            if (record.transaction_id == 0) {
                continue;
            }
            pending_delete_commits_[record.transaction_id] = record.commit_id;
            const auto range = updated.value();
            commit_appended(record.commit_id, range.start_row, range.count);
        }
    }

    void table_replay_t::commit_appended(uint64_t commit_id, int64_t row_start, uint64_t count) {
        auto* entry = source_.entry();
        if (entry == nullptr || entry->storage == nullptr) {
            error(log_,
                  "replay: {} row(s) for table oid={} were restored but their commit stamp was not applied: the "
                  "owning agent holds no storage for it",
                  count,
                  static_cast<unsigned>(table_oid_));
            return;
        }
        entry->storage->commit_append(commit_id, row_start, count);
    }

    void table_replay_t::commit_delete_group(uint64_t txn_id, uint64_t commit_id) {
        auto* entry = source_.entry();
        if (entry == nullptr || entry->storage == nullptr) {
            error(log_,
                  "replay: the delete marks of transaction {} on table oid={} keep their pending stamps: the owning "
                  "agent holds no storage for it",
                  txn_id,
                  static_cast<unsigned>(table_oid_));
            return;
        }
        entry->storage->commit_all_deletes(txn_id, commit_id);
    }

    void table_replay_t::flush_delete_commit(uint64_t txn_id, uint64_t commit_id) {
        if (txn_id == 0) {
            return;
        }
        auto it = pending_delete_commits_.find(txn_id);
        if (it != pending_delete_commits_.end() && it->second != commit_id) {
            commit_delete_group(txn_id, it->second);
            pending_delete_commits_.erase(it);
        }
    }

} // namespace services::disk
