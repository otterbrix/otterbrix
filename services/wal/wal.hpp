#pragma once

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include <actor-zeta/actor/basic_actor.hpp>
#include <actor-zeta/actor/dispatch.hpp>
#include <actor-zeta/actor/dispatch_traits.hpp>
#include <actor-zeta/detail/future.hpp>

#include <components/catalog/catalog_oids.hpp>
#include <components/configuration/configuration.hpp>
#include <components/log/log.hpp>
#include <components/session/session.hpp>
#include <components/vector/data_chunk.hpp>
#include <core/result_wrapper.hpp>
#include <services/wal/base.hpp>
#include <services/wal/record.hpp>
#include <services/wal/wal_binary.hpp>
#include <services/wal/wal_page_reader.hpp>
#include <services/wal/wal_page_writer.hpp>
#include <services/wal/wal_sync_mode.hpp>

namespace services::wal {

    using session_id_t = components::session::session_id_t;

    // The one committed-record filter shared by both replay readers (a second copy already drifted
    // apart once): a record is committed only when a COMMIT marker for the same txn sits at a
    // STRICTLY GREATER wal id. That is sound only because no txn id the journal still holds is issued
    // again: startup seeds the id counter past every journaled record (wal_reader_t's txn_id_high_water_out).
    // record_type is record_t or record_header_t.
    template<typename record_type>
    [[nodiscard]] std::vector<record_type> filter_committed_records(std::vector<record_type>&& records) {
        struct commit_marker_t {
            id_t wal_id;
            std::uint64_t commit_id;
        };
        struct rollback_to_marker_t {
            id_t wal_id;
            std::uint64_t from_sub_id;
        };
        std::map<std::uint64_t, std::vector<commit_marker_t>> commits_by_txn;
        std::map<std::uint64_t, std::vector<rollback_to_marker_t>> rollbacks_by_txn;
        for (const auto& r : records) {
            if (r.is_commit_marker() && r.is_valid()) {
                commits_by_txn[r.transaction_id].push_back(commit_marker_t{r.id, r.commit_id});
            }
            if (r.is_rollback_to_marker() && r.is_valid()) {
                rollbacks_by_txn[r.transaction_id].push_back(rollback_to_marker_t{r.id, r.sub_id});
            }
        }
        const auto rolled_back = [&rollbacks_by_txn](const record_type& r, id_t commit_wal_id) {
            const auto it = rollbacks_by_txn.find(r.transaction_id);
            if (it == rollbacks_by_txn.end()) {
                return false;
            }
            return std::any_of(it->second.begin(),
                               it->second.end(),
                               [&r, commit_wal_id](const rollback_to_marker_t& m) {
                                   return r.id < m.wal_id && m.wal_id < commit_wal_id && r.sub_id >= m.from_sub_id;
                               });
        };
        for (auto& entry : commits_by_txn) {
            std::sort(entry.second.begin(),
                      entry.second.end(),
                      [](const commit_marker_t& lhs, const commit_marker_t& rhs) { return lhs.wal_id < rhs.wal_id; });
        }

        std::vector<record_type> result;
        result.reserve(records.size());
        for (auto& r : records) {
            if (!r.is_valid() || r.is_rollback_to_marker()) {
                continue;
            }
            if (r.transaction_id == 0 || r.is_commit_marker()) {
                result.push_back(std::move(r));
                continue;
            }
            const auto it = commits_by_txn.find(r.transaction_id);
            if (it == commits_by_txn.end()) {
                continue;
            }
            const auto marker =
                std::upper_bound(it->second.begin(), it->second.end(), r.id, [](id_t probe, const commit_marker_t& m) {
                    return probe < m.wal_id;
                });
            if (marker == it->second.end() || rolled_back(r, marker->wal_id)) {
                continue;
            }
            r.commit_id = marker->commit_id;
            result.push_back(std::move(r));
        }
        return result;
    }

    class wal_worker_t final : public actor_zeta::actor::basic_actor<wal_worker_t> {
    public:
        template<typename T>
        using unique_future = actor_zeta::unique_future<T>;

        /// \p end is where the startup scan found this database's journal ends; a database with no segment at
        /// startup starts from an empty one.
        wal_worker_t(std::pmr::memory_resource* resource,
                     log_t& log,
                     configuration::config_wal config,
                     components::catalog::oid_t database_oid,
                     const journal_end_t& end);

        ~wal_worker_t();

        auto make_type() const noexcept -> const char*;

        actor_zeta::behavior_t behavior(actor_zeta::mailbox::message* msg);

        /// Parses a `wal_<db>_NNNNNN` filename; (uint32_t)-1 (never half-parsed) if the shape doesn't match.
        static uint32_t parse_segment_index(const std::filesystem::path& path, const std::string& db_dir_name);

        unique_future<core::result_wrapper_t<std::vector<record_t>>> load(session_id_t session, wal::id_t after_wal_id);

        unique_future<core::result_wrapper_t<wal::id_t>> commit_txn(session_id_t session,
                                                                    uint64_t transaction_id,
                                                                    wal_sync_mode sync_mode,
                                                                    wal::id_t wal_id,
                                                                    uint64_t commit_id);

        unique_future<core::result_wrapper_t<wal::id_t>>
        rollback_to(session_id_t session, uint64_t transaction_id, uint64_t from_sub_id, wal::id_t wal_id);

        // Refuses rather than deleting: an unreadable segment reads as 'empty', and unlinking on that would destroy it.
        unique_future<core::error_t> truncate_before(session_id_t session, wal::id_t checkpoint_wal_id);

        unique_future<core::result_wrapper_t<wal::id_t>> current_wal_id(session_id_t session);

        // The lowest record id still on disk or in the writer's page; the id_t maximum when there is none.
        unique_future<core::result_wrapper_t<wal::id_t>> oldest_retained_wal_id(session_id_t session);

        unique_future<core::result_wrapper_t<wal::id_t>>
        write_physical_insert(session_id_t session,
                              components::catalog::oid_t table_oid,
                              column_attoids_t attoids,
                              std::pmr::vector<components::vector::data_chunk_t> chunks,
                              uint64_t row_start,
                              uint64_t row_count,
                              uint64_t txn_id,
                              uint64_t sub_id,
                              wal::id_t wal_id);

        unique_future<core::result_wrapper_t<wal::id_t>> write_physical_delete(session_id_t session,
                                                                               components::catalog::oid_t table_oid,
                                                                               std::pmr::vector<int64_t> row_ids,
                                                                               uint64_t count,
                                                                               uint64_t txn_id,
                                                                               uint64_t sub_id,
                                                                               wal::id_t wal_id);

        unique_future<core::result_wrapper_t<wal::id_t>>
        write_physical_update(session_id_t session,
                              components::catalog::oid_t table_oid,
                              std::pmr::vector<int64_t> row_ids,
                              column_attoids_t attoids,
                              std::pmr::vector<components::vector::data_chunk_t> new_chunks,
                              uint64_t count,
                              uint64_t txn_id,
                              uint64_t sub_id,
                              wal::id_t wal_id);

        unique_future<core::result_wrapper_t<wal::id_t>>
        write_physical_grow(session_id_t session,
                            components::catalog::oid_t table_oid,
                            std::unique_ptr<components::vector::data_chunk_t> schema_chunk,
                            uint64_t first_position,
                            column_attoids_t attoids,
                            std::pmr::vector<components::vector::data_chunk_t> chunks,
                            uint64_t row_start,
                            uint64_t row_count,
                            uint64_t txn_id,
                            uint64_t sub_id,
                            wal::id_t add_column_id,
                            wal::id_t insert_id);

        unique_future<core::result_wrapper_t<wal::id_t>>
        write_physical_add_column(session_id_t session,
                                  components::catalog::oid_t table_oid,
                                  column_attoids_t attoids,
                                  std::unique_ptr<components::vector::data_chunk_t> schema_chunk,
                                  uint64_t first_position,
                                  uint64_t txn_id,
                                  uint64_t sub_id,
                                  wal::id_t wal_id);

        using dispatch_traits = actor_zeta::dispatch_traits<&wal_worker_t::load,
                                                            &wal_worker_t::commit_txn,
                                                            &wal_worker_t::rollback_to,
                                                            &wal_worker_t::truncate_before,
                                                            &wal_worker_t::current_wal_id,
                                                            &wal_worker_t::oldest_retained_wal_id,
                                                            &wal_worker_t::write_physical_insert,
                                                            &wal_worker_t::write_physical_delete,
                                                            &wal_worker_t::write_physical_update,
                                                            &wal_worker_t::write_physical_grow,
                                                            &wal_worker_t::write_physical_add_column>;

    private:
        /// Continues the journal from \p end without reading it; refuses with the error the scan latched for it.
        [[nodiscard]] core::error_t resume_from(const journal_end_t& end);

        /// Build a segment file path for the given segment index.
        std::filesystem::path segment_path(uint32_t seg_index) const;

        /// Collect all segment file paths sorted by index.
        [[nodiscard]] core::result_wrapper_t<std::pmr::vector<std::filesystem::path>> discover_segments();

        /// Rotates when full; refuses if the segment can't open or the pre-rotation flush missed disk.
        [[nodiscard]] core::error_t ensure_writer();

        /// ensure_writer, then appends the record encode_buf_ holds.
        [[nodiscard]] core::error_t append_record(wal::id_t wal_id);

        /// Unlink one segment, reporting a failed unlink instead of discarding it.
        void remove_segment(const std::filesystem::path& seg_path);

        log_t log_;
        configuration::config_wal config_;
        components::catalog::oid_t database_oid_;
        std::string database_dir_name_; // numeric string of database_oid_, used as path component
        std::filesystem::path database_dir_;

        atomic_id_t id_{0};
        crc32_t last_crc_{0};
        uint32_t current_segment_index_{0};

        std::unique_ptr<wal_page_writer_t> writer_;

        /// Set when the journal cannot be trusted: the startup scan could not read it in full, no segment opens, or a refused COMMIT
        /// marker could not be taken out. While set, every write and truncate REFUSES.
        core::error_t recovery_error_;

        /// Temporary encode buffer, reused across writes to avoid re-allocation.
        buffer_t encode_buf_;
    };

    using wal_worker_ptr = std::unique_ptr<wal_worker_t, actor_zeta::pmr::deleter_t>;

} // namespace services::wal
