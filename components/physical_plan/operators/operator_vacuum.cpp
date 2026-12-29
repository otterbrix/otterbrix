#include "operator_vacuum.hpp"

#include <components/catalog/catalog_codes.hpp>
#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/helpers.hpp>
#include <components/context/context.hpp>
#include <components/table/column_state.hpp>
#include <components/vector/data_chunk.hpp>
#include <services/disk/manager_disk.hpp>
#include <services/dispatcher/dispatcher.hpp>
#include <services/index/manager_index.hpp>
#include <services/wal/manager_wal_replicate.hpp>

#include "operator_checkpoint.hpp"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace components::operators {

    namespace catalog = components::catalog;

    operator_vacuum_t::operator_vacuum_t(std::pmr::memory_resource* resource, log_t log)
        : read_write_operator_t(resource, std::move(log), operator_type::vacuum) {}

    actor_zeta::unique_future<void> operator_vacuum_t::await_async_and_resume(pipeline::context_t* ctx) {
        const std::uint64_t lowest = ctx->lowest_active_start_time;

        // No compact watermark is fetched: vacuum_inner does not compact, so nothing here would read it.
        if (ctx->disk_address != actor_zeta::address_t::empty_address()) {
            auto [_v, vf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                        &services::disk::manager_disk_t::vacuum_all,
                                                        ctx->session,
                                                        lowest);
            co_await std::move(vf);
        }

        if (ctx->index_address != actor_zeta::address_t::empty_address()) {
            // Index stamps are commit ids: the sweep needs the visible-to-all horizon, not a start time. 0 when no
            // dispatcher is wired (test topologies), which reclaims only what was never versioned.
            std::uint64_t watermark = 0;
            if (ctx->current_message_sender != actor_zeta::address_t::empty_address()) {
                auto [_wm, wmf] =
                    actor_zeta::otterbrix::send(ctx->current_message_sender,
                                                &services::dispatcher::manager_dispatcher_t::txn_compact_watermark_msg);
                watermark = co_await std::move(wmf);
            }
            auto [_cv, cvf] = actor_zeta::otterbrix::send(ctx->index_address,
                                                          &services::index::manager_index_t::cleanup_all_versions,
                                                          ctx->session,
                                                          watermark);
            if (auto swept = co_await std::move(cvf); swept.contains_error()) {
                set_error(std::move(swept));
                mark_failed();
                co_return;
            }
        }

        // The rest of this operator is the pg_computed_column GC, which needs the DISK actor
        // and not the index one — so it is gated on the disk address, not on the index one.
        if (ctx->disk_address == actor_zeta::address_t::empty_address()) {
            mark_executed();
            co_return;
        }

        constexpr catalog::oid_t kPgClass = catalog::well_known_oid::pg_class_table;

        // Draining the cursor to completion is mandatory: a live cursor gates compact() on its oid, so an
        // abandoned one would wedge the very table VACUUM is here to reclaim — hence the explicit release below.
        std::pmr::vector<components::vector::data_chunk_t> pg_class_batches(resource_);
        {
            const auto scan_ctx = make_execution_context(ctx->session, ctx->txn, ctx->execution_context, kPgClass);
            uint64_t cursor_id = 0; // 0 == OPEN on the first fetch
            bool scan_failed = false;
            while (true) {
                auto [_sc, scf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                              &services::disk::manager_disk_t::storage_fetch_next_batch,
                                                              scan_ctx,
                                                              kPgClass,
                                                              cursor_id,
                                                              /*limit=*/int64_t{-1},
                                                              std::vector<size_t>{});
                auto scan_r = co_await std::move(scf);
                if (scan_r.has_error()) {
                    set_error(scan_r.error());
                    scan_failed = true;
                    break;
                }
                auto reply = std::move(scan_r.value());
                cursor_id = reply.cursor_id;
                if (!reply.batch || reply.batch->size() == 0) {
                    break; // drained: the agent replied an empty batch and erased the cursor
                }
                pg_class_batches.emplace_back(std::move(*reply.batch));
            }
            if (scan_failed) {
                if (cursor_id != 0) {
                    auto [_cc, ccf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                                  &services::disk::manager_disk_t::storage_close_cursor,
                                                                  scan_ctx,
                                                                  kPgClass,
                                                                  cursor_id);
                    co_await std::move(ccf);
                }
                mark_failed();
                co_return;
            }
        }
        if (pg_class_batches.empty()) {
            if (auto offload_error = co_await offload_and_reclaim_(ctx); offload_error.contains_error()) {
                set_error(offload_error);
                mark_failed();
                co_return;
            }
            mark_executed();
            co_return;
        }

        // Collect the COMPUTING-table OIDs — the only thing the pg_class scan is for.
        std::vector<catalog::oid_t> computing_table_oids;

        for (const auto& pg_class_rows : pg_class_batches) {
            for (std::uint64_t i = 0; i < pg_class_rows.size(); ++i) {
                // pg_class columns: 0=oid, 1=relname, 2=relnamespace, 3=relkind, 4=relstoragemode
                // Every writer stamps both oid and relkind (ddl_metadata_builder.cpp), so a NULL/empty/invalid
                // value in either is corrupt, not a variant to default — defaulting relkind to 'r' would quietly
                // drop a 'g' table's GC forever.
                if (pg_class_rows.is_null(0, i) || pg_class_rows.is_null(3, i)) {
                    set_error(
                        core::error_t{core::error_code_t::data_corruption,
                                      std::pmr::string{"VACUUM: a pg_class row carries a NULL oid or relkind — corrupt "
                                                       "catalog row; refusing to decide table maintenance over it",
                                                       resource_}});
                    mark_failed();
                    co_return;
                }
                const auto rkv = pg_class_rows.get_value<std::string_view>(3, i);
                const auto this_oid = pg_class_rows.get_value<catalog::oid_t>(0, i);
                if (rkv.empty() || this_oid == catalog::INVALID_OID) {
                    set_error(core::error_t{
                        core::error_code_t::data_corruption,
                        std::pmr::string{"VACUUM: a pg_class row carries an empty relkind or oid 0 — corrupt "
                                         "catalog row; refusing to decide table maintenance over it",
                                         resource_}});
                    mark_failed();
                    co_return;
                }
                const char relkind = rkv[0];
                if (relkind == catalog::relkind::computed) {
                    computing_table_oids.push_back(this_oid);
                }
            }
        }

        // GC pg_computed_column rows for relkind='g' tables, through ctx->txn so rows newer than the VACUUM
        // horizon are not eligible. Two passes: (a) drop tombstones (attrefcount<=0); (b) version-GC — per
        // (relid, attname) keep only max(attversion). compact_relkind_g_storage then drops every physical
        // column NOT in the post-GC live attname set, so a gap in this read would physically drop a surviving
        // column.
        if (!computing_table_oids.empty()) {
            constexpr catalog::oid_t kPgComputedColumn = catalog::well_known_oid::pg_computed_column_table;
            components::execution_context_t cc_ctx{ctx->session, ctx->txn, {}};

            for (const auto table_oid : computing_table_oids) {
                // pg_computed_column layout: 0=relid 1=attoid 2=attname
                // 3=atttypid 4=atttypspec 5=attversion 6=attrefcount.
                std::pmr::vector<std::uint64_t> cc_keys(resource_);
                cc_keys.emplace_back(catalog::pg_computed_column_col::relid);
                auto [_cc, ccf] =
                    actor_zeta::otterbrix::send(ctx->disk_address,
                                                &services::disk::manager_disk_t::read_chunks_by_key,
                                                cc_ctx,
                                                kPgComputedColumn,
                                                std::move(cc_keys),
                                                components::operators::make_key_chunk(resource_, table_oid),
                                                std::pmr::vector<std::uint64_t>{resource_});
                auto cc_batches_r = co_await std::move(ccf);
                if (cc_batches_r.has_error()) {
                    // A failed pg_computed_column read is not a miss; treating it as one lets the
                    // operation proceed on data that was never read.
                    set_error(cc_batches_r.error());
                    co_return;
                }
                auto& cc_batches = cc_batches_r.value();

                // Both GC passes below delete by (kPgComputedColumn, col 1=attoid)
                // and derive their target attoids purely from the already-awaited
                // cc_batches (no intervening await), so collect every delete into one
                // batched call issued before the post-GC re-read.
                std::pmr::vector<services::disk::pg_catalog_delete_spec_t> cc_specs(resource_);

                std::vector<catalog::oid_t> dead_attoids;
                for (auto& chunk : cc_batches) {
                    if (chunk.column_count() < 7)
                        continue;
                    for (uint64_t i = 0; i < chunk.size(); ++i) {
                        if (chunk.is_null(1, i) || chunk.is_null(6, i))
                            continue;
                        const auto rc = chunk.get_value<std::int64_t>(6, i);
                        if (rc > 0)
                            continue;
                        dead_attoids.push_back(chunk.get_value<catalog::oid_t>(1, i));
                    }
                }

                for (const auto attoid : dead_attoids) {
                    cc_specs.push_back({kPgComputedColumn, std::int64_t{1}, attoid});
                }

                // Older versions with refcount>0 are invisible to readers (resolver picks max
                // version) but accumulate over time; delete them to save space.
                struct version_row_t {
                    catalog::oid_t attoid;
                    std::int64_t attversion;
                };
                std::map<std::string, std::vector<version_row_t>> grouped;
                for (auto& chunk : cc_batches) {
                    if (chunk.column_count() < 7)
                        continue;
                    for (uint64_t i = 0; i < chunk.size(); ++i) {
                        if (chunk.is_null(1, i) || chunk.is_null(2, i) || chunk.is_null(5, i) || chunk.is_null(6, i)) {
                            continue;
                        }
                        // Skip rows already queued for deletion as tombstones.
                        if (chunk.get_value<std::int64_t>(6, i) <= 0)
                            continue;
                        auto attname = chunk.get_value<std::string_view>(2, i);
                        auto attversion = chunk.get_value<std::int64_t>(5, i);
                        auto attoid = chunk.get_value<catalog::oid_t>(1, i);
                        grouped[std::string(attname)].push_back({attoid, attversion});
                    }
                }
                for (auto& [_key, rows] : grouped) {
                    if (rows.size() <= 1)
                        continue;
                    std::sort(rows.begin(), rows.end(), [](const version_row_t& a, const version_row_t& b) {
                        return a.attversion > b.attversion;
                    });
                    for (std::size_t i = 1; i < rows.size(); ++i) {
                        cc_specs.push_back({kPgComputedColumn, std::int64_t{1}, rows[i].attoid});
                    }
                }

                if (!cc_specs.empty()) {
                    auto [_d, df] =
                        actor_zeta::otterbrix::send(ctx->disk_address,
                                                    &services::disk::manager_disk_t::delete_pg_catalog_rows_many,
                                                    cc_ctx,
                                                    std::move(cc_specs));
                    auto deleted_r = co_await std::move(df);
                    // A zero-match delete is fine (GC pass, already-gone is the goal state), but an error must be read
                    // here, before the subtractive and irreversible compaction below runs on an unknown GC outcome.
                    if (deleted_r.has_error()) {
                        set_error(deleted_r.error());
                        co_return;
                    }
                    if (ctx->txn.transaction_id != 0) {
                        ctx->pg_catalog_delete_tables.insert(kPgComputedColumn);
                    }
                }

                // Re-read post-GC rather than reuse cc_batches (taken before the deletes above), then drop every
                // storage column not in the live attname set.
                {
                    std::pmr::vector<std::uint64_t> cc2_keys(resource_);
                    cc2_keys.emplace_back(catalog::pg_computed_column_col::relid);
                    auto [_cc2, ccf2] =
                        actor_zeta::otterbrix::send(ctx->disk_address,
                                                    &services::disk::manager_disk_t::read_chunks_by_key,
                                                    cc_ctx,
                                                    kPgComputedColumn,
                                                    std::move(cc2_keys),
                                                    components::operators::make_key_chunk(resource_, table_oid),
                                                    std::pmr::vector<std::uint64_t>{resource_});
                    auto live_cc_r = co_await std::move(ccf2);
                    if (live_cc_r.has_error()) {
                        // This list drives which physical columns survive compaction. A failed
                        // read would look like "no live computed columns" and drop all of them.
                        set_error(live_cc_r.error());
                        co_return;
                    }
                    auto& live_cc = live_cc_r.value();

                    std::set<std::string> live_attnames;
                    for (auto& chunk : live_cc) {
                        if (chunk.column_count() < 7)
                            continue;
                        for (uint64_t i = 0; i < chunk.size(); ++i) {
                            if (chunk.is_null(2, i) || chunk.is_null(6, i))
                                continue;
                            if (chunk.get_value<std::int64_t>(6, i) <= 0)
                                continue;
                            live_attnames.emplace(std::string(chunk.get_value<std::string_view>(2, i)));
                        }
                    }

                    auto [_dc, dcf] =
                        actor_zeta::otterbrix::send(ctx->disk_address,
                                                    &services::disk::manager_disk_t::compact_relkind_g_storage,
                                                    cc_ctx,
                                                    table_oid,
                                                    std::move(live_attnames));
                    // Answer is the count of physical columns actually dropped (skipped silently for DISK-backed
                    // or already-compact storages) — logged so the subtractive leg leaves a record. A refused
                    // drop (the storage could not seal its append packer) is the statement's error.
                    auto dropped_r = co_await std::move(dcf);
                    if (dropped_r.has_error()) {
                        set_error(dropped_r.error());
                        mark_failed();
                        co_return;
                    }
                    const std::uint64_t dropped_columns = dropped_r.value();
                    if (dropped_columns > 0) {
                        trace(log_,
                              "operator_vacuum: relkind='g' storage oid {} — column compaction dropped {} "
                              "physical column(s)",
                              static_cast<unsigned>(table_oid),
                              dropped_columns);
                    }
                }
            }
        }

        if (auto offload_error = co_await offload_and_reclaim_(ctx); offload_error.contains_error()) {
            set_error(offload_error);
            mark_failed();
            co_return;
        }
        mark_executed();
    }

    // The full offload a restart would leave behind: the checkpoint round compacts (with its own index flush and
    // rebuild), and what nothing names afterwards is given back to the oid allocator.
    actor_zeta::unique_future<core::error_t> operator_vacuum_t::offload_and_reclaim_(pipeline::context_t* ctx) {
        if (auto round_error = co_await run_checkpoint_round(resource_, ctx); round_error.contains_error()) {
            co_return round_error;
        }
        // without a journal no record can outlive its oid
        services::wal::id_t current_wal_id{0};
        services::wal::id_t oldest_retained_wal_id = std::numeric_limits<services::wal::id_t>::max();
        if (ctx->wal_address != actor_zeta::address_t::empty_address()) {
            auto [_wc, wcf] = actor_zeta::otterbrix::send(ctx->wal_address,
                                                          &services::wal::manager_wal_replicate_t::current_wal_id,
                                                          ctx->session);
            auto current = co_await std::move(wcf);
            if (current.has_error()) {
                co_return current.error();
            }
            current_wal_id = current.value();
            auto [_wo, wof] =
                actor_zeta::otterbrix::send(ctx->wal_address,
                                            &services::wal::manager_wal_replicate_t::oldest_retained_wal_id,
                                            ctx->session);
            auto oldest = co_await std::move(wof);
            if (oldest.has_error()) {
                co_return oldest.error();
            }
            oldest_retained_wal_id = oldest.value();
        }
        auto [_ro, rof] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                      &services::disk::manager_disk_t::reclaim_oids,
                                                      ctx->session,
                                                      current_wal_id,
                                                      oldest_retained_wal_id,
                                                      ctx->lowest_active_start_time);
        co_return co_await std::move(rof);
    }

} // namespace components::operators
