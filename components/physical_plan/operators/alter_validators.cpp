#include "alter_validators.hpp"

#include <components/catalog/helpers.hpp>
#include <components/catalog/system_table_schemas.hpp>
#include <components/physical_plan/operators/operator_data.hpp>
#include <components/vector/data_chunk.hpp>
#include <services/disk/manager_disk.hpp>

#include <cstdint>

namespace components::operators::alter_validators {

    namespace catalog = components::catalog;

    actor_zeta::unique_future<core::result_wrapper_t<std::pmr::vector<std::string>>>
    visible_column_names(std::pmr::memory_resource* resource,
                         actor_zeta::address_t disk_address,
                         components::execution_context_t exec_ctx,
                         catalog::oid_t table_oid) {
        constexpr catalog::oid_t pg_attr_oid = catalog::well_known_oid::pg_attribute_table;

        // Key-scan pg_attribute on attrelid == table_oid.
        std::pmr::vector<std::uint64_t> keys(resource);
        keys.emplace_back(catalog::pg_attribute_col::attrelid);

        auto [_h, fut] = actor_zeta::otterbrix::send(disk_address,
                                                     &services::disk::manager_disk_t::read_chunks_by_key,
                                                     exec_ctx,
                                                     pg_attr_oid,
                                                     std::move(keys),
                                                     components::operators::make_key_chunk(resource, table_oid),
                                                     std::pmr::vector<std::uint64_t>{resource});
        auto batches_r = co_await std::move(fut);
        if (batches_r.has_error()) {
            co_return batches_r.error();
        }
        auto& batches = batches_r.value();

        // Keep a row only if visible to this snapshot: not tombstoned, and
        //   added_at_commit_id <= horizon AND (dropped_at == 0 OR dropped_at > horizon).
        namespace col = components::catalog::pg_attribute_col;
        const std::uint64_t horizon = exec_ctx.txn.snapshot_horizon;

        std::pmr::vector<std::string> out(resource);
        for (auto& chunk : batches) {
            if (chunk.column_count() <= col::dropped_at_commit_id)
                continue;
            out.reserve(out.size() + chunk.size());
            for (uint64_t i = 0; i < chunk.size(); ++i) {
                // attname required
                if (chunk.is_null(col::attname, i))
                    continue;
                // attisdropped boolean tombstone (fast reject)
                if (!chunk.is_null(col::attisdropped, i) && chunk.get_value<bool>(col::attisdropped, i))
                    continue;
                if (!chunk.is_null(col::added_at_commit_id, i)) {
                    const auto added_at =
                        static_cast<std::uint64_t>(chunk.get_value<std::int64_t>(col::added_at_commit_id, i));
                    if (added_at > horizon)
                        continue;
                }
                if (!chunk.is_null(col::dropped_at_commit_id, i)) {
                    const auto dropped_at =
                        static_cast<std::uint64_t>(chunk.get_value<std::int64_t>(col::dropped_at_commit_id, i));
                    if (dropped_at != 0 && dropped_at <= horizon)
                        continue;
                }
                out.emplace_back(std::string(chunk.get_value<std::string_view>(col::attname, i)));
            }
        }
        co_return out;
    }

    relation_identity_t
    relation_identity_of(const std::pmr::vector<components::vector::data_chunk_t>& pg_class_batches) {
        relation_identity_t out;
        for (const auto& chunk : pg_class_batches) {
            if (chunk.size() == 0 || chunk.column_count() <= catalog::pg_class_col::relname) {
                continue;
            }
            if (!chunk.is_null(catalog::pg_class_col::relname, 0)) {
                out.relname = std::string{chunk.get_value<std::string_view>(catalog::pg_class_col::relname, 0)};
            }
            if (chunk.column_count() > catalog::pg_class_col::relkind &&
                !chunk.is_null(catalog::pg_class_col::relkind, 0)) {
                const auto kind = chunk.get_value<std::string_view>(catalog::pg_class_col::relkind, 0);
                if (!kind.empty()) {
                    out.relkind = kind[0];
                }
            }
            break;
        }
        return out;
    }

} // namespace components::operators::alter_validators
