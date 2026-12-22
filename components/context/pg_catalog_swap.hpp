#pragma once

#include <components/catalog/catalog_oids.hpp>
#include <components/types/types.hpp>
#include <core/result_wrapper.hpp>
#include <cstdint>
#include <string>
#include <vector>

namespace components {

    struct pg_catalog_append_range_t {
        catalog::oid_t table_oid{catalog::INVALID_OID};
        int64_t start_row{0};
        uint64_t count{0};
    };

    // ALTER placeholders commit_id as 0 (transaction_manager_t::commit() allocates it later) and emits this marker for
    // post-commit patching; `kind` selects column 10 (added_at) or 11 (dropped_at).
    //
    // release_* fields ride this marker (legal only after commit, discarded on ABORT); for storage_rename,
    // release_attname/rename_to_attname (old/new name) must be excluded from the commit_id-patch batch, or it stamps
    // dropped_at over a live row.
    struct pg_attribute_commit_id_backfill_t {
        enum class kind_t : std::uint8_t
        {
            added_at,
            dropped_at,
            storage_rename,
            // ALTER's PRIMARY KEY made the column NOT NULL: a stamp on the storage's column, nothing in pg_attribute.
            not_null_at
        };

        catalog::oid_t attoid{catalog::INVALID_OID};
        kind_t kind{kind_t::added_at};
        catalog::oid_t release_table_oid{catalog::INVALID_OID};
        std::string release_attname;
        std::string rename_to_attname;

        [[nodiscard]] catalog::oid_t column_stamped_table() const noexcept {
            bool stamps_a_column =
                kind == kind_t::added_at || kind == kind_t::dropped_at || kind == kind_t::not_null_at;
            return stamps_a_column ? release_table_oid : catalog::INVALID_OID;
        }
    };

    struct pg_attribute_backfill_result_t {
        std::vector<pg_catalog_append_range_t> appended;
        core::error_t refusal{core::error_t::no_error()};
    };

} // namespace components
