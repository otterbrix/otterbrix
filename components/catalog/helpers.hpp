#pragma once

#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/results/resolve_result.hpp>
#include <components/catalog/system_table_schemas.hpp>
#include <components/types/types.hpp>
#include <components/vector/data_chunk.hpp>
#include <core/result_wrapper.hpp>

#include <cstdint>
#include <string>
#include <vector>

namespace components::catalog {

    // Parse a comma-separated string of OID integers (e.g. pg_constraint.conkey / confkey).
    // Returns an empty vector for empty input.
    //
    // `ok` is false for a malformed OID CSV: an unreadable token, trailing garbage, a value
    // that doesn't FIT an oid_t (2^32 + N is not "column N"), or an empty token (which
    // encode_oid_csv, the inverse, never produces). Swallowing such a token instead would
    // leave a caller with a SHORTER vector indistinguishable from a list written short --
    // and since these lists are read POSITIONALLY as ordered tuples, a silently shortened
    // conkey would enforce a DIFFERENT constraint (or none at all) while reporting success.
    // `ok` is not defaulted: every caller has to answer it.
    std::vector<oid_t> parse_oid_csv(const std::string& s, bool& ok);

    // Encode a vector of OIDs as a comma-separated string — the inverse of parse_oid_csv.
    // Used when writing pg_constraint.conkey / confkey rows to pg_catalog.
    std::string encode_oid_csv(const std::vector<oid_t>& oids);

    // Column-index constants for system tables. Mirror the column order in
    // components/catalog/system_table_schemas.cpp (pg_*_columns() functions).
    // Centralised so no reader redefines them per file.
    //
    // These are the identity of a system-table column: the keyed catalog reads take
    // them directly, so a name never crosses the mailbox. That is only safe because
    // catalog::system_schemas::column_constants_match_the_schema asserts (position,
    // name) for every constant below — without that test, inserting a column in the
    // middle of a schema would silently shift every constant under it.
    namespace pg_constraint_col {
        constexpr std::uint64_t oid = 0;
        constexpr std::uint64_t conname = 1;
        constexpr std::uint64_t conrelid = 2;
        constexpr std::uint64_t contype = 3;
        constexpr std::uint64_t confrelid = 4;
        constexpr std::uint64_t conkey = 5;
        constexpr std::uint64_t confkey = 6;
        constexpr std::uint64_t confmatchtype = 7;
        constexpr std::uint64_t confdeltype = 8;
        constexpr std::uint64_t confupdtype = 9;
        constexpr std::uint64_t conexpr = 10;
    } // namespace pg_constraint_col
    namespace pg_attribute_col {
        constexpr std::uint64_t attoid = 0;
        constexpr std::uint64_t attrelid = 1;
        constexpr std::uint64_t attname = 2;
        constexpr std::uint64_t atttypid = 3;
        constexpr std::uint64_t attnum = 4;
        constexpr std::uint64_t attnotnull = 5;
        constexpr std::uint64_t atthasdefault = 6;
        constexpr std::uint64_t attisdropped = 7;
        constexpr std::uint64_t atttypspec = 8;
        constexpr std::uint64_t added_at_commit_id = 9;
        constexpr std::uint64_t dropped_at_commit_id = 10;
        constexpr std::uint64_t atttypmod = 11;
        constexpr std::uint64_t attndims = 12;
    } // namespace pg_attribute_col
    namespace pg_attrdef_col {
        constexpr std::uint64_t oid = 0;
        constexpr std::uint64_t adrelid = 1;
        constexpr std::uint64_t adnum = 2;
        constexpr std::uint64_t adbin = 3;
    } // namespace pg_attrdef_col
    namespace pg_authid_col {
        constexpr std::uint64_t oid = 0;
        constexpr std::uint64_t rolname = 1;
        constexpr std::uint64_t rolsuper = 2;
        constexpr std::uint64_t rolinherit = 3;
        constexpr std::uint64_t rolcreaterole = 4;
        constexpr std::uint64_t rolcreatedb = 5;
        constexpr std::uint64_t rolcanlogin = 6;
        constexpr std::uint64_t rolreplication = 7;
        constexpr std::uint64_t rolbypassrls = 8;
        constexpr std::uint64_t rolconnlimit = 9;
        constexpr std::uint64_t rolpassword = 10;
        constexpr std::uint64_t rolvaliduntil = 11;
    } // namespace pg_authid_col

    // atttypid/atttypmod/attndims of a pg_attribute row read with every column: what a rewrite of the row carries.
    pg_attribute_type_t pg_attribute_type_in(const vector::data_chunk_t& chunk, std::uint64_t row);
    namespace pg_class_col {
        constexpr std::uint64_t oid = 0;
        constexpr std::uint64_t relname = 1;
        constexpr std::uint64_t relnamespace = 2;
        constexpr std::uint64_t relkind = 3;
        constexpr std::uint64_t relstoragemode = 4;
        constexpr std::uint64_t reltype = 5;
        constexpr std::uint64_t relispartition = 6;
    } // namespace pg_class_col
    namespace pg_namespace_col {
        constexpr std::uint64_t oid = 0;
        constexpr std::uint64_t nspname = 1;
        constexpr std::uint64_t nspdatabase = 2;
    } // namespace pg_namespace_col
    namespace pg_index_col {
        constexpr std::uint64_t indexrelid = 0;
        constexpr std::uint64_t indrelid = 1;
        constexpr std::uint64_t indkey = 2;
        constexpr std::uint64_t indisvalid = 3;
        constexpr std::uint64_t indtype = 4;
    } // namespace pg_index_col
    namespace pg_computed_column_col {
        constexpr std::uint64_t relid = 0;
        constexpr std::uint64_t attoid = 1;
        constexpr std::uint64_t attname = 2;
        constexpr std::uint64_t atttypid = 3;
        constexpr std::uint64_t atttypspec = 4;
        constexpr std::uint64_t attversion = 5;
        constexpr std::uint64_t attrefcount = 6;
    } // namespace pg_computed_column_col
    namespace pg_type_col {
        constexpr std::uint64_t oid = 0;
        constexpr std::uint64_t typname = 1;
        constexpr std::uint64_t typnamespace = 2;
        constexpr std::uint64_t typdefspec = 3;
        constexpr std::uint64_t typlen = 4;
        constexpr std::uint64_t typbyval = 5;
        constexpr std::uint64_t typtype = 6;
        constexpr std::uint64_t typcategory = 7;
        constexpr std::uint64_t typisdefined = 8;
        constexpr std::uint64_t typdelim = 9;
        constexpr std::uint64_t typrelid = 10;
        constexpr std::uint64_t typelem = 11;
        constexpr std::uint64_t typarray = 12;
        constexpr std::uint64_t typnotnull = 13;
        constexpr std::uint64_t typbasetype = 14;
        constexpr std::uint64_t typtypmod = 15;
        constexpr std::uint64_t typndims = 16;
    } // namespace pg_type_col
    namespace pg_database_col {
        constexpr std::uint64_t oid = 0;
        constexpr std::uint64_t datname = 1;
        constexpr std::uint64_t datconnection = 2;
    } // namespace pg_database_col
    namespace pg_rewrite_col {
        constexpr std::uint64_t oid = 0;
        constexpr std::uint64_t rulename = 1;
        constexpr std::uint64_t ev_class = 2;
        constexpr std::uint64_t ev_type = 3;
        constexpr std::uint64_t ev_action = 4;
    } // namespace pg_rewrite_col
    namespace pg_rewrite_ref_col {
        constexpr std::uint64_t ev_class = 0;
        constexpr std::uint64_t refkind = 1;
        constexpr std::uint64_t connection = 2;
        constexpr std::uint64_t dbname = 3;
        constexpr std::uint64_t schema = 4;
        constexpr std::uint64_t relname = 5;
        constexpr std::uint64_t refobjid = 6;
        constexpr std::uint64_t proargmatchers = 7;
        constexpr std::uint64_t prorettype = 8;
    } // namespace pg_rewrite_ref_col
    namespace pg_depend_col {
        constexpr std::uint64_t classid = 0;
        constexpr std::uint64_t objid = 1;
        constexpr std::uint64_t refclassid = 2;
        constexpr std::uint64_t refobjid = 3;
        constexpr std::uint64_t deptype = 4;
    } // namespace pg_depend_col

    // pg_depend.deptype of a row read with every column. Every edge is written with one; NULL or empty text is a
    // corrupt catalog (data_corruption), never read as a normal edge. The message lives on the chunk's resource.
    core::result_wrapper_t<char> deptype_of(const vector::data_chunk_t& chunk, std::uint64_t row);
    namespace pg_proc_col {
        constexpr std::uint64_t oid = 0;
        constexpr std::uint64_t proname = 1;
        constexpr std::uint64_t pronamespace = 2;
        constexpr std::uint64_t pronargs = 3;
        constexpr std::uint64_t prouid = 4;
        constexpr std::uint64_t proargmatchers = 5;
        constexpr std::uint64_t prorettype = 6;
        constexpr std::uint64_t proargtypes = 7;
        constexpr std::uint64_t provariadic = 8;
    } // namespace pg_proc_col
    namespace pg_enum_col {
        constexpr std::uint64_t oid = 0;
        constexpr std::uint64_t enumtypid = 1;
        constexpr std::uint64_t enumsortorder = 2;
        constexpr std::uint64_t enumlabel = 3;
    } // namespace pg_enum_col
    namespace pg_cast_col {
        constexpr std::uint64_t oid = 0;
        constexpr std::uint64_t castsource = 1;
        constexpr std::uint64_t casttarget = 2;
        constexpr std::uint64_t castfunc = 3;
        constexpr std::uint64_t castcontext = 4;
        constexpr std::uint64_t castmethod = 5;
    } // namespace pg_cast_col

    // One pg_proc row of a chunk read with every column.
    services::disk::resolve_function_result_t decode_pg_proc_row(const vector::data_chunk_t& chunk, std::uint64_t row);
    namespace pg_sequence_col {
        constexpr std::uint64_t seqrelid = 0;
        constexpr std::uint64_t seqstart = 1;
        constexpr std::uint64_t seqincrement = 2;
        constexpr std::uint64_t seqmin = 3;
        constexpr std::uint64_t seqmax = 4;
        constexpr std::uint64_t seqcycle = 5;
        constexpr std::uint64_t seqlast = 6;
    } // namespace pg_sequence_col

} // namespace components::catalog
