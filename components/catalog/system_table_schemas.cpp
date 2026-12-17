#include "system_table_schemas.hpp"
#include "catalog_codes.hpp"

#include "default_cell_codec.hpp"
#include <array>
#include <cassert>
#include <charconv>
#include <cstdlib>

#include <components/types/types.hpp>

// Deviations below from stock PostgreSQL catalog shapes (missing owner/statistics columns;
// relkind 'g' instead of 'c' to avoid colliding with PG's composite-type code; extra
// attoid/atttypspec/prouid/indtype-family columns; pg_database as a 10th table) are
// intentional for this single-process engine — do not revert them to plain PostgreSQL shapes.

namespace components::catalog {

    using components::table::column_definition_t;
    using components::types::complex_logical_type;
    using components::types::logical_type;

    namespace {
        complex_logical_type oid_col() { return complex_logical_type{logical_type::OID}; }
        complex_logical_type i16_col() { return complex_logical_type{logical_type::SMALLINT}; }
        complex_logical_type i32_col() { return complex_logical_type{logical_type::INTEGER}; }
        complex_logical_type i64_col() { return complex_logical_type{logical_type::BIGINT}; }
        complex_logical_type str_col() { return complex_logical_type{logical_type::TEXT}; }
        complex_logical_type oid_list_col() { return complex_logical_type::create_list(oid_col()); }
        complex_logical_type bool_col() { return complex_logical_type{logical_type::BOOLEAN}; }

        std::vector<column_definition_t> pg_database_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("oid", oid_col(), /*not_null*/ true);
            c.emplace_back("datname", str_col(), /*not_null*/ true);
            // The host's connection the database is a database of; empty for a database otterbrix stores.
            c.emplace_back("datconnection", str_col(), /*not_null*/ true);
            return c;
        }

        std::vector<column_definition_t> pg_namespace_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("oid", oid_col(), /*not_null*/ true);
            c.emplace_back("nspname", str_col(), /*not_null*/ true);
            c.emplace_back("nspdatabase", oid_col(), /*not_null*/ true); // pg_database.oid of the owning database
            return c;
        }

        std::vector<column_definition_t> pg_class_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("oid", oid_col(), true);
            c.emplace_back("relname", str_col(), true);
            c.emplace_back("relnamespace", oid_col(), true);
            c.emplace_back("relkind", str_col(),
                           true); // see catalog_codes.hpp::relkind
            c.emplace_back("relstoragemode", str_col(), true);
            c.emplace_back("reltype", oid_col(), true); // pg_type.oid of the row type; 0 for an index or a sequence
            c.emplace_back("relispartition", bool_col(), true); // always false: there are no partitions
            return c;
        }

        std::vector<column_definition_t> pg_attribute_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("attoid", oid_col(), true); // stable column OID; FK target for constraints/indexes
            c.emplace_back("attrelid", oid_col(), true);
            c.emplace_back("attname", str_col(), true);
            c.emplace_back("atttypid", oid_col(),
                           true); // builtin scalar only; complex types use atttypspec
            c.emplace_back("attnum", i32_col(), true);
            c.emplace_back("attnotnull", bool_col(), true);
            c.emplace_back("atthasdefault", bool_col(), true);
            c.emplace_back("attisdropped", bool_col(), true); // tombstone; attnum is never reused
            c.emplace_back("atttypspec", str_col(), false);   // non-empty only for ARRAY/DECIMAL/STRUCT/ENUM/UNKNOWN
            // MVCC: added_at_commit_id/dropped_at_commit_id (0=alive) gate visibility; attisdropped mirrors dropped>0.
            c.emplace_back("added_at_commit_id", i64_col(), true);
            c.emplace_back("dropped_at_commit_id", i64_col(), true);
            c.emplace_back("atttypmod", i32_col(), true); // see pg_attribute_type_of
            c.emplace_back("attndims", i16_col(), true);
            return c;
        }

        // A column's DEFAULT, one row per column that has one; adbin is encode_adbin's. adnum has pg_attribute.attnum's
        // type, int4, so the two join as they are.
        std::vector<column_definition_t> pg_attrdef_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("oid", oid_col(), /*not_null*/ true);
            c.emplace_back("adrelid", oid_col(), true);
            c.emplace_back("adnum", i32_col(), true);
            c.emplace_back("adbin", str_col(), true);
            return c;
        }

        // PostgreSQL 18's roles. Rows come from the host (CREATE ROLE) and the bootstrap role; nothing reads the
        // attributes to grant or refuse. rolpassword stays NULL: authentication is the host's.
        std::vector<column_definition_t> pg_authid_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("oid", oid_col(), true);
            c.emplace_back("rolname", str_col(), true);
            c.emplace_back("rolsuper", bool_col(), true);
            c.emplace_back("rolinherit", bool_col(), true);
            c.emplace_back("rolcreaterole", bool_col(), true);
            c.emplace_back("rolcreatedb", bool_col(), true);
            c.emplace_back("rolcanlogin", bool_col(), true);
            c.emplace_back("rolreplication", bool_col(), true);
            c.emplace_back("rolbypassrls", bool_col(), true);
            c.emplace_back("rolconnlimit", i32_col(), true);
            c.emplace_back("rolpassword", str_col(), false);
            c.emplace_back("rolvaliduntil", complex_logical_type{logical_type::TIMESTAMP_TZ}, false);
            return c;
        }

        std::vector<column_definition_t> pg_type_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("oid", oid_col(), true);
            c.emplace_back("typname", str_col(), true);
            c.emplace_back("typnamespace", oid_col(), true);
            c.emplace_back("typdefspec", str_col(), false); // encode_type_spec; empty/missing decodes as UNKNOWN
            // As in PostgreSQL 18; see pg_type_attributes_of. No domains, so typnotnull..typndims keep their
            // non-domain values.
            c.emplace_back("typlen", i16_col(), true);
            c.emplace_back("typbyval", bool_col(), true);
            c.emplace_back("typtype", str_col(), true);     // see catalog_codes.hpp::typtype
            c.emplace_back("typcategory", str_col(), true); // see catalog_codes.hpp::typcategory
            c.emplace_back("typisdefined", bool_col(), true);
            c.emplace_back("typdelim", str_col(), true);
            c.emplace_back("typrelid", oid_col(), true); // pg_class.oid of a composite type, else 0
            c.emplace_back("typelem", oid_col(), true);
            c.emplace_back("typarray", oid_col(), true);
            c.emplace_back("typnotnull", bool_col(), true);
            c.emplace_back("typbasetype", oid_col(), true);
            c.emplace_back("typtypmod", i32_col(), true);
            c.emplace_back("typndims", i32_col(), true);
            return c;
        }

        std::vector<column_definition_t> pg_proc_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("oid", oid_col(), true);
            c.emplace_back("proname", str_col(), true);
            c.emplace_back("pronamespace", oid_col(), true);
            c.emplace_back("pronargs", i32_col(), false);       // arity of the function's first signature
            c.emplace_back("prouid", i64_col(), false);         // opaque function_uid from register_udf
            c.emplace_back("proargmatchers", str_col(), false); // see encode_proargmatchers below
            c.emplace_back("prorettype", str_col(), false);     // see encode_prorettype below
            // PostgreSQL 18's oidvector, as a list of oids: one pg_type row per argument (proc_arguments.hpp).
            c.emplace_back("proargtypes", oid_list_col(), false);
            c.emplace_back("provariadic", oid_col(), false);
            return c;
        }

        std::vector<column_definition_t> pg_depend_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("classid", oid_col(), true);
            c.emplace_back("objid", oid_col(), true);
            c.emplace_back("refclassid", oid_col(), true);
            c.emplace_back("refobjid", oid_col(), true);
            c.emplace_back("deptype", str_col(), true); // 'n','a','i','p' — see PG docs
            return c;
        }

        std::vector<column_definition_t> pg_constraint_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("oid", oid_col(), true);
            c.emplace_back("conname", str_col(), true);
            c.emplace_back("conrelid", oid_col(), true);
            c.emplace_back("contype", str_col(), true);    // 'p','f','u','c','n'
            c.emplace_back("confrelid", oid_col(), false); // 0 if not FK
            c.emplace_back("conkey", str_col(), false);
            c.emplace_back("confkey", str_col(), false);
            // null/empty = ('s','a','a'); matchtype is s/f/p, del/updtype share a/r/c/n/d.
            c.emplace_back("confmatchtype", str_col(), false);
            c.emplace_back("confdeltype", str_col(), false);
            c.emplace_back("confupdtype", str_col(), false);
            c.emplace_back("conexpr", str_col(), false); // CHECK expr SQL text; NULL for non-CHECK
            return c;
        }

        std::vector<column_definition_t> pg_index_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("indexrelid", oid_col(), true);
            c.emplace_back("indrelid", oid_col(), true);
            c.emplace_back("indkey", str_col(), true);
            c.emplace_back("indisvalid",
                           bool_col(),
                           true); // false until backfill completes; planner ignores invalid indexes
            c.emplace_back("indtype", str_col(),
                           true); // see catalog_codes.hpp::indtype
            return c;
        }

        std::vector<column_definition_t> pg_sequence_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("seqrelid", oid_col(), /*not_null*/ true);
            c.emplace_back("seqstart", i64_col(), true);
            c.emplace_back("seqincrement", i64_col(), true);
            c.emplace_back("seqmin", i64_col(), true);
            c.emplace_back("seqmax", i64_col(), true);
            c.emplace_back("seqcycle", bool_col(), true);
            c.emplace_back("seqlast", i64_col(), true);
            return c;
        }

        std::vector<column_definition_t> pg_rewrite_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("oid", oid_col(), /*not_null*/ true);
            c.emplace_back("rulename", str_col(), true);
            c.emplace_back("ev_class", oid_col(), true);
            c.emplace_back("ev_type", str_col(), true); // 'v' or 'm'
            c.emplace_back("ev_action", str_col(), true);
            return c;
        }

        // A view's body names, as written, and what each was bound to at CREATE VIEW: 'r' a relation by oid,
        // 'h' a name the host resolved, 'f' a function by pg_proc oid with the signature of that row
        // (proargmatchers, prorettype: set on 'f' rows only).
        std::vector<column_definition_t> pg_rewrite_ref_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("ev_class", oid_col(), /*not_null*/ true);
            c.emplace_back("refkind", str_col(), true);
            c.emplace_back("connection", str_col(), false);
            c.emplace_back("dbname", str_col(), false);
            c.emplace_back("schema", str_col(), false);
            c.emplace_back("relname", str_col(), true);
            c.emplace_back("refobjid", oid_col(), false);
            c.emplace_back("proargmatchers", str_col(), false);
            c.emplace_back("prorettype", str_col(), false);
            return c;
        }

        std::vector<column_definition_t> pg_settings_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("name", str_col(), /*not_null*/ true);
            c.emplace_back("setting", str_col(), /*not_null*/ true);
            return c;
        }

        std::vector<column_definition_t> pg_cast_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("oid", oid_col(), /*not_null*/ true);
            c.emplace_back("castsource", oid_col(), true);
            c.emplace_back("casttarget", oid_col(), true);
            // (castsource,casttarget) is the lookup key. castfunc is 0: cast functions have no pg_proc row.
            c.emplace_back("castfunc", oid_col(), true);
            c.emplace_back("castcontext", str_col(), true); // see catalog_codes.hpp::castcontext
            c.emplace_back("castmethod", str_col(), true);  // see catalog_codes.hpp::castmethod
            return c;
        }

        // One row per label of an enum type, as CREATE TYPE ... AS ENUM writes them.
        std::vector<column_definition_t> pg_enum_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("oid", oid_col(), /*not_null*/ true);
            c.emplace_back("enumtypid", oid_col(), true);
            c.emplace_back("enumsortorder", complex_logical_type{logical_type::FLOAT}, true);
            c.emplace_back("enumlabel", str_col(), true);
            return c;
        }

        // Empty: there are no range types. rngcanonical/rngsubdiff are regproc in PostgreSQL, stored the same way.
        std::vector<column_definition_t> pg_range_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("rngtypid", oid_col(), /*not_null*/ true);
            c.emplace_back("rngsubtype", oid_col(), true);
            c.emplace_back("rngmultitypid", oid_col(), true);
            c.emplace_back("rngcollation", oid_col(), true);
            c.emplace_back("rngsubopc", oid_col(), true);
            c.emplace_back("rngcanonical", oid_col(), true);
            c.emplace_back("rngsubdiff", oid_col(), true);
            return c;
        }

        std::vector<column_definition_t> pg_computed_column_columns() {
            std::vector<column_definition_t> c;
            c.emplace_back("relid", oid_col(),
                           true); // always relkind='g' (generated/computing)
            c.emplace_back("attoid", oid_col(), true);
            c.emplace_back("attname", str_col(), true);
            c.emplace_back("atttypid", oid_col(), true);
            c.emplace_back("atttypspec", str_col(), true); // mirrors pg_attribute.atttypspec
            c.emplace_back("attversion", i64_col(), true);
            c.emplace_back("attrefcount", i64_col(), true);
            return c;
        }
    } // namespace

    std::span<const system_table_def_t> all_system_tables() {
        // pg_database must come first — every catalog object is scoped to a database (seeded via
        // well_known_oid::main_database, manager_disk_t::bootstrap_system_tables_sync).
        static const std::array<system_table_def_t, 19> tables = []() {
            const oid_t pg_catalog = well_known_oid::pg_catalog_namespace;
            std::array<system_table_def_t, 19> defs{{
                {"pg_database", well_known_oid::pg_database_table, pg_catalog, relkind::regular, pg_database_columns()},
                {"pg_namespace",
                 well_known_oid::pg_namespace_table,
                 pg_catalog,
                 relkind::regular,
                 pg_namespace_columns()},
                // The pg_class and pg_attribute views present these with PostgreSQL's columns, the derived ones computed.
                {"pg_class_store", well_known_oid::pg_class_table, pg_catalog, relkind::regular, pg_class_columns()},
                {"pg_attribute_store",
                 well_known_oid::pg_attribute_table,
                 pg_catalog,
                 relkind::regular,
                 pg_attribute_columns()},
                {"pg_type", well_known_oid::pg_type_table, pg_catalog, relkind::regular, pg_type_columns()},
                {"pg_proc", well_known_oid::pg_proc_table, pg_catalog, relkind::regular, pg_proc_columns()},
                {"pg_depend", well_known_oid::pg_depend_table, pg_catalog, relkind::regular, pg_depend_columns()},
                // Key columns kept as attoids; the pg_constraint and pg_index views present them as attnums.
                {"pg_constraint_store",
                 well_known_oid::pg_constraint_table,
                 pg_catalog,
                 relkind::regular,
                 pg_constraint_columns()},
                {"pg_index_store", well_known_oid::pg_index_table, pg_catalog, relkind::regular, pg_index_columns()},
                {"pg_computed_column",
                 well_known_oid::pg_computed_column_table,
                 pg_catalog,
                 relkind::regular,
                 pg_computed_column_columns()},
                {"pg_sequence", well_known_oid::pg_sequence_table, pg_catalog, relkind::regular, pg_sequence_columns()},
                {"pg_rewrite", well_known_oid::pg_rewrite_table, pg_catalog, relkind::regular, pg_rewrite_columns()},
                {"pg_settings", well_known_oid::pg_settings_table, pg_catalog, relkind::regular, pg_settings_columns()},
                {"pg_cast", well_known_oid::pg_cast_table, pg_catalog, relkind::regular, pg_cast_columns()},
                {"pg_rewrite_ref",
                 well_known_oid::pg_rewrite_ref_table,
                 pg_catalog,
                 relkind::regular,
                 pg_rewrite_ref_columns()},
                {"pg_enum", well_known_oid::pg_enum_table, pg_catalog, relkind::regular, pg_enum_columns()},
                {"pg_range", well_known_oid::pg_range_table, pg_catalog, relkind::regular, pg_range_columns()},
                {"pg_attrdef", well_known_oid::pg_attrdef_table, pg_catalog, relkind::regular, pg_attrdef_columns()},
                {"pg_authid", well_known_oid::pg_authid_table, pg_catalog, relkind::regular, pg_authid_columns()},
            }};
            // oids have no arithmetic: the counters count, each number becomes an oid.
            std::uint32_t next_attoid = static_cast<unsigned>(FIRST_SYSTEM_ATTOID);
            for (auto& def : defs) {
                for (auto& column : def.columns) {
                    column.set_attoid(oid_t{next_attoid++});
                }
            }
            assert(oid_t{next_attoid} <= FIRST_USER_OID && "system attoids reached the user oid range");
            std::uint32_t next_row_type = static_cast<unsigned>(well_known_oid::FIRST_SYSTEM_ROW_TYPE);
            for (auto& def : defs) {
                switch (static_cast<unsigned>(def.relation_oid)) {
                    case static_cast<unsigned>(well_known_oid::pg_type_table):
                        def.row_type_oid = well_known_oid::pg_type_row_type;
                        def.row_array_oid = well_known_oid::pg_type_row_array_type;
                        break;
                    case static_cast<unsigned>(well_known_oid::pg_attribute_table):
                        def.row_type_oid = well_known_oid::pg_attribute_row_type;
                        def.row_array_oid = well_known_oid::pg_attribute_row_array_type;
                        break;
                    case static_cast<unsigned>(well_known_oid::pg_proc_table):
                        def.row_type_oid = well_known_oid::pg_proc_row_type;
                        def.row_array_oid = well_known_oid::pg_proc_row_array_type;
                        break;
                    case static_cast<unsigned>(well_known_oid::pg_class_table):
                        def.row_type_oid = well_known_oid::pg_class_row_type;
                        def.row_array_oid = well_known_oid::pg_class_row_array_type;
                        break;
                    default:
                        def.row_type_oid = oid_t{next_row_type++};
                        def.row_array_oid = oid_t{next_row_type++};
                        break;
                }
            }
            return defs;
        }();
        return tables;
    }

    const system_table_def_t* find_system_table(oid_t relation_oid) {
        for (const auto& t : all_system_tables()) {
            if (t.relation_oid == relation_oid) {
                return &t;
            }
        }
        return nullptr;
    }

    int64_t oid_column_of(oid_t relation_oid) {
        const auto* def = find_system_table(relation_oid);
        if (def == nullptr) {
            return -1;
        }
        for (std::size_t column = 0; column < def->columns.size(); ++column) {
            if (def->columns[column].name() == "oid") {
                return static_cast<int64_t>(column);
            }
        }
        return -1;
    }

    const system_table_def_t* find_system_table_by_name(std::string_view name) {
        for (const auto& def : all_system_tables()) {
            if (def.name == name) {
                return &def;
            }
        }
        return nullptr;
    }

    std::pmr::vector<oid_t> system_column_attoids(std::pmr::memory_resource* resource, oid_t relation_oid) {
        const auto* table = find_system_table(relation_oid);
        assert(table != nullptr && "system_column_attoids: not a system table");
        std::pmr::vector<oid_t> attoids(resource);
        attoids.reserve(table->columns.size());
        for (const auto& column : table->columns) {
            attoids.push_back(column.attoid());
        }
        return attoids;
    }

    // Flat-text type-spec grammar (recursive; scalar names match pg_type.typname):
    //   scalar → bool int1 int2 int4 int8 float4 float8 text timestamp bytea uuid
    //   numeric(w,s) | UNKNOWN(name) | LIST(inner) | ARRAY(inner,size) | MAP(key,val)
    //   STRUCT(name,f1:t1,...) | UNION(f1:t1,...) | VARIANT | ENUM:name:label=val,...

    static std::string_view scalar_type_to_name(types::logical_type lt) {
        using LT = types::logical_type;
        switch (lt) {
            case LT::BOOLEAN:
                return "bool";
            case LT::TINYINT:
                return "int1"; // no PG equivalent
            case LT::UTINYINT:
                return "uint1";
            case LT::SMALLINT:
                return "int2";
            case LT::USMALLINT:
                return "uint2";
            case LT::INTEGER:
                return "int4";
            case LT::UINTEGER:
                return "uint4";
            case LT::BIGINT:
                return "int8";
            case LT::UBIGINT:
                return "uint8";
            case LT::OID:
                return "oid";
            case LT::REGCLASS:
                return "regclass";
            case LT::REGTYPE:
                return "regtype";
            case LT::REGNAMESPACE:
                return "regnamespace";
            case LT::REGROLE:
                return "regrole";
            case LT::REGPROC:
                return "regproc";
            case LT::REGPROCEDURE:
                return "regprocedure";
            case LT::HUGEINT:
                return "int16"; // no PG equivalent
            case LT::UHUGEINT:
                return "uint16";
            case LT::FLOAT:
                return "float4";
            case LT::DOUBLE:
                return "float8";
            case LT::TEXT:
                return "text";
            case LT::TIMESTAMP:
                return "timestamp";
            case LT::TIMESTAMP_TZ:
                return "timestamptz";
            case LT::DATE:
                return "date";
            case LT::TIME:
                return "time";
            case LT::TIME_TZ:
                return "timetz";
            case LT::INTERVAL:
                return "interval";
            case LT::BLOB:
                return "bytea";
            case LT::UUID:
                return "uuid";
            default:
                return "";
        }
    }

    static types::logical_type scalar_name_to_type(std::string_view n) {
        using LT = types::logical_type;
        if (n == "bool")
            return LT::BOOLEAN;
        if (n == "int1")
            return LT::TINYINT;
        if (n == "uint1")
            return LT::UTINYINT;
        if (n == "int2")
            return LT::SMALLINT;
        if (n == "uint2")
            return LT::USMALLINT;
        if (n == "int4")
            return LT::INTEGER;
        if (n == "uint4")
            return LT::UINTEGER;
        if (n == "int8")
            return LT::BIGINT;
        if (n == "uint8")
            return LT::UBIGINT;
        if (n == "oid")
            return LT::OID;
        if (n == "regclass")
            return LT::REGCLASS;
        if (n == "regtype")
            return LT::REGTYPE;
        if (n == "regnamespace")
            return LT::REGNAMESPACE;
        if (n == "regrole")
            return LT::REGROLE;
        if (n == "regproc")
            return LT::REGPROC;
        if (n == "regprocedure")
            return LT::REGPROCEDURE;
        if (n == "int16")
            return LT::HUGEINT;
        if (n == "uint16")
            return LT::UHUGEINT;
        if (n == "float4")
            return LT::FLOAT;
        if (n == "float8")
            return LT::DOUBLE;
        if (n == "text")
            return LT::TEXT;
        if (n == "timestamp")
            return LT::TIMESTAMP;
        if (n == "timestamptz")
            return LT::TIMESTAMP_TZ;
        if (n == "date")
            return LT::DATE;
        if (n == "time")
            return LT::TIME;
        if (n == "timetz")
            return LT::TIME_TZ;
        if (n == "interval")
            return LT::INTERVAL;
        if (n == "bytea")
            return LT::BLOB;
        if (n == "uuid")
            return LT::UUID;
        // Aliases: names a type answers to that are not its pg_type row.
        if (n == "timestamp with time zone")
            return LT::TIMESTAMP_TZ;
        if (n == "time with time zone")
            return LT::TIME_TZ;
        if (n == "double precision")
            return LT::DOUBLE;
        if (n == "int")
            return LT::INTEGER;
        if (n == "hugeint")
            return LT::HUGEINT;
        if (n == "utinyint")
            return LT::UTINYINT;
        if (n == "usmallint")
            return LT::USMALLINT;
        if (n == "uinteger" || n == "uint")
            return LT::UINTEGER;
        if (n == "ubigint")
            return LT::UBIGINT;
        if (n == "uhugeint")
            return LT::UHUGEINT;
        if (n == "bpchar" || n == "name")
            return LT::TEXT;
        if (n == "string")
            return LT::TEXT;
        if (n == "blob")
            return LT::BLOB;
        if (n == "boolean")
            return LT::BOOLEAN;
        if (n == "integer")
            return LT::INTEGER;
        if (n == "bigint")
            return LT::BIGINT;
        if (n == "double")
            return LT::DOUBLE;
        if (n == "float")
            return LT::FLOAT;
        if (n == "smallint")
            return LT::SMALLINT;
        if (n == "tinyint")
            return LT::TINYINT;
        if (n == "varchar")
            return LT::TEXT;
        if (n == "int8_t")
            return LT::BIGINT; // BIGINT keyword in parser/gram.y
        return LT::UNKNOWN;
    }

    // Bounded, not unlimited: a deeply nested LIST would blow the stack, and an unbounded writer
    // produces rows its own reader refuses forever.
    static constexpr uint32_t MAX_FLAT_SPEC_DEPTH = 64; // must match type_spec_codec.cpp's MAX_SPEC_DEPTH

    static std::string encode_type_nested(const types::complex_logical_type& t, uint32_t depth);

    // Two encoders write the same column type: the binary codec's gate (gate_persistable_type,
    // validate_logical_plan.cpp) decides refusal, but atttypspec/typdefspec on disk comes from
    // this flat codec — wherever the gate refuses, this must emit kFlatUnpersistable too, or an
    // approved column silently rehydrates as a different type.
    static constexpr std::string_view kFlatUnpersistable = "!unpersistable";

    static std::string flat_unpersistable(types::logical_type lt) {
        return std::string{kFlatUnpersistable} + "(" + std::to_string(static_cast<int>(lt)) + ")";
    }

    // Mirrors type_spec_codec.cpp's checked_extension: an absent or GENERIC extension must not be
    // dereferenced here — that crashes or writes garbage.
    static const types::logical_type_extension*
    checked_flat_extension(const types::complex_logical_type& t,
                           types::logical_type_extension::extension_type expected) {
        const auto* ext = t.extension();
        return (ext != nullptr && ext->type() == expected) ? ext : nullptr;
    }

    // Plain scalars with no pg_type name get whitelisted as BUILTIN(<logical_type>) instead of falling
    // through to UNKNOWN(<number>) and rehydrating as a named type
    // (encoder_domains::every_plain_scalar_the_gate_blesses_survives_the_flat_writer pins it).
    static bool is_nameless_flat_builtin(types::logical_type lt) {
        using LT = types::logical_type;
        switch (lt) {
            case LT::NA:
            case LT::ANY:
            case LT::BIT:
            case LT::INTEGER_LITERAL:
            case LT::POINTER:
            case LT::VALIDITY:
                return true;
            default:
                return false;
        }
    }

    // Names with one of the format's own delimiters ( ) , : = are backslash-escaped so they
    // can't corrupt the spec; any other backslash is a loud refusal, never a silent rename.
    static bool flat_name_needs_escape(char c) {
        return c == '\\' || c == '(' || c == ')' || c == ',' || c == ':' || c == '=';
    }

    static std::string escape_flat_name(std::string_view name) {
        std::string out;
        out.reserve(name.size());
        for (char c : name) {
            if (flat_name_needs_escape(c)) {
                out += '\\';
            }
            out += c;
        }
        return out;
    }

    static std::string encode_type_nested(const types::complex_logical_type& t, uint32_t depth) {
        using LT = types::logical_type;
        if (depth > MAX_FLAT_SPEC_DEPTH) {
            return flat_unpersistable(t.type());
        }
        auto sn = scalar_type_to_name(t.type());
        if (!sn.empty())
            return std::string(sn);
        if (is_nameless_flat_builtin(t.type())) {
            return "BUILTIN(" + std::to_string(static_cast<int>(t.type())) + ")";
        }

        if (t.type() == LT::DECIMAL) {
            const auto* ext = checked_flat_extension(t, types::logical_type_extension::extension_type::DECIMAL);
            if (ext == nullptr) {
                return flat_unpersistable(t.type());
            }
            const auto* dec = static_cast<const types::decimal_logical_type_extension*>(ext);
            return "numeric(" + std::to_string(static_cast<unsigned>(dec->width())) + "," +
                   std::to_string(static_cast<unsigned>(dec->scale())) + ")";
        }
        if (t.type() == LT::UNKNOWN) { // bare UNKNOWN gets no name; GENERIC's alias() is a column name, not this
            const auto* ext = checked_flat_extension(t, types::logical_type_extension::extension_type::UNKNOWN);
            if (ext == nullptr) {
                return "UNKNOWN()";
            }
            return "UNKNOWN(" +
                   escape_flat_name(static_cast<const types::unknown_logical_type_extension*>(ext)->type_name()) + ")";
        }
        if (t.type() == LT::LIST) {
            const auto* ext = checked_flat_extension(t, types::logical_type_extension::extension_type::LIST);
            if (ext == nullptr) {
                return flat_unpersistable(t.type());
            }
            return "LIST(" +
                   encode_type_nested(static_cast<const types::list_logical_type_extension*>(ext)->node(), depth + 1) +
                   ")";
        }
        if (t.type() == LT::ARRAY) {
            const auto* raw = checked_flat_extension(t, types::logical_type_extension::extension_type::ARRAY);
            if (raw == nullptr) {
                return flat_unpersistable(t.type());
            }
            const auto* ext = static_cast<const types::array_logical_type_extension*>(raw);
            return "ARRAY(" + encode_type_nested(ext->internal_type(), depth + 1) + "," + std::to_string(ext->size()) +
                   ")";
        }
        if (t.type() == LT::MAP) {
            const auto* raw = checked_flat_extension(t, types::logical_type_extension::extension_type::MAP);
            if (raw == nullptr) {
                return flat_unpersistable(t.type());
            }
            const auto* ext = static_cast<const types::map_logical_type_extension*>(raw);
            return "MAP(" + encode_type_nested(ext->key(), depth + 1) + "," +
                   encode_type_nested(ext->value(), depth + 1) + ")";
        }
        if (t.type() == LT::STRUCT) {
            const auto* raw = checked_flat_extension(t, types::logical_type_extension::extension_type::STRUCT);
            if (raw == nullptr) {
                return flat_unpersistable(t.type());
            }
            const auto* ext = static_cast<const types::struct_logical_type_extension*>(raw);
            std::string out = "STRUCT(" + escape_flat_name(ext->type_name());
            for (const auto& f : ext->child_types()) {
                out += ',';
                out += escape_flat_name(f.alias());
                out += ':';
                out += encode_type_nested(f, depth + 1);
            }
            out += ')';
            return out;
        }
        if (t.type() == LT::UNION) {
            const auto* raw = checked_flat_extension(t, types::logical_type_extension::extension_type::STRUCT);
            if (raw == nullptr) {
                return flat_unpersistable(t.type());
            }
            // child_types()[0] is the hidden UTINYINT tag create_union() prepends; members start at [1].
            const auto& children = static_cast<const types::struct_logical_type_extension*>(raw)->child_types();
            if (children.empty() || children.front().type() != LT::UTINYINT) {
                return flat_unpersistable(t.type());
            }
            std::string out = "UNION(";
            bool first = true;
            for (size_t i = 1; i < children.size(); ++i) {
                if (!first)
                    out += ',';
                first = false;
                out += escape_flat_name(children[i].alias());
                out += ':';
                out += encode_type_nested(children[i], depth + 1);
            }
            out += ')';
            return out;
        }
        if (t.type() == LT::VARIANT) {
            // create_variant() rebuilds the fixed layout on decode, so no payload is written.
            if (checked_flat_extension(t, types::logical_type_extension::extension_type::STRUCT) == nullptr) {
                return flat_unpersistable(t.type());
            }
            return "VARIANT";
        }
        return flat_unpersistable(t.type()); // malformed ENUM or USER/TABLE/FUNCTION/LAMBDA/INVALID
    }

    // No-exceptions error channel: first failure wins; without it, unreadable input collapses
    // into UNKNOWN, the same value that means "named user-type reference".
    struct flat_parse_ctx_t {
        std::string_view s;
        size_t pos = 0;
        bool failed = false;
        std::string what;

        void fail(std::string reason) {
            if (!failed) {
                failed = true;
                what = std::move(reason);
                what += " (at offset ";
                what += std::to_string(pos);
                what += ")";
            }
        }
        bool expect(char c, const char* inside) {
            if (failed) {
                return false;
            }
            if (pos >= s.size() || s[pos] != c) {
                fail(std::string{"type spec: expected '"} + c + "' in " + inside);
                return false;
            }
            ++pos;
            return true;
        }
    };

    static types::complex_logical_type
    parse_flat_type(std::pmr::memory_resource* resource, flat_parse_ctx_t& ctx, uint32_t depth);

    static std::string read_token(std::string_view s, size_t& pos) { // backslash is literal here
        size_t start = pos;
        while (pos < s.size() && s[pos] != '(' && s[pos] != ')' && s[pos] != ',' && s[pos] != ':') {
            ++pos;
        }
        return std::string{s.substr(start, pos - start)};
    }

    static std::string read_name_token(flat_parse_ctx_t& ctx) { // `\c` yields c; other backslashes fail the context
        std::string out;
        while (ctx.pos < ctx.s.size() && ctx.s[ctx.pos] != '(' && ctx.s[ctx.pos] != ')' && ctx.s[ctx.pos] != ',' &&
               ctx.s[ctx.pos] != ':') {
            char c = ctx.s[ctx.pos];
            if (c == '\\') {
                if (ctx.pos + 1 >= ctx.s.size() || !flat_name_needs_escape(ctx.s[ctx.pos + 1])) {
                    ctx.fail("type spec: malformed escape in a name");
                    return out;
                }
                c = ctx.s[ctx.pos + 1];
                ++ctx.pos;
            }
            out += c;
            ++ctx.pos;
        }
        return out;
    }

    static size_t find_unescaped(std::string_view s, char target, size_t from) {
        for (size_t i = from; i < s.size(); ++i) {
            if (s[i] == '\\') {
                ++i;
                continue;
            }
            if (s[i] == target) {
                return i;
            }
        }
        return std::string_view::npos;
    }

    static bool unescape_flat_name(std::string_view in, std::string& out) {
        out.clear();
        out.reserve(in.size());
        for (size_t i = 0; i < in.size(); ++i) {
            char c = in[i];
            if (c == '\\') {
                if (i + 1 >= in.size() || !flat_name_needs_escape(in[i + 1])) {
                    return false;
                }
                c = in[++i];
            }
            out += c;
        }
        return true;
    }

    // from_chars stops at the first unusable char and still succeeds, so "12x" would read as 12.
    template<typename Int>
    static bool read_whole_int(const std::string& tok, Int& out) {
        const auto [ptr, ec] = std::from_chars(tok.data(), tok.data() + tok.size(), out);
        return ec == std::errc{} && ptr == tok.data() + tok.size();
    }

    static types::complex_logical_type
    parse_flat_type(std::pmr::memory_resource* resource, flat_parse_ctx_t& ctx, uint32_t depth) {
        using LT = types::logical_type;
        const auto unknown = [] { return types::complex_logical_type{LT::UNKNOWN}; };
        if (ctx.failed) {
            return unknown();
        }
        if (depth > MAX_FLAT_SPEC_DEPTH) {
            ctx.fail("type spec: nesting exceeds the depth window shared with the binary codec");
            return unknown();
        }
        std::string name = read_token(ctx.s, ctx.pos);

        if (ctx.pos >= ctx.s.size() || ctx.s[ctx.pos] != '(') {
            if (name == "VARIANT") {
                return types::complex_logical_type::create_variant(resource);
            }
            auto lt = scalar_name_to_type(name);
            if (lt != LT::UNKNOWN) {
                return types::complex_logical_type{lt};
            }
            // named user-type references are always written as "UNKNOWN(name)", never bare
            ctx.fail("type spec: unrecognised type name '" + name + "'");
            return unknown();
        }
        ++ctx.pos; // consume '('

        if (name == "numeric" || name == "DECIMAL") { // "DECIMAL" pinned by decimal_with_old_name_compat
            const std::string w = read_token(ctx.s, ctx.pos);
            if (!ctx.expect(',', "numeric(width,scale)")) {
                return unknown();
            }
            const std::string sc = read_token(ctx.s, ctx.pos);
            if (!ctx.expect(')', "numeric(width,scale)")) {
                return unknown();
            }
            int wv{};
            int scv{};
            if (!read_whole_int(w, wv) || !read_whole_int(sc, scv)) {
                ctx.fail("type spec: numeric width/scale is not a number");
                return unknown();
            }
            // range-check before narrowing — "numeric(256,0)" would otherwise wrap to DECIMAL(0,0)
            if (wv < 0 || scv < 0 || wv > types::DECIMAL_MAX_WIDTH || scv > types::DECIMAL_MAX_WIDTH) {
                ctx.fail("type spec: numeric(" + w + "," + sc + ") is outside the DECIMAL window");
                return unknown();
            }
            auto decimal = types::complex_logical_type::create_decimal(resource,
                                                                       static_cast<uint8_t>(wv),
                                                                       static_cast<uint8_t>(scv));
            if (decimal.has_error()) {
                ctx.fail(std::string{"type spec: "} + decimal.error().what.c_str());
                return unknown();
            }
            return std::move(decimal.value());
        }
        if (name == "UNKNOWN") {
            std::string tname = read_name_token(ctx);
            if (!ctx.expect(')', "UNKNOWN(name)")) {
                return unknown();
            }
            // bare form mirrors has_type_name=0; create_unknown("") is a DIFFERENT value (operator==)
            if (tname.empty()) {
                return unknown();
            }
            return types::complex_logical_type::create_unknown(tname);
        }
        if (name == "BUILTIN") { // whitelisted on read too — an arbitrary number could hand back FUNCTION
            const std::string tok = read_token(ctx.s, ctx.pos);
            if (!ctx.expect(')', "BUILTIN(type)")) {
                return unknown();
            }
            unsigned int raw{};
            if (!read_whole_int(tok, raw) || raw > 255) {
                ctx.fail("type spec: BUILTIN(" + tok + ") is not a logical_type number");
                return unknown();
            }
            const auto lt = static_cast<LT>(static_cast<uint8_t>(raw));
            if (!is_nameless_flat_builtin(lt)) {
                ctx.fail("type spec: BUILTIN(" + tok + ") is not one this codec writes");
                return unknown();
            }
            return types::complex_logical_type{lt};
        }
        if (name == "LIST") {
            auto inner = parse_flat_type(resource, ctx, depth + 1);
            if (!ctx.expect(')', "LIST(inner)")) {
                return unknown();
            }
            return types::complex_logical_type::create_list(inner);
        }
        if (name == "ARRAY") {
            auto inner = parse_flat_type(resource, ctx, depth + 1);
            if (!ctx.expect(',', "ARRAY(inner,size)")) {
                return unknown();
            }
            const std::string sz = read_token(ctx.s, ctx.pos);
            if (!ctx.expect(')', "ARRAY(inner,size)")) {
                return unknown();
            }
            unsigned long long sv{};
            if (!read_whole_int(sz, sv)) {
                ctx.fail("type spec: ARRAY size is not a number");
                return unknown();
            }
            return types::complex_logical_type::create_array(inner, sv);
        }
        if (name == "MAP") {
            auto key = parse_flat_type(resource, ctx, depth + 1);
            if (!ctx.expect(',', "MAP(key,value)")) {
                return unknown();
            }
            auto val = parse_flat_type(resource, ctx, depth + 1);
            if (!ctx.expect(')', "MAP(key,value)")) {
                return unknown();
            }
            return types::complex_logical_type::create_map(resource, key, val);
        }
        if (name == "STRUCT") {
            std::string struct_name = read_name_token(ctx);
            std::pmr::vector<types::complex_logical_type> fields(resource);
            while (!ctx.failed && ctx.pos < ctx.s.size() && ctx.s[ctx.pos] == ',') {
                ++ctx.pos;
                std::string fname = read_name_token(ctx);
                if (!ctx.expect(':', "STRUCT field")) {
                    return unknown();
                }
                auto ftype = parse_flat_type(resource, ctx, depth + 1);
                ftype.set_alias(fname);
                fields.push_back(std::move(ftype));
            }
            if (!ctx.expect(')', "STRUCT(name,fields...)")) {
                return unknown();
            }
            return types::complex_logical_type::create_struct(struct_name, fields);
        }
        if (name == "UNION") {
            std::pmr::vector<types::complex_logical_type> fields(resource);
            if (ctx.pos < ctx.s.size() && ctx.s[ctx.pos] != ')') {
                std::string fname = read_name_token(ctx);
                if (!ctx.expect(':', "UNION member")) {
                    return unknown();
                }
                auto ftype = parse_flat_type(resource, ctx, depth + 1);
                ftype.set_alias(fname);
                fields.push_back(std::move(ftype));
            }
            while (!ctx.failed && ctx.pos < ctx.s.size() && ctx.s[ctx.pos] == ',') {
                ++ctx.pos;
                std::string fname = read_name_token(ctx);
                if (!ctx.expect(':', "UNION member")) {
                    return unknown();
                }
                auto ftype = parse_flat_type(resource, ctx, depth + 1);
                ftype.set_alias(fname);
                fields.push_back(std::move(ftype));
            }
            if (!ctx.expect(')', "UNION(members...)")) {
                return unknown();
            }
            return types::complex_logical_type::create_union(std::move(fields));
        }
        ctx.fail("type spec: unrecognised type keyword '" + name + "'");
        return unknown();
    }

    std::string encode_type_spec(const types::complex_logical_type& t) {
        using LT = types::logical_type;
        if (builtin_type_to_oid(t.type()) != INVALID_OID) { // every builtin scalar goes specless
            return "";
        }
        // ENUM flat format: "ENUM:type_name:label0=val0,...", escape_flat_name-escaped.
        if (t.type() == LT::ENUM) {
            // An absent or GENERIC extension here is corruption, not a value to static_cast as ENUM.
            const auto* ext = checked_flat_extension(t, types::logical_type_extension::extension_type::ENUM);
            if (ext == nullptr) {
                return flat_unpersistable(t.type());
            }
            const auto* enum_ext = static_cast<const types::enum_logical_type_extension*>(ext);
            std::string out = "ENUM:";
            out += escape_flat_name(enum_ext->type_name());
            out += ':';
            bool first = true;
            for (const auto& entry : enum_ext->entries()) {
                if (!first)
                    out += ',';
                first = false;
                out += escape_flat_name(entry.label);
                out += '=';
                out += std::to_string(entry.value);
            }
            return out;
        }
        return encode_type_nested(t, 0);
    }

    core::result_wrapper_t<types::complex_logical_type> decode_type_spec(std::pmr::memory_resource* resource,
                                                                         std::string_view spec) {
        using LT = types::logical_type;
        if (spec.empty()) { // builtin scalar stored without one — caller reconstructs from atttypid
            return types::complex_logical_type{LT::UNKNOWN};
        }
        const auto corrupt = [resource](const std::string& what) {
            return core::error_t{core::error_code_t::data_corruption, std::pmr::string{what.c_str(), resource}};
        };
        if (spec.size() >= 5 && spec.compare(0, 5, "ENUM:") == 0) { // live format, not a legacy shim
            auto rest = spec.substr(5);
            auto colon = find_unescaped(rest, ':', 0);
            if (colon == std::string_view::npos) { // the encoder always writes this ':', even for zero entries
                return corrupt("type spec: ENUM without an entry-list separator");
            }
            std::string name;
            if (!unescape_flat_name(rest.substr(0, colon), name)) {
                return corrupt("type spec: malformed escape in an ENUM name");
            }
            std::vector<components::types::enum_entry_t> entries;
            auto entries_str = rest.substr(colon + 1);
            if (!entries_str.empty()) {
                std::size_t i = 0;
                for (;;) { // visits the empty token behind a trailing ',' too (parse_oid_csv's truncation trap)
                    const std::size_t comma = find_unescaped(entries_str, ',', i);
                    const std::string_view token =
                        entries_str.substr(i, (comma == std::string_view::npos ? entries_str.size() : comma) - i);
                    const std::size_t eq = find_unescaped(token, '=', 0);
                    if (eq == std::string_view::npos) {
                        return corrupt("type spec: ENUM entry without '='");
                    }
                    std::string label;
                    if (!unescape_flat_name(token.substr(0, eq), label)) {
                        return corrupt("type spec: malformed escape in an ENUM label");
                    }
                    const auto val_str = token.substr(eq + 1);
                    int v{};
                    const auto [vp, vec_] = std::from_chars(val_str.data(), val_str.data() + val_str.size(), v);
                    if (vec_ != std::errc{} || vp != val_str.data() + val_str.size()) {
                        return corrupt("type spec: ENUM entry value is not a number");
                    }
                    entries.push_back(components::types::enum_entry_t{std::move(label), v});
                    if (comma == std::string_view::npos) {
                        break;
                    }
                    i = comma + 1;
                }
            }
            return components::types::complex_logical_type::create_enum(name, std::move(entries));
        }
        flat_parse_ctx_t ctx{spec, 0, false, std::string{}}; // no catch(...): would swallow everything into UNKNOWN
        auto parsed = parse_flat_type(resource, ctx, 0);
        if (ctx.failed) {
            return corrupt(ctx.what);
        }
        if (ctx.pos != spec.size()) {
            return corrupt("type spec: trailing bytes after a complete type (at offset " + std::to_string(ctx.pos) +
                           ")");
        }
        return parsed;
    }

    std::string encode_proargmatchers(std::span<const components::compute::parameter_type> parameters) {
        std::string out;
        for (size_t i = 0; i < parameters.size(); ++i) {
            if (i > 0)
                out += '|';
            const auto& parameter = parameters[i];
            if (parameter.is_array_of()) {
                out += "a:";
                out += std::to_string(static_cast<int>(parameter.id()));
                continue;
            }
            if (!parameter.is_variable()) {
                out += "e:";
                out += std::to_string(static_cast<int>(parameter.type().type()));
                continue;
            }
            out += "v:";
            out += std::to_string(static_cast<int>(parameter.id()));
            const auto& admissible = parameter.admissible();
            for (size_t j = 0; j < admissible.size(); ++j) {
                out += j > 0 ? ',' : ':';
                out += std::to_string(static_cast<int>(admissible[j].type()));
            }
        }
        return out;
    }

    core::result_wrapper_t<std::pmr::vector<components::compute::parameter_type>>
    decode_proargmatchers(std::pmr::memory_resource* resource, std::string_view text) {
        using components::compute::parameter_type;
        std::pmr::vector<parameter_type> out{resource};
        const auto corrupt = [resource, text]() {
            return core::error_t{
                core::error_code_t::data_corruption,
                std::pmr::string{"pg_proc.proargmatchers \"" + std::string{text} + "\" is outside its grammar",
                                 resource}};
        };
        const auto number = [](std::string_view digits, int& value) {
            const auto [end, ec] = std::from_chars(digits.data(), digits.data() + digits.size(), value);
            return ec == std::errc{} && end == digits.data() + digits.size();
        };
        if (text.empty()) {
            return out;
        }
        std::size_t start = 0;
        while (start <= text.size()) {
            const auto bar = text.find('|', start);
            const auto item = text.substr(start, bar == std::string_view::npos ? std::string_view::npos : bar - start);
            if (item.size() < 3 || item[1] != ':') {
                return corrupt();
            }
            if (item[0] == 'e') {
                int type = 0;
                if (!number(item.substr(2), type)) {
                    return corrupt();
                }
                out.push_back(
                    parameter_type::exact(types::complex_logical_type{static_cast<types::logical_type>(type)}));
            } else if (item[0] == 'a') {
                int id = 0;
                if (!number(item.substr(2), id)) {
                    return corrupt();
                }
                out.push_back(parameter_type::array_of(static_cast<parameter_type::variable_id>(id)));
            } else if (item[0] == 'v') {
                const auto rest = item.substr(2);
                const auto colon = rest.find(':');
                int id = 0;
                if (!number(rest.substr(0, colon), id)) {
                    return corrupt();
                }
                std::pmr::vector<types::complex_logical_type> admissible{resource};
                if (colon != std::string_view::npos) {
                    auto list = rest.substr(colon + 1);
                    while (true) {
                        const auto comma = list.find(',');
                        int type = 0;
                        if (!number(list.substr(0, comma), type)) {
                            return corrupt();
                        }
                        admissible.emplace_back(static_cast<types::logical_type>(type));
                        if (comma == std::string_view::npos) {
                            break;
                        }
                        list = list.substr(comma + 1);
                    }
                }
                out.push_back(
                    parameter_type::variable(static_cast<parameter_type::variable_id>(id), std::move(admissible)));
            } else {
                return corrupt();
            }
            if (bar == std::string_view::npos) {
                break;
            }
            start = bar + 1;
        }
        return out;
    }

    std::string encode_prorettype(std::span<const components::compute::output_type> outputs) {
        using K = components::compute::output_type::kind_t;
        std::string out;
        for (size_t i = 0; i < outputs.size(); ++i) {
            if (i > 0)
                out += ',';
            const auto& o = outputs[i];
            switch (o.kind()) {
                case K::fixed_value:
                    out += "f:";
                    out += std::to_string(static_cast<int>(o.fixed_value().type()));
                    break;
                case K::same_type_at_index:
                    out += "s:";
                    out += std::to_string(o.input_index());
                    break;
                case K::custom:
                    // Not introspectable (shape comes via prouid → function_registry); "s:0"
                    // would falsely claim a same-type-as-arg-0 contract, and computed(...)
                    // outputs are pinned legal behaviour (integration test_udfs), so refusing isn't an option.
                    out += 'c';
                    break;
            }
        }
        return out;
    }

    std::string_view logical_type_to_pg_name(types::logical_type t) noexcept { return scalar_type_to_name(t); }

    oid_t builtin_array_type_oid(types::logical_type type) noexcept {
        using LT = types::logical_type;
        namespace ns = well_known_oid;
        switch (type) {
            case LT::BOOLEAN:
                return ns::boolean_array_type;
            case LT::BLOB:
                return ns::blob_array_type;
            case LT::SMALLINT:
                return ns::int16_array_type;
            case LT::INTEGER:
                return ns::int32_array_type;
            case LT::TEXT:
                return ns::string_array_type;
            case LT::BIGINT:
                return ns::int64_array_type;
            case LT::FLOAT:
                return ns::float32_array_type;
            case LT::DOUBLE:
                return ns::float64_array_type;
            case LT::OID:
                return ns::oid_array_type;
            case LT::REGCLASS:
                return ns::regclass_array_type;
            case LT::REGTYPE:
                return ns::regtype_array_type;
            case LT::REGNAMESPACE:
                return ns::regnamespace_array_type;
            case LT::REGROLE:
                return ns::regrole_array_type;
            case LT::REGPROC:
                return ns::regproc_array_type;
            case LT::REGPROCEDURE:
                return ns::regprocedure_array_type;
            case LT::TIMESTAMP:
                return ns::timestamp_array_type;
            case LT::DATE:
                return ns::date_array_type;
            case LT::TIME:
                return ns::time_array_type;
            case LT::TIMESTAMP_TZ:
                return ns::timestamp_tz_array_type;
            case LT::INTERVAL:
                return ns::interval_array_type;
            case LT::DECIMAL:
                return ns::numeric_array_type;
            case LT::TIME_TZ:
                return ns::time_tz_array_type;
            case LT::UUID:
                return ns::uuid_array_type;
            case LT::TINYINT:
                return ns::int8_array_type;
            case LT::UTINYINT:
                return ns::uint8_array_type;
            case LT::USMALLINT:
                return ns::uint16_array_type;
            case LT::UINTEGER:
                return ns::uint32_array_type;
            case LT::UBIGINT:
                return ns::uint64_array_type;
            case LT::HUGEINT:
                return ns::int128_array_type;
            case LT::UHUGEINT:
                return ns::uint128_array_type;
            default:
                return INVALID_OID;
        }
    }

    pg_attribute_type_t pg_attribute_type_of(const types::complex_logical_type& type, oid_t resolved_typid) {
        using LT = types::logical_type;
        pg_attribute_type_t out;
        const types::complex_logical_type* element = &type;
        while (element->type() == LT::LIST || element->type() == LT::ARRAY) {
            ++out.attndims;
            element = &element->child_type();
        }
        if (element->type() == LT::DECIMAL) {
            if (const auto* decimal = element->extension_as<types::decimal_logical_type_extension>()) {
                constexpr std::int32_t varhdrsz = 4;
                out.atttypmod = ((static_cast<std::int32_t>(decimal->width()) << 16) |
                                 static_cast<std::int32_t>(decimal->scale())) +
                                varhdrsz;
            }
        }
        if (out.attndims > 0) {
            out.atttypid = builtin_array_type_oid(element->type());
            return out;
        }
        if (resolved_typid != INVALID_OID) {
            out.atttypid = resolved_typid;
        } else if (element->type() == LT::DECIMAL) {
            out.atttypid = well_known_oid::numeric_type;
        } else {
            out.atttypid = builtin_type_to_oid(element->type());
        }
        return out;
    }

    pg_type_attributes_t array_pg_type_attributes(oid_t typelem) noexcept {
        return {-1, false, typtype::base, typcategory::array, INVALID_OID, typelem, INVALID_OID};
    }

    pg_type_attributes_t pg_type_attributes_of(types::logical_type type, oid_t typrelid) noexcept {
        using LT = types::logical_type;
        const auto base = [type](std::int16_t typlen, bool typbyval, char typcategory) {
            return pg_type_attributes_t{typlen,
                                        typbyval,
                                        typtype::base,
                                        typcategory,
                                        INVALID_OID,
                                        INVALID_OID,
                                        builtin_array_type_oid(type)};
        };
        switch (type) {
            case LT::BOOLEAN:
                return base(1, true, typcategory::boolean);
            case LT::TINYINT:
            case LT::UTINYINT:
                return base(1, true, typcategory::numeric);
            case LT::SMALLINT:
            case LT::USMALLINT:
                return base(2, true, typcategory::numeric);
            case LT::INTEGER:
            case LT::UINTEGER:
            case LT::OID:
            case LT::REGCLASS:
            case LT::REGTYPE:
            case LT::REGNAMESPACE:
            case LT::REGROLE:
            case LT::REGPROC:
            case LT::REGPROCEDURE:
            case LT::FLOAT:
                return base(4, true, typcategory::numeric);
            case LT::BIGINT:
            case LT::UBIGINT:
            case LT::DOUBLE:
                return base(8, true, typcategory::numeric);
            case LT::HUGEINT:
            case LT::UHUGEINT:
                return base(16, false, typcategory::numeric);
            case LT::DECIMAL:
                return base(-1, false, typcategory::numeric);
            case LT::TEXT:
                return base(-1, false, typcategory::string);
            case LT::BLOB:
                return base(-1, false, typcategory::user_defined);
            case LT::UUID:
                return base(16, false, typcategory::user_defined);
            case LT::DATE:
                return base(4, true, typcategory::datetime);
            case LT::TIME:
            case LT::TIMESTAMP:
            case LT::TIMESTAMP_TZ:
                return base(8, true, typcategory::datetime);
            case LT::TIME_TZ:
                return base(12, false, typcategory::datetime);
            case LT::INTERVAL:
                return base(16, false, typcategory::timespan);
            case LT::ENUM:
                return {4, true, typtype::enumeration, typcategory::enumeration, INVALID_OID, INVALID_OID, INVALID_OID};
            case LT::STRUCT:
                return {-1, false, typtype::composite, typcategory::composite, typrelid, INVALID_OID, INVALID_OID};
            default:
                std::abort();
        }
    }

    types::logical_type oid_to_builtin_type(oid_t oid) noexcept {
        using LT = types::logical_type;
        namespace ns = well_known_oid;
        switch (static_cast<unsigned>(oid)) {
            case static_cast<unsigned>(ns::boolean_type):
                return LT::BOOLEAN;
            case static_cast<unsigned>(ns::int8_type):
                return LT::TINYINT;
            case static_cast<unsigned>(ns::uint8_type):
                return LT::UTINYINT;
            case static_cast<unsigned>(ns::int16_type):
                return LT::SMALLINT;
            case static_cast<unsigned>(ns::uint16_type):
                return LT::USMALLINT;
            case static_cast<unsigned>(ns::int32_type):
                return LT::INTEGER;
            case static_cast<unsigned>(ns::uint32_type):
                return LT::UINTEGER;
            case static_cast<unsigned>(ns::int64_type):
                return LT::BIGINT;
            case static_cast<unsigned>(ns::uint64_type):
                return LT::UBIGINT;
            case static_cast<unsigned>(ns::int128_type):
                return LT::HUGEINT;
            case static_cast<unsigned>(ns::uint128_type):
                return LT::UHUGEINT;
            case static_cast<unsigned>(ns::float32_type):
                return LT::FLOAT;
            case static_cast<unsigned>(ns::float64_type):
                return LT::DOUBLE;
            case static_cast<unsigned>(ns::string_type):
                return LT::TEXT;
            case static_cast<unsigned>(ns::oid_type):
                return LT::OID;
            case static_cast<unsigned>(ns::regclass_type):
                return LT::REGCLASS;
            case static_cast<unsigned>(ns::regtype_type):
                return LT::REGTYPE;
            case static_cast<unsigned>(ns::regnamespace_type):
                return LT::REGNAMESPACE;
            case static_cast<unsigned>(ns::regrole_type):
                return LT::REGROLE;
            case static_cast<unsigned>(ns::regproc_type):
                return LT::REGPROC;
            case static_cast<unsigned>(ns::regprocedure_type):
                return LT::REGPROCEDURE;
            case static_cast<unsigned>(ns::timestamp_type):
                return LT::TIMESTAMP;
            case static_cast<unsigned>(ns::timestamp_tz_type):
                return LT::TIMESTAMP_TZ;
            case static_cast<unsigned>(ns::date_type):
                return LT::DATE;
            case static_cast<unsigned>(ns::time_type):
                return LT::TIME;
            case static_cast<unsigned>(ns::time_tz_type):
                return LT::TIME_TZ;
            case static_cast<unsigned>(ns::interval_type):
                return LT::INTERVAL;
            case static_cast<unsigned>(ns::blob_type):
                return LT::BLOB;
            case static_cast<unsigned>(ns::uuid_type):
                return LT::UUID;
            default:
                return LT::UNKNOWN;
        }
    }

    oid_t builtin_type_to_oid(types::logical_type lt) noexcept {
        using LT = types::logical_type;
        namespace ns = well_known_oid;
        switch (lt) {
            case LT::BOOLEAN:
                return ns::boolean_type;
            case LT::TINYINT:
                return ns::int8_type;
            case LT::UTINYINT:
                return ns::uint8_type;
            case LT::SMALLINT:
                return ns::int16_type;
            case LT::USMALLINT:
                return ns::uint16_type;
            case LT::INTEGER:
                return ns::int32_type;
            case LT::UINTEGER:
                return ns::uint32_type;
            case LT::BIGINT:
                return ns::int64_type;
            case LT::UBIGINT:
                return ns::uint64_type;
            case LT::HUGEINT:
                return ns::int128_type;
            case LT::UHUGEINT:
                return ns::uint128_type;
            case LT::FLOAT:
                return ns::float32_type;
            case LT::DOUBLE:
                return ns::float64_type;
            case LT::TEXT:
                return ns::string_type;
            case LT::OID:
                return ns::oid_type;
            case LT::REGCLASS:
                return ns::regclass_type;
            case LT::REGTYPE:
                return ns::regtype_type;
            case LT::REGNAMESPACE:
                return ns::regnamespace_type;
            case LT::REGROLE:
                return ns::regrole_type;
            case LT::REGPROC:
                return ns::regproc_type;
            case LT::REGPROCEDURE:
                return ns::regprocedure_type;
            case LT::TIMESTAMP:
                return ns::timestamp_type;
            case LT::TIMESTAMP_TZ:
                return ns::timestamp_tz_type;
            case LT::DATE:
                return ns::date_type;
            case LT::TIME:
                return ns::time_type;
            case LT::TIME_TZ:
                return ns::time_tz_type;
            case LT::INTERVAL:
                return ns::interval_type;
            case LT::BLOB:
                return ns::blob_type;
            case LT::UUID:
                return ns::uuid_type;
            default:
                return INVALID_OID;
        }
    }

    types::logical_type pg_name_to_logical_type(std::string_view name) noexcept { return scalar_name_to_type(name); }

    namespace {

        constexpr char kDefaultSpecNull = 'N';
        constexpr char kDefaultSpecValue = 'V';

        core::error_t
        default_spec_error(std::pmr::memory_resource* resource, core::error_code_t code, const std::string& text) {
            return core::error_t{code, std::pmr::string{text.c_str(), resource}};
        }

        std::string describe_default_type(const types::complex_logical_type& t) { // for the rule-6 rejection message
            auto spec = encode_type_spec(t);
            if (!spec.empty()) {
                return spec;
            }
            const auto name = scalar_type_to_name(t.type());
            if (!name.empty()) {
                return std::string{name};
            }
            return "type#" + std::to_string(static_cast<int>(t.type()));
        }

        void append_hex(std::string& out, const std::pmr::string& raw) {
            static constexpr char kDigits[] = "0123456789ABCDEF";
            out.reserve(out.size() + raw.size() * 2);
            for (char raw_byte : raw) {
                const auto byte = static_cast<unsigned char>(raw_byte);
                out.push_back(kDigits[byte >> 4U]);
                out.push_back(kDigits[byte & 0x0FU]);
            }
        }

        bool read_hex(std::pmr::memory_resource* resource, std::string_view hex, std::pmr::string& out) {
            if (hex.size() % 2 != 0) {
                return false;
            }
            const auto nibble = [](char c) -> int {
                if (c >= '0' && c <= '9') {
                    return c - '0';
                }
                if (c >= 'A' && c <= 'F') {
                    return c - 'A' + 10;
                }
                if (c >= 'a' && c <= 'f') {
                    return c - 'a' + 10;
                }
                return -1;
            };
            out = std::pmr::string{resource};
            out.reserve(hex.size() / 2);
            for (std::size_t i = 0; i < hex.size(); i += 2) {
                const int hi = nibble(hex[i]);
                const int lo = nibble(hex[i + 1]);
                if (hi < 0 || lo < 0) {
                    return false;
                }
                out.push_back(static_cast<char>((static_cast<unsigned>(hi) << 4U) | static_cast<unsigned>(lo)));
            }
            return true;
        }

    } // namespace

    core::error_t
    encode_default_spec(std::pmr::memory_resource* resource, const vector::vector_t& v, std::string& out) {
        out.clear();
        if (v.is_null(0)) { // must be recorded — "" would be indistinguishable from having no default
            out.push_back(kDefaultSpecNull);
            return core::error_t::no_error();
        }
        if (!cell_codec::is_encodable_type(v.type())) {
            return default_spec_error(resource,
                                      core::error_code_t::unimplemented_yet,
                                      std::string{"DEFAULT of type "} + describe_default_type(v.type()) +
                                          " cannot be persisted");
        }
        std::pmr::string payload{resource};
        if (!cell_codec::append_cell(payload, v, 0)) {
            return default_spec_error(resource,
                                      core::error_code_t::internal_error,
                                      std::string{"DEFAULT of type "} + describe_default_type(v.type()) +
                                          " cannot be persisted");
        }
        out.push_back(kDefaultSpecValue);
        append_hex(out, payload);
        return core::error_t::no_error();
    }

    core::error_t decode_default_spec(std::pmr::memory_resource* resource,
                                      const types::complex_logical_type& column_type,
                                      std::string_view spec,
                                      std::optional<vector::vector_t>& out) {
        out.reset();
        if (spec.empty()) {
            return core::error_t::no_error();
        }
        if (spec.size() == 1 && spec.front() == kDefaultSpecNull) {
            out.emplace(vector::make_null(resource, column_type));
            return core::error_t::no_error();
        }
        if (spec.front() != kDefaultSpecValue) {
            return default_spec_error(resource,
                                      core::error_code_t::data_corruption,
                                      "a stored DEFAULT is not a recognised default encoding");
        }
        std::pmr::string payload{resource};
        if (!read_hex(resource, spec.substr(1), payload)) {
            return default_spec_error(resource,
                                      core::error_code_t::data_corruption,
                                      "a stored DEFAULT's payload is not valid hex");
        }
        std::size_t pos = 0;
        bool ok = true;
        auto value = cell_codec::read_cell(resource, column_type, payload, pos, ok);
        if (!ok || pos != payload.size()) {
            return default_spec_error(resource,
                                      core::error_code_t::data_corruption,
                                      "a stored DEFAULT does not decode against the column type");
        }
        out.emplace(std::move(value));
        return core::error_t::no_error();
    }

    namespace {
        // The value part never holds it: it is kDefaultSpecValue and hex digits. The text after it may.
        constexpr char kAdbinSeparator = '|';
    } // namespace

    core::result_wrapper_t<std::string> encode_adbin(std::pmr::memory_resource* resource,
                                                     const table::column_definition_t& column) {
        if (!stores_attrdef(column)) {
            return default_spec_error(resource,
                                      core::error_code_t::internal_error,
                                      "a column without a non-NULL DEFAULT has no pg_attrdef row");
        }
        if (column.default_text().empty()) {
            return default_spec_error(resource,
                                      core::error_code_t::internal_error,
                                      "a DEFAULT reached the catalog without its SQL text");
        }
        std::string spec;
        if (auto encoded = encode_default_spec(resource, column.default_value(), spec); encoded.contains_error()) {
            return encoded;
        }
        return spec + kAdbinSeparator + column.default_text();
    }

    core::result_wrapper_t<vector::vector_t> decode_adbin(std::pmr::memory_resource* resource,
                                                          const types::complex_logical_type& column_type,
                                                          std::string_view adbin) {
        const auto separator = adbin.find(kAdbinSeparator);
        if (separator == std::string_view::npos) {
            return default_spec_error(resource, core::error_code_t::data_corruption, "pg_attrdef.adbin has no value");
        }
        std::optional<vector::vector_t> decoded;
        if (auto ec = decode_default_spec(resource, column_type, adbin.substr(0, separator), decoded);
            ec.contains_error()) {
            return ec;
        }
        if (!decoded.has_value() || decoded->is_null(0)) {
            return default_spec_error(resource, core::error_code_t::data_corruption, "pg_attrdef.adbin holds no value");
        }
        return std::move(*decoded);
    }

    bool stores_attrdef(const table::column_definition_t& column) {
        return column.has_default_value() && !column.default_value().is_null(0);
    }

} // namespace components::catalog
