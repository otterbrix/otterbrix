#include <catch2/catch_test_macros.hpp>
#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/helpers.hpp>
#include <components/catalog/system_table_schemas.hpp>

#include <unordered_set>

using namespace components::catalog;

// 1. The catalog has exactly 19 system tables (10 original + pg_sequence + pg_rewrite + pg_settings + pg_cast +
// pg_rewrite_ref + pg_enum + pg_range + pg_attrdef + pg_authid).
TEST_CASE("catalog::system_schemas::tables_count_10") {
    auto tables = all_system_tables();
    REQUIRE(tables.size() == 19);
}

// 2. Every system table has a unique relation_oid drawn from the well-known range.
TEST_CASE("catalog::system_schemas::distinct_well_known_oids") {
    std::unordered_set<oid_t> seen;
    for (const auto& def : all_system_tables()) {
        REQUIRE(def.relation_oid != INVALID_OID);
        REQUIRE(def.relation_oid < FIRST_USER_OID);
        REQUIRE(seen.insert(def.relation_oid).second);
        REQUIRE(def.namespace_oid == well_known_oid::pg_catalog_namespace);
        REQUIRE(def.relkind == 'r');
    }
}

// 3. find_system_table — lookup by oid, including an oid no system table owns. No name
// overload exists, so there is exactly one way to address a system table.
TEST_CASE("catalog::system_schemas::find_system_table") {
    REQUIRE(find_system_table(well_known_oid::pg_class_table) != nullptr);
    REQUIRE(find_system_table(well_known_oid::pg_class_table)->relation_oid == well_known_oid::pg_class_table);
    REQUIRE(find_system_table(well_known_oid::pg_attribute_table) != nullptr);
    REQUIRE(find_system_table(oid_t{99999}) == nullptr);
    REQUIRE(find_system_table(INVALID_OID) == nullptr);
}

// 4. pg_class describes itself — has relname / relnamespace / relkind columns.
TEST_CASE("catalog::system_schemas::pg_class_self_describable") {
    const auto* def = find_system_table(well_known_oid::pg_class_table);
    REQUIRE(def != nullptr);
    std::unordered_set<std::string> col_names;
    for (const auto& c : def->columns) {
        col_names.insert(c.name());
    }
    REQUIRE(col_names.count("oid") == 1);
    REQUIRE(col_names.count("relname") == 1);
    REQUIRE(col_names.count("relnamespace") == 1);
    REQUIRE(col_names.count("relkind") == 1);
}

// 5. pg_attribute has the columns required for column lifecycle.
TEST_CASE("catalog::system_schemas::pg_attribute_supports_attnum_lifecycle") {
    const auto* def = find_system_table(well_known_oid::pg_attribute_table);
    REQUIRE(def != nullptr);
    std::unordered_set<std::string> col_names;
    for (const auto& c : def->columns) {
        col_names.insert(c.name());
    }
    // Required for DDL (attnum never reused; tombstone on drop)
    REQUIRE(col_names.count("attoid") == 1);
    REQUIRE(col_names.count("attrelid") == 1);
    REQUIRE(col_names.count("attname") == 1);
    REQUIRE(col_names.count("attnum") == 1);
    REQUIRE(col_names.count("attisdropped") == 1);
}

// 6. pg_index has indisvalid (Decision 3 — index visibility to planner).
TEST_CASE("catalog::system_schemas::pg_index_has_indisvalid") {
    const auto* def = find_system_table(well_known_oid::pg_index_table);
    REQUIRE(def != nullptr);
    bool has_indisvalid = false;
    for (const auto& c : def->columns) {
        if (c.name() == "indisvalid") {
            has_indisvalid = true;
            break;
        }
    }
    REQUIRE(has_indisvalid);
}

// 7. pg_database carries (oid, datname, datconnection): a database is named by its connection (empty: a local one)
// and its name.
TEST_CASE("catalog::system_schemas::pg_database_minimal_columns") {
    const auto* def = find_system_table(well_known_oid::pg_database_table);
    REQUIRE(def != nullptr);
    REQUIRE(def->relation_oid == well_known_oid::pg_database_table);
    std::unordered_set<std::string> col_names;
    for (const auto& c : def->columns) {
        col_names.insert(c.name());
    }
    REQUIRE(col_names.count("oid") == 1);
    REQUIRE(col_names.count("datname") == 1);
    REQUIRE(col_names.count("datconnection") == 1);
    REQUIRE(def->columns.size() == 3);
}

// 8. Column ORDER of the system tables is part of their contract.
//
// Readers of pg_* address columns POSITIONALLY: literal indices in manager_disk_bootstrap.cpp
// and ddl_metadata_builder.cpp for pg_index, in operator_vacuum and the computed-field
// operators for pg_computed_column, and the keyed catalog reads pass column ordinals across
// the mailbox. Every other assertion here is order-independent (name sets and counts), so
// without this one, inserting a column in the middle of a schema leaves the whole suite green
// while every positional reader silently shifts onto its neighbour.
namespace {
    void require_layout(oid_t table, std::initializer_list<const char*> expected) {
        const auto* def = find_system_table(table);
        INFO("system table oid: " << static_cast<unsigned>(table));
        REQUIRE(def != nullptr);
        REQUIRE(def->columns.size() == expected.size());
        std::size_t i = 0;
        for (const auto* name : expected) {
            INFO("column position " << i << " of " << table);
            REQUIRE(std::string(def->columns[i].name()) == std::string(name));
            ++i;
        }
    }
} // namespace

TEST_CASE("catalog::system_schemas::column_order_is_pinned") {
    require_layout(well_known_oid::pg_namespace_table, {"oid", "nspname", "nspdatabase"});
    require_layout(well_known_oid::pg_class_table,
                   {"oid", "relname", "relnamespace", "relkind", "relstoragemode", "reltype", "relispartition"});
    require_layout(well_known_oid::pg_attribute_table,
                   {"attoid",
                    "attrelid",
                    "attname",
                    "atttypid",
                    "attnum",
                    "attnotnull",
                    "atthasdefault",
                    "attisdropped",
                    "atttypspec",
                    "added_at_commit_id",
                    "dropped_at_commit_id",
                    "atttypmod",
                    "attndims"});
    require_layout(well_known_oid::pg_attrdef_table, {"oid", "adrelid", "adnum", "adbin"});
    require_layout(well_known_oid::pg_authid_table,
                   {"oid",
                    "rolname",
                    "rolsuper",
                    "rolinherit",
                    "rolcreaterole",
                    "rolcreatedb",
                    "rolcanlogin",
                    "rolreplication",
                    "rolbypassrls",
                    "rolconnlimit",
                    "rolpassword",
                    "rolvaliduntil"});
    require_layout(well_known_oid::pg_index_table, {"indexrelid", "indrelid", "indkey", "indisvalid", "indtype"});
    require_layout(well_known_oid::pg_computed_column_table,
                   {"relid", "attoid", "attname", "atttypid", "atttypspec", "attversion", "attrefcount"});
}

// 9. Every column-index constant names the column it points at.
//
// The keyed catalog reads address columns by ORDINAL — no name crosses the mailbox — so
// components/catalog/helpers.hpp IS the identity of a catalog column. Test 8 pins the layout
// of the schemas it lists; this one ties each CONSTANT to the schema it claims to mirror, for
// every table that has constants. Reorder a schema, rename a column or mistype an index, and the
// constant that silently started pointing at its neighbour fails here instead of in a resolve.
namespace {
    void require_col(oid_t table, std::uint64_t position, const char* name) {
        const auto* def = find_system_table(table);
        INFO("system table oid " << static_cast<unsigned>(table) << ", column position " << position);
        REQUIRE(def != nullptr);
        REQUIRE(position < def->columns.size());
        REQUIRE(std::string(def->columns[position].name()) == std::string(name));
    }
} // namespace

TEST_CASE("catalog::system_schemas::column_constants_match_the_schema") {
    // pg_constraint
    require_col(well_known_oid::pg_constraint_table, pg_constraint_col::oid, "oid");
    require_col(well_known_oid::pg_constraint_table, pg_constraint_col::conname, "conname");
    require_col(well_known_oid::pg_constraint_table, pg_constraint_col::conrelid, "conrelid");
    require_col(well_known_oid::pg_constraint_table, pg_constraint_col::contype, "contype");
    require_col(well_known_oid::pg_constraint_table, pg_constraint_col::confrelid, "confrelid");
    require_col(well_known_oid::pg_constraint_table, pg_constraint_col::conkey, "conkey");
    require_col(well_known_oid::pg_constraint_table, pg_constraint_col::confkey, "confkey");
    require_col(well_known_oid::pg_constraint_table, pg_constraint_col::confmatchtype, "confmatchtype");
    require_col(well_known_oid::pg_constraint_table, pg_constraint_col::confdeltype, "confdeltype");
    require_col(well_known_oid::pg_constraint_table, pg_constraint_col::confupdtype, "confupdtype");
    require_col(well_known_oid::pg_constraint_table, pg_constraint_col::conexpr, "conexpr");
    // pg_attribute
    require_col(well_known_oid::pg_attribute_table, pg_attribute_col::attoid, "attoid");
    require_col(well_known_oid::pg_attribute_table, pg_attribute_col::attrelid, "attrelid");
    require_col(well_known_oid::pg_attribute_table, pg_attribute_col::attname, "attname");
    require_col(well_known_oid::pg_attribute_table, pg_attribute_col::atttypid, "atttypid");
    require_col(well_known_oid::pg_attribute_table, pg_attribute_col::attnum, "attnum");
    require_col(well_known_oid::pg_attribute_table, pg_attribute_col::attnotnull, "attnotnull");
    require_col(well_known_oid::pg_attribute_table, pg_attribute_col::atthasdefault, "atthasdefault");
    require_col(well_known_oid::pg_attribute_table, pg_attribute_col::attisdropped, "attisdropped");
    require_col(well_known_oid::pg_attribute_table, pg_attribute_col::atttypspec, "atttypspec");
    require_col(well_known_oid::pg_attribute_table, pg_attribute_col::added_at_commit_id, "added_at_commit_id");
    require_col(well_known_oid::pg_attribute_table, pg_attribute_col::dropped_at_commit_id, "dropped_at_commit_id");
    require_col(well_known_oid::pg_attribute_table, pg_attribute_col::atttypmod, "atttypmod");
    require_col(well_known_oid::pg_attribute_table, pg_attribute_col::attndims, "attndims");
    // pg_attrdef
    require_col(well_known_oid::pg_attrdef_table, pg_attrdef_col::oid, "oid");
    require_col(well_known_oid::pg_attrdef_table, pg_attrdef_col::adrelid, "adrelid");
    require_col(well_known_oid::pg_attrdef_table, pg_attrdef_col::adnum, "adnum");
    require_col(well_known_oid::pg_attrdef_table, pg_attrdef_col::adbin, "adbin");

    // pg_authid
    require_col(well_known_oid::pg_authid_table, pg_authid_col::oid, "oid");
    require_col(well_known_oid::pg_authid_table, pg_authid_col::rolname, "rolname");
    require_col(well_known_oid::pg_authid_table, pg_authid_col::rolbypassrls, "rolbypassrls");
    require_col(well_known_oid::pg_authid_table, pg_authid_col::rolconnlimit, "rolconnlimit");
    require_col(well_known_oid::pg_authid_table, pg_authid_col::rolvaliduntil, "rolvaliduntil");
    // pg_class
    require_col(well_known_oid::pg_class_table, pg_class_col::oid, "oid");
    require_col(well_known_oid::pg_class_table, pg_class_col::relname, "relname");
    require_col(well_known_oid::pg_class_table, pg_class_col::relnamespace, "relnamespace");
    require_col(well_known_oid::pg_class_table, pg_class_col::relkind, "relkind");
    require_col(well_known_oid::pg_class_table, pg_class_col::relstoragemode, "relstoragemode");
    require_col(well_known_oid::pg_class_table, pg_class_col::reltype, "reltype");
    require_col(well_known_oid::pg_class_table, pg_class_col::relispartition, "relispartition");
    // pg_namespace
    require_col(well_known_oid::pg_namespace_table, pg_namespace_col::oid, "oid");
    require_col(well_known_oid::pg_namespace_table, pg_namespace_col::nspname, "nspname");
    require_col(well_known_oid::pg_namespace_table, pg_namespace_col::nspdatabase, "nspdatabase");
    // pg_index
    require_col(well_known_oid::pg_index_table, pg_index_col::indexrelid, "indexrelid");
    require_col(well_known_oid::pg_index_table, pg_index_col::indrelid, "indrelid");
    require_col(well_known_oid::pg_index_table, pg_index_col::indkey, "indkey");
    require_col(well_known_oid::pg_index_table, pg_index_col::indisvalid, "indisvalid");
    require_col(well_known_oid::pg_index_table, pg_index_col::indtype, "indtype");
    // pg_computed_column
    require_col(well_known_oid::pg_computed_column_table, pg_computed_column_col::relid, "relid");
    require_col(well_known_oid::pg_computed_column_table, pg_computed_column_col::attoid, "attoid");
    require_col(well_known_oid::pg_computed_column_table, pg_computed_column_col::attname, "attname");
    require_col(well_known_oid::pg_computed_column_table, pg_computed_column_col::atttypid, "atttypid");
    require_col(well_known_oid::pg_computed_column_table, pg_computed_column_col::atttypspec, "atttypspec");
    require_col(well_known_oid::pg_computed_column_table, pg_computed_column_col::attversion, "attversion");
    require_col(well_known_oid::pg_computed_column_table, pg_computed_column_col::attrefcount, "attrefcount");
    // pg_type
    require_col(well_known_oid::pg_type_table, pg_type_col::oid, "oid");
    require_col(well_known_oid::pg_type_table, pg_type_col::typname, "typname");
    require_col(well_known_oid::pg_type_table, pg_type_col::typnamespace, "typnamespace");
    require_col(well_known_oid::pg_type_table, pg_type_col::typdefspec, "typdefspec");
    require_col(well_known_oid::pg_type_table, pg_type_col::typlen, "typlen");
    require_col(well_known_oid::pg_type_table, pg_type_col::typbyval, "typbyval");
    require_col(well_known_oid::pg_type_table, pg_type_col::typtype, "typtype");
    require_col(well_known_oid::pg_type_table, pg_type_col::typcategory, "typcategory");
    require_col(well_known_oid::pg_type_table, pg_type_col::typisdefined, "typisdefined");
    require_col(well_known_oid::pg_type_table, pg_type_col::typdelim, "typdelim");
    require_col(well_known_oid::pg_type_table, pg_type_col::typrelid, "typrelid");
    require_col(well_known_oid::pg_type_table, pg_type_col::typelem, "typelem");
    require_col(well_known_oid::pg_type_table, pg_type_col::typarray, "typarray");
    require_col(well_known_oid::pg_type_table, pg_type_col::typnotnull, "typnotnull");
    require_col(well_known_oid::pg_type_table, pg_type_col::typbasetype, "typbasetype");
    require_col(well_known_oid::pg_type_table, pg_type_col::typtypmod, "typtypmod");
    require_col(well_known_oid::pg_type_table, pg_type_col::typndims, "typndims");
    // pg_database
    require_col(well_known_oid::pg_database_table, pg_database_col::oid, "oid");
    require_col(well_known_oid::pg_database_table, pg_database_col::datname, "datname");
    require_col(well_known_oid::pg_database_table, pg_database_col::datconnection, "datconnection");
    // pg_rewrite
    require_col(well_known_oid::pg_rewrite_table, pg_rewrite_col::oid, "oid");
    require_col(well_known_oid::pg_rewrite_table, pg_rewrite_col::rulename, "rulename");
    require_col(well_known_oid::pg_rewrite_table, pg_rewrite_col::ev_class, "ev_class");
    require_col(well_known_oid::pg_rewrite_table, pg_rewrite_col::ev_type, "ev_type");
    require_col(well_known_oid::pg_rewrite_table, pg_rewrite_col::ev_action, "ev_action");
    // pg_depend
    require_col(well_known_oid::pg_depend_table, pg_depend_col::classid, "classid");
    require_col(well_known_oid::pg_depend_table, pg_depend_col::objid, "objid");
    require_col(well_known_oid::pg_depend_table, pg_depend_col::refclassid, "refclassid");
    require_col(well_known_oid::pg_depend_table, pg_depend_col::refobjid, "refobjid");
    require_col(well_known_oid::pg_depend_table, pg_depend_col::deptype, "deptype");
    // pg_proc
    require_col(well_known_oid::pg_proc_table, pg_proc_col::oid, "oid");
    require_col(well_known_oid::pg_proc_table, pg_proc_col::proname, "proname");
    require_col(well_known_oid::pg_proc_table, pg_proc_col::pronamespace, "pronamespace");
    require_col(well_known_oid::pg_proc_table, pg_proc_col::pronargs, "pronargs");
    require_col(well_known_oid::pg_proc_table, pg_proc_col::prouid, "prouid");
    // pg_sequence
    require_col(well_known_oid::pg_sequence_table, pg_sequence_col::seqrelid, "seqrelid");
    require_col(well_known_oid::pg_sequence_table, pg_sequence_col::seqstart, "seqstart");
    require_col(well_known_oid::pg_sequence_table, pg_sequence_col::seqincrement, "seqincrement");
    require_col(well_known_oid::pg_sequence_table, pg_sequence_col::seqmin, "seqmin");
    require_col(well_known_oid::pg_sequence_table, pg_sequence_col::seqmax, "seqmax");
    require_col(well_known_oid::pg_sequence_table, pg_sequence_col::seqcycle, "seqcycle");
    require_col(well_known_oid::pg_sequence_table, pg_sequence_col::seqlast, "seqlast");
    // pg_cast
    require_col(well_known_oid::pg_cast_table, pg_cast_col::oid, "oid");
    require_col(well_known_oid::pg_cast_table, pg_cast_col::castsource, "castsource");
    require_col(well_known_oid::pg_cast_table, pg_cast_col::casttarget, "casttarget");
    require_col(well_known_oid::pg_cast_table, pg_cast_col::castfunc, "castfunc");
    require_col(well_known_oid::pg_cast_table, pg_cast_col::castcontext, "castcontext");
    require_col(well_known_oid::pg_cast_table, pg_cast_col::castmethod, "castmethod");
}

// Every system table has a row type and its array type: PostgreSQL's fixed oids for pg_type, pg_attribute, pg_proc and
// pg_class, otterbrix's own 8100-8899 for the rest, each once.
TEST_CASE("catalog::system_schemas::system_row_types") {
    REQUIRE(find_system_table(well_known_oid::pg_type_table)->row_type_oid == oid_t{71});
    REQUIRE(find_system_table(well_known_oid::pg_attribute_table)->row_type_oid == oid_t{75});
    REQUIRE(find_system_table(well_known_oid::pg_proc_table)->row_type_oid == oid_t{81});
    REQUIRE(find_system_table(well_known_oid::pg_class_table)->row_type_oid == oid_t{83});
    REQUIRE(find_system_table(well_known_oid::pg_class_table)->row_array_oid == oid_t{273});
    std::unordered_set<oid_t> seen;
    for (const auto& def : all_system_tables()) {
        INFO(def.name);
        for (const oid_t oid : {def.row_type_oid, def.row_array_oid}) {
            REQUIRE(oid != INVALID_OID);
            REQUIRE(seen.insert(oid).second);
            REQUIRE(oid < FIRST_USER_OID);
        }
    }
}

// System columns are numbered in otterbrix's own range, 9000-9999, each once.
TEST_CASE("catalog::system_schemas::system_attoids_in_their_range") {
    std::unordered_set<oid_t> seen;
    for (const auto& def : all_system_tables()) {
        for (const auto& column : def.columns) {
            INFO(def.name << "." << column.name());
            REQUIRE(column.attoid() >= FIRST_SYSTEM_ATTOID);
            REQUIRE(static_cast<unsigned>(column.attoid()) <= 9999);
            REQUIRE(seen.insert(column.attoid()).second);
        }
    }
}
