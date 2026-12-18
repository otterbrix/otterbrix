#include "information_schema.hpp"

#include "catalog_codes.hpp"
#include "ddl_metadata_builder.hpp"
#include "system_table_schemas.hpp"
#include "type_display.hpp"

#include <components/table/column_definition.hpp>

#include <iterator>
#include <utility>

namespace components::catalog {

    namespace {

        using types::logical_type;

        struct view_column_t {
            const char* name;
            types::complex_logical_type type;
        };

        // What the views of a database show, as PostgreSQL 18's information_schema shows its database's: `catalog`,
        // the name its rows are of, and `objects`, a condition on the pg_namespace row `n` (its pg_database row `d`).
        struct shown_t {
            std::string catalog;
            std::string objects;
        };

        // A view: its output columns, the pg_catalog relations its body reads, and its body; a view without a body
        // shows a catalog otterbrix has no rows for, and has none (empty_body).
        struct system_view_t {
            const char* name;
            std::vector<view_column_t> columns;
            std::vector<oid_t> reads;
            std::string (*body)(const shown_t& shown);
        };

        // No rows, of the declared columns.
        std::string empty_body(const std::vector<view_column_t>& columns) {
            std::string body{"SELECT "};
            for (std::size_t at = 0; at < columns.size(); ++at) {
                if (at > 0) {
                    body += ", ";
                }
                body += "CAST(NULL AS " + format_type_be(columns[at].type) + ") AS " + columns[at].name;
            }
            return body + " FROM pg_catalog.pg_namespace WHERE false";
        }

        std::string body_of(const system_view_t& view, const shown_t& shown) {
            return view.body ? view.body(shown) : empty_body(view.columns);
        }

        std::string oid_literal(oid_t oid) { return "CAST(" + std::to_string(static_cast<unsigned>(oid)) + " AS oid)"; }

        // pg_class_store's rows as the relations clients know (catalog_stand_ins): a store named as its stand-in, the
        // stand-in not listed. A body reads relations from this, never from the store.
        std::string presented_classes() {
            std::string relname{"CASE oid"};
            std::string stand_in_views;
            for (const auto& stand_in : catalog_stand_ins()) {
                relname += " WHEN " + oid_literal(stand_in.store_oid) + " THEN '" + stand_in.name + "'";
                stand_in_views += (stand_in_views.empty() ? "" : ", ") + oid_literal(stand_in.view_oid);
            }
            relname += " ELSE relname END";
            std::string columns;
            for (const auto& column : find_system_table(well_known_oid::pg_class_table)->columns) {
                columns += columns.empty() ? "" : ", ";
                columns += column.name() == "relname" ? "CAST(" + relname + " AS text) AS relname" : column.name();
            }
            return "(SELECT " + columns + " FROM pg_catalog.pg_class_store WHERE oid NOT IN (" + stand_in_views + "))";
        }

        // pg_attribute_store's rows as clients know them: a stand-in's columns are its store's, the store's own are not
        // listed. A body reads columns from this, never from the store.
        std::string presented_attributes() {
            std::string attrelid{"CASE attrelid"};
            std::string stores;
            for (const auto& stand_in : catalog_stand_ins()) {
                attrelid += " WHEN " + oid_literal(stand_in.view_oid) + " THEN " + oid_literal(stand_in.store_oid);
                stores += (stores.empty() ? "" : ", ") + oid_literal(stand_in.store_oid);
            }
            attrelid += " ELSE attrelid END";
            std::string columns;
            for (const auto& column : find_system_table(well_known_oid::pg_attribute_table)->columns) {
                columns += columns.empty() ? "" : ", ";
                columns += column.name() == "attrelid" ? attrelid + " AS attrelid" : column.name();
            }
            return "(SELECT " + columns + " FROM pg_catalog.pg_attribute_store WHERE attrelid NOT IN (" + stores + "))";
        }

        // `text` as an SQL string literal.
        std::string quoted_literal(const std::string& text) {
            std::string out{"'"};
            for (const char character : text) {
                out += character;
                if (character == '\'') {
                    out += '\'';
                }
            }
            out += '\'';
            return out;
        }

        // The database's own objects and pg_catalog's. A connection's database has no information_schema of its own
        // and reaches main's: on a connection's place main's views show that database, named as it is.
        shown_t shown_by(const std::string& database, oid_t database_oid) {
            const std::string pg_catalog =
                "n.oid = " + std::to_string(static_cast<unsigned>(well_known_oid::pg_catalog_namespace));
            const std::string own = "n.nspdatabase = " + std::to_string(static_cast<unsigned>(database_oid));
            if (database_oid != well_known_oid::main_database) {
                return {quoted_literal(database), "(" + pg_catalog + " OR " + own + ")"};
            }
            return {"CASE WHEN current_connection() = '' THEN " + quoted_literal(database) +
                        " ELSE current_database() END",
                    "(" + pg_catalog + " OR (current_connection() = '' AND " + own +
                        ") OR (current_connection() <> '' AND d.datname = current_database() AND d.datconnection = "
                        "current_connection()))"};
        }

        std::string schemata_body(const shown_t& shown) {
            return "SELECT CAST(" + shown.catalog +
                   " AS text) AS catalog_name, CAST(n.nspname AS text) AS schema_name, CAST(NULL AS text) AS "
                   "schema_owner, CAST(NULL AS text) AS default_character_set_catalog, CAST(NULL AS text) AS "
                   "default_character_set_schema, CAST(NULL AS text) AS default_character_set_name, CAST(NULL AS "
                   "text) AS sql_path FROM pg_catalog.pg_namespace n JOIN pg_catalog.pg_database d ON d.oid = "
                   "n.nspdatabase WHERE " +
                   shown.objects;
        }

        // data_type spells a type as PostgreSQL 18's information_schema does: the SQL standard name of a built-in
        // type, ARRAY, a pg_catalog type's own name, or USER-DEFINED. column_default is pg_get_expr of the column's
        // pg_attrdef row, NULL when it has none.
        std::string columns_body(const shown_t& shown) {
            return "SELECT CAST(" + shown.catalog +
                   " AS text) AS table_catalog, CAST(n.nspname AS text) AS table_schema, CAST(c.relname AS text) AS "
                   "table_name, CAST(a.attname AS text) AS column_name, CAST(a.attnum AS integer) AS "
                   "ordinal_position, CAST(pg_get_expr(ad.adbin, ad.adrelid) AS text) AS column_default, "
                   "CAST(CASE WHEN a.attnotnull = true THEN "
                   "'NO' ELSE 'YES' END AS text) AS is_nullable, CAST(CASE t.oid WHEN 16 THEN 'boolean' WHEN 17 THEN "
                   "'bytea' WHEN 20 THEN 'bigint' WHEN 21 THEN 'smallint' WHEN 23 THEN 'integer' WHEN 25 THEN 'text' "
                   "WHEN 26 THEN 'oid' WHEN 700 THEN 'real' WHEN 701 THEN 'double precision' WHEN 1082 THEN 'date' "
                   "WHEN 1083 THEN 'time without time zone' WHEN 1114 THEN 'timestamp without time zone' WHEN 1184 "
                   "THEN 'timestamp with time zone' WHEN 1186 THEN 'interval' WHEN 1266 THEN 'time with time zone' "
                   "WHEN 1700 THEN 'numeric' WHEN 2950 THEN 'uuid' ELSE CASE WHEN t.typcategory = 'A' THEN 'ARRAY' "
                   "WHEN t.typnamespace = 11 THEN t.typname ELSE 'USER-DEFINED' END END AS text) AS data_type, "
                   "CAST(NULL AS integer) AS character_maximum_length, CAST(CASE t.oid WHEN 25 THEN 1073741824 ELSE "
                   "NULL END AS integer) AS character_octet_length, CAST(CASE t.oid WHEN 21 THEN 16 WHEN 23 THEN 32 "
                   "WHEN 20 THEN 64 WHEN 700 THEN 24 WHEN 701 THEN 53 WHEN 1700 THEN CASE WHEN a.atttypmod = -1 THEN "
                   "NULL ELSE (a.atttypmod - 4) / 65536 END ELSE NULL END AS integer) AS numeric_precision, CAST(CASE "
                   "t.oid WHEN 21 THEN 2 WHEN 23 THEN 2 WHEN 20 THEN 2 WHEN 700 THEN 2 WHEN 701 THEN 2 WHEN 1700 THEN "
                   "10 ELSE NULL END AS integer) AS numeric_precision_radix, CAST(CASE t.oid WHEN 21 THEN 0 WHEN 23 "
                   "THEN 0 WHEN 20 THEN 0 WHEN 1700 THEN CASE WHEN a.atttypmod = -1 THEN NULL ELSE (a.atttypmod - 4) "
                   "% 65536 END ELSE NULL END AS integer) AS numeric_scale, CAST(CASE t.oid WHEN 1082 THEN 0 WHEN "
                   "1083 THEN 6 WHEN 1114 THEN 6 WHEN 1184 THEN 6 WHEN 1186 THEN 6 WHEN 1266 THEN 6 ELSE NULL END AS "
                   "integer) AS datetime_precision, CAST(NULL AS text) AS interval_type, CAST(NULL AS integer) AS "
                   "interval_precision, CAST(NULL AS text) AS character_set_catalog, CAST(NULL AS text) AS "
                   "character_set_schema, CAST(NULL AS text) AS character_set_name, CAST(NULL AS text) AS "
                   "collation_catalog, CAST(NULL AS text) AS collation_schema, CAST(NULL AS text) AS collation_name, "
                   "CAST(NULL AS text) AS domain_catalog, CAST(NULL AS text) AS domain_schema, CAST(NULL AS text) AS "
                   "domain_name, CAST(" +
                   shown.catalog +
                   " AS text) AS udt_catalog, CAST(tn.nspname AS text) AS udt_schema, CAST(t.typname AS text) AS "
                   "udt_name, CAST(NULL AS text) AS scope_catalog, CAST(NULL AS text) AS scope_schema, CAST(NULL AS "
                   "text) AS scope_name, CAST(NULL AS integer) AS maximum_cardinality, CAST(a.attnum AS text) AS "
                   "dtd_identifier, CAST('NO' AS text) AS is_self_referencing, CAST('NO' AS text) AS is_identity, "
                   "CAST(NULL AS text) AS identity_generation, CAST(NULL AS text) AS identity_start, CAST(NULL AS "
                   "text) AS identity_increment, CAST(NULL AS text) AS identity_maximum, CAST(NULL AS text) AS "
                   "identity_minimum, CAST('NO' AS text) AS identity_cycle, CAST('NEVER' AS text) AS is_generated, "
                   "CAST(NULL AS text) AS generation_expression, CAST(CASE WHEN c.relkind = 'r' THEN 'YES' ELSE 'NO' "
                   "END AS text) AS is_updatable FROM " +
                   presented_attributes() + " a JOIN " + presented_classes() +
                   " c ON c.oid = a.attrelid JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace JOIN "
                   "pg_catalog.pg_type t ON t.oid = a.atttypid JOIN pg_catalog.pg_namespace tn ON tn.oid = "
                   "t.typnamespace JOIN "
                   "pg_catalog.pg_database d ON d.oid = n.nspdatabase LEFT JOIN pg_catalog.pg_attrdef ad ON "
                   "ad.adrelid = a.attrelid AND ad.adnum = a.attnum WHERE a.attnum > 0 AND a.attisdropped = false "
                   "AND c.relkind IN ('r', 'g', 'v', 'm', 'f', 'p') AND " +
                   shown.objects;
        }

        // PostgreSQL 18's tables view over the same rows: a table (relkind r, and otterbrix's computed g) is
        // BASE TABLE, a view VIEW; a materialized view is not listed, as PostgreSQL lists none (pg_matviews
        // names them). A table (r) and a computed table (g) take INSERT; a view does not.
        std::string tables_body(const shown_t& shown) {
            return "SELECT CAST(" + shown.catalog +
                   " AS text) AS table_catalog, CAST(n.nspname AS text) AS table_schema, CAST(c.relname AS text) AS "
                   "table_name, CAST(CASE WHEN c.relkind = 'v' THEN 'VIEW' ELSE 'BASE TABLE' END AS text) AS "
                   "table_type, CAST(NULL AS text) AS self_referencing_column_name, CAST(NULL AS text) AS "
                   "reference_generation, CAST(NULL AS text) AS user_defined_type_catalog, CAST(NULL AS text) AS "
                   "user_defined_type_schema, CAST(NULL AS text) AS user_defined_type_name, CAST(CASE WHEN "
                   "c.relkind IN ('r', 'g') THEN 'YES' ELSE 'NO' END AS text) AS is_insertable_into, CAST('NO' AS "
                   "text) AS "
                   "is_typed, CAST(NULL AS text) AS commit_action FROM " +
                   presented_classes() +
                   " c JOIN "
                   "pg_catalog.pg_namespace n ON n.oid = c.relnamespace JOIN pg_catalog.pg_database d ON d.oid = "
                   "n.nspdatabase WHERE c.relkind IN ('r', 'g', 'v') AND " +
                   shown.objects;
        }

        // A constraint `c` (pg_constraint_store) on its relation `r`, in schema `n` of database `d`.
        std::string constraint_owner() {
            return " FROM pg_catalog.pg_constraint_store c JOIN " + presented_classes() +
                   " r ON r.oid = c.conrelid JOIN pg_catalog.pg_namespace n ON n.oid = r.relnamespace JOIN "
                   "pg_catalog.pg_database d ON d.oid = n.nspdatabase";
        }

        // The unique constraint a foreign key `c` references, as `u`: the PRIMARY KEY or UNIQUE of the referenced
        // table over the referenced columns; of two over the same columns, the older.
        std::string referenced_unique() {
            return " LEFT JOIN (SELECT k.oid AS id, min(CAST(q.oid AS bigint)) AS unique_oid FROM "
                   "pg_catalog.pg_constraint_store k JOIN pg_catalog.pg_constraint_store q ON q.conrelid = k.confrelid "
                   "AND q.contype IN ('p', 'u') AND array_to_string(array_sort(string_to_array(q.conkey, ',')), ',') = "
                   "array_to_string(array_sort(string_to_array(k.confkey, ',')), ',') WHERE k.contype = 'f' GROUP BY "
                   "k.oid) uk ON uk.id = c.oid LEFT JOIN pg_catalog.pg_constraint_store u ON CAST(u.oid AS bigint) = "
                   "uk.unique_oid LEFT JOIN " +
                   presented_classes() +
                   " ur ON ur.oid = u.conrelid LEFT JOIN pg_catalog.pg_namespace un ON un.oid = ur.relnamespace";
        }

        // PostgreSQL 18's table_constraints: a NOT NULL constraint shows as CHECK; none is deferrable.
        std::string table_constraints_body(const shown_t& shown) {
            return "SELECT CAST(" + shown.catalog +
                   " AS text) AS constraint_catalog, CAST(n.nspname AS text) AS constraint_schema, CAST(c.conname AS "
                   "text) AS constraint_name, CAST(" +
                   shown.catalog +
                   " AS text) AS table_catalog, CAST(n.nspname AS text) AS table_schema, CAST(r.relname AS text) AS "
                   "table_name, CAST(CASE c.contype WHEN 'p' THEN 'PRIMARY KEY' WHEN 'u' THEN 'UNIQUE' WHEN 'f' THEN "
                   "'FOREIGN KEY' ELSE 'CHECK' END AS text) AS constraint_type, CAST('NO' AS text) AS is_deferrable, "
                   "CAST('NO' AS text) AS initially_deferred, CAST('YES' AS text) AS enforced, CAST(CASE WHEN "
                   "c.contype = 'u' THEN 'YES' ELSE NULL END AS text) AS nulls_distinct" +
                   constraint_owner() + " WHERE r.relkind IN ('r', 'g', 'p') AND " + shown.objects;
        }

        // PostgreSQL 18's key_column_usage: a row per column of a PRIMARY KEY, UNIQUE or FOREIGN KEY, at its place in
        // the key; a foreign key's column also carries the place of the column it references in the referenced key.
        std::string key_column_usage_body(const shown_t& shown) {
            return "SELECT CAST(" + shown.catalog +
                   " AS text) AS constraint_catalog, CAST(n.nspname AS text) AS constraint_schema, CAST(c.conname AS "
                   "text) AS constraint_name, CAST(" +
                   shown.catalog +
                   " AS text) AS table_catalog, CAST(n.nspname AS text) AS table_schema, CAST(r.relname AS text) AS "
                   "table_name, CAST(a.attname AS text) AS column_name, CAST(array_position(string_to_array(c.conkey, "
                   "','), CAST(a.attoid AS text)) AS integer) AS ordinal_position, CAST(CASE WHEN c.contype = 'f' THEN "
                   "array_position(string_to_array(u.conkey, ','), split_part(c.confkey, ',', array_position("
                   "string_to_array(c.conkey, ','), CAST(a.attoid AS text)))) ELSE NULL END AS integer) AS "
                   "position_in_unique_constraint" +
                   constraint_owner() + " JOIN " + presented_attributes() +
                   " a ON a.attrelid = c.conrelid AND CAST(a.attoid AS text) = "
                   "ANY(string_to_array(c.conkey, ','))" +
                   referenced_unique() + " WHERE c.contype IN ('p', 'u', 'f') AND r.relkind IN ('r', 'g', 'p') AND " +
                   shown.objects;
        }

        // PostgreSQL 18's referential_constraints: a foreign key, the unique constraint it references, its MATCH and
        // its ON UPDATE / ON DELETE. An unset code is the default (MATCH SIMPLE, NO ACTION).
        std::string referential_constraints_body(const shown_t& shown) {
            const std::string rule = " WHEN 'c' THEN 'CASCADE' WHEN 'n' THEN 'SET NULL' WHEN 'd' THEN 'SET DEFAULT' "
                                     "WHEN 'r' THEN 'RESTRICT' ELSE 'NO ACTION' END AS text)";
            return "SELECT CAST(" + shown.catalog +
                   " AS text) AS constraint_catalog, CAST(n.nspname AS text) AS constraint_schema, CAST(c.conname AS "
                   "text) AS constraint_name, CAST(CASE WHEN u.oid IS NULL THEN NULL ELSE " +
                   shown.catalog +
                   " END AS text) AS unique_constraint_catalog, CAST(un.nspname AS text) AS unique_constraint_schema, "
                   "CAST(u.conname AS text) AS unique_constraint_name, CAST(CASE c.confmatchtype WHEN 'f' THEN 'FULL' "
                   "WHEN 'p' THEN 'PARTIAL' ELSE 'NONE' END AS text) AS match_option, CAST(CASE c.confupdtype" +
                   rule + " AS update_rule, CAST(CASE c.confdeltype" + rule + " AS delete_rule" + constraint_owner() +
                   referenced_unique() + " WHERE c.contype = 'f' AND r.relkind IN ('r', 'g', 'p') AND " + shown.objects;
        }

        const std::vector<system_view_t>& system_views() {
            static const std::vector<system_view_t> views{
                {"schemata",
                 {{"catalog_name", logical_type::TEXT},
                  {"schema_name", logical_type::TEXT},
                  {"schema_owner", logical_type::TEXT},
                  {"default_character_set_catalog", logical_type::TEXT},
                  {"default_character_set_schema", logical_type::TEXT},
                  {"default_character_set_name", logical_type::TEXT},
                  {"sql_path", logical_type::TEXT}},
                 {well_known_oid::pg_namespace_table, well_known_oid::pg_database_table},
                 &schemata_body},
                {"columns",
                 {{"table_catalog", logical_type::TEXT},
                  {"table_schema", logical_type::TEXT},
                  {"table_name", logical_type::TEXT},
                  {"column_name", logical_type::TEXT},
                  {"ordinal_position", logical_type::INTEGER},
                  {"column_default", logical_type::TEXT},
                  {"is_nullable", logical_type::TEXT},
                  {"data_type", logical_type::TEXT},
                  {"character_maximum_length", logical_type::INTEGER},
                  {"character_octet_length", logical_type::INTEGER},
                  {"numeric_precision", logical_type::INTEGER},
                  {"numeric_precision_radix", logical_type::INTEGER},
                  {"numeric_scale", logical_type::INTEGER},
                  {"datetime_precision", logical_type::INTEGER},
                  {"interval_type", logical_type::TEXT},
                  {"interval_precision", logical_type::INTEGER},
                  {"character_set_catalog", logical_type::TEXT},
                  {"character_set_schema", logical_type::TEXT},
                  {"character_set_name", logical_type::TEXT},
                  {"collation_catalog", logical_type::TEXT},
                  {"collation_schema", logical_type::TEXT},
                  {"collation_name", logical_type::TEXT},
                  {"domain_catalog", logical_type::TEXT},
                  {"domain_schema", logical_type::TEXT},
                  {"domain_name", logical_type::TEXT},
                  {"udt_catalog", logical_type::TEXT},
                  {"udt_schema", logical_type::TEXT},
                  {"udt_name", logical_type::TEXT},
                  {"scope_catalog", logical_type::TEXT},
                  {"scope_schema", logical_type::TEXT},
                  {"scope_name", logical_type::TEXT},
                  {"maximum_cardinality", logical_type::INTEGER},
                  {"dtd_identifier", logical_type::TEXT},
                  {"is_self_referencing", logical_type::TEXT},
                  {"is_identity", logical_type::TEXT},
                  {"identity_generation", logical_type::TEXT},
                  {"identity_start", logical_type::TEXT},
                  {"identity_increment", logical_type::TEXT},
                  {"identity_maximum", logical_type::TEXT},
                  {"identity_minimum", logical_type::TEXT},
                  {"identity_cycle", logical_type::TEXT},
                  {"is_generated", logical_type::TEXT},
                  {"generation_expression", logical_type::TEXT},
                  {"is_updatable", logical_type::TEXT}},
                 {well_known_oid::pg_attribute_table,
                  well_known_oid::pg_class_table,
                  well_known_oid::pg_namespace_table,
                  well_known_oid::pg_type_table,
                  well_known_oid::pg_database_table,
                  well_known_oid::pg_attrdef_table},
                 &columns_body},
                {"tables",
                 {{"table_catalog", logical_type::TEXT},
                  {"table_schema", logical_type::TEXT},
                  {"table_name", logical_type::TEXT},
                  {"table_type", logical_type::TEXT},
                  {"self_referencing_column_name", logical_type::TEXT},
                  {"reference_generation", logical_type::TEXT},
                  {"user_defined_type_catalog", logical_type::TEXT},
                  {"user_defined_type_schema", logical_type::TEXT},
                  {"user_defined_type_name", logical_type::TEXT},
                  {"is_insertable_into", logical_type::TEXT},
                  {"is_typed", logical_type::TEXT},
                  {"commit_action", logical_type::TEXT}},
                 {well_known_oid::pg_class_table,
                  well_known_oid::pg_namespace_table,
                  well_known_oid::pg_database_table},
                 &tables_body},
                {"table_constraints",
                 {{"constraint_catalog", logical_type::TEXT},
                  {"constraint_schema", logical_type::TEXT},
                  {"constraint_name", logical_type::TEXT},
                  {"table_catalog", logical_type::TEXT},
                  {"table_schema", logical_type::TEXT},
                  {"table_name", logical_type::TEXT},
                  {"constraint_type", logical_type::TEXT},
                  {"is_deferrable", logical_type::TEXT},
                  {"initially_deferred", logical_type::TEXT},
                  {"enforced", logical_type::TEXT},
                  {"nulls_distinct", logical_type::TEXT}},
                 {well_known_oid::pg_constraint_table,
                  well_known_oid::pg_class_table,
                  well_known_oid::pg_namespace_table,
                  well_known_oid::pg_database_table},
                 &table_constraints_body},
                {"key_column_usage",
                 {{"constraint_catalog", logical_type::TEXT},
                  {"constraint_schema", logical_type::TEXT},
                  {"constraint_name", logical_type::TEXT},
                  {"table_catalog", logical_type::TEXT},
                  {"table_schema", logical_type::TEXT},
                  {"table_name", logical_type::TEXT},
                  {"column_name", logical_type::TEXT},
                  {"ordinal_position", logical_type::INTEGER},
                  {"position_in_unique_constraint", logical_type::INTEGER}},
                 {well_known_oid::pg_constraint_table,
                  well_known_oid::pg_class_table,
                  well_known_oid::pg_namespace_table,
                  well_known_oid::pg_database_table,
                  well_known_oid::pg_attribute_table},
                 &key_column_usage_body},
                {"referential_constraints",
                 {{"constraint_catalog", logical_type::TEXT},
                  {"constraint_schema", logical_type::TEXT},
                  {"constraint_name", logical_type::TEXT},
                  {"unique_constraint_catalog", logical_type::TEXT},
                  {"unique_constraint_schema", logical_type::TEXT},
                  {"unique_constraint_name", logical_type::TEXT},
                  {"match_option", logical_type::TEXT},
                  {"update_rule", logical_type::TEXT},
                  {"delete_rule", logical_type::TEXT}},
                 {well_known_oid::pg_constraint_table,
                  well_known_oid::pg_class_table,
                  well_known_oid::pg_namespace_table,
                  well_known_oid::pg_database_table},
                 &referential_constraints_body},
            };
            return views;
        }

        // The relations with a pg_index row, as `ix` (id): a relation without one has no row here.
        constexpr const char* indexed_relations =
            " LEFT JOIN (SELECT indrelid AS id FROM pg_catalog.pg_index_store GROUP BY indrelid) ix ON ix.id = c.oid";

        std::string pg_tables_body(const shown_t&) {
            return "SELECT CAST(n.nspname AS text) AS schemaname, CAST(c.relname AS text) AS tablename, "
                   "CAST('" +
                   std::string{well_known_oid::default_role_name} +
                   "' AS text) AS tableowner, CAST(NULL AS text) AS tablespace, CAST(ix.id IS NOT NULL AS boolean) "
                   "AS hasindexes, CAST(false AS boolean) AS hasrules, CAST(false AS boolean) AS hastriggers, "
                   "CAST(false AS boolean) AS rowsecurity FROM " +
                   presented_classes() +
                   " c JOIN "
                   "pg_catalog.pg_namespace n "
                   "ON n.oid = c.relnamespace" +
                   std::string{indexed_relations} +
                   " WHERE c.relkind IN ('r','p') AND n.nspname NOT LIKE 'pg_%' AND n.nspname <> 'information_schema'";
        }

        std::string pg_views_body(const shown_t&) {
            return "SELECT CAST(n.nspname AS text) AS schemaname, CAST(c.relname AS text) AS viewname, "
                   "CAST('" +
                   std::string{well_known_oid::default_role_name} +
                   "' AS text) AS viewowner, CAST(pg_get_viewdef(c.oid) AS text) AS definition FROM " +
                   presented_classes() +
                   " c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE "
                   "c.relkind = 'v' AND n.nspname NOT LIKE 'pg_%' AND n.nspname <> 'information_schema'";
        }

        // ispopulated is NULL: the catalog does not record whether REFRESH has filled a materialized view.
        std::string pg_matviews_body(const shown_t&) {
            return "SELECT CAST(n.nspname AS text) AS schemaname, CAST(c.relname AS text) AS matviewname, "
                   "CAST('" +
                   std::string{well_known_oid::default_role_name} +
                   "' AS text) AS matviewowner, CAST(NULL AS text) AS tablespace, CAST(ix.id IS NOT NULL AS "
                   "boolean) AS hasindexes, CAST(NULL AS boolean) AS ispopulated, CAST(pg_get_viewdef(c.oid) AS text) "
                   "AS definition FROM " +
                   presented_classes() +
                   " c JOIN pg_catalog.pg_namespace n ON n.oid = "
                   "c.relnamespace" +
                   std::string{indexed_relations} + " WHERE c.relkind = 'm'";
        }

        // PostgreSQL 18 system_views.sql pg_indexes.
        std::string pg_indexes_body(const shown_t&) {
            return "SELECT CAST(n.nspname AS text) AS schemaname, CAST(c.relname AS text) AS tablename, CAST(i.relname "
                   "AS text) AS indexname, CAST(NULL AS text) AS tablespace, CAST(pg_get_indexdef(x.indexrelid) AS "
                   "text) AS indexdef FROM pg_catalog.pg_index_store x JOIN " +
                   presented_classes() +
                   " c ON c.oid = "
                   "x.indrelid JOIN " +
                   presented_classes() +
                   " i ON i.oid = x.indexrelid JOIN "
                   "pg_catalog.pg_namespace n ON "
                   "n.oid = c.relnamespace WHERE c.relkind IN ('r', 'm', 'p', 'g')";
        }

        // PostgreSQL 18 system_views.sql pg_sequences: every sequence is bigint with a cache of 1, and none has been
        // read from (no nextval), so last_value is NULL as PostgreSQL shows it then. data_type is text (PostgreSQL
        // regtype).
        std::string pg_sequences_body(const shown_t&) {
            return "SELECT CAST(n.nspname AS text) AS schemaname, CAST(c.relname AS text) AS sequencename, CAST('" +
                   std::string{well_known_oid::default_role_name} +
                   "' AS text) AS sequenceowner, CAST('bigint' AS text) AS data_type, s.seqstart AS start_value, "
                   "s.seqmin AS min_value, s.seqmax AS max_value, s.seqincrement AS increment_by, s.seqcycle AS "
                   "cycle, CAST(1 AS bigint) AS cache_size, CAST(NULL AS bigint) AS last_value FROM "
                   "pg_catalog.pg_sequence s JOIN " +
                   presented_classes() +
                   " c ON c.oid = s.seqrelid JOIN "
                   "pg_catalog.pg_namespace n ON n.oid = c.relnamespace";
        }

        // PostgreSQL 18 system_views.sql pg_roles, without rolconfig (no per-role settings are kept).
        std::string pg_roles_body(const shown_t&) {
            return "SELECT a.rolname, a.rolsuper, a.rolinherit, a.rolcreaterole, a.rolcreatedb, a.rolcanlogin, "
                   "a.rolreplication, a.rolconnlimit, CAST('********' AS text) AS rolpassword, a.rolvaliduntil, "
                   "a.rolbypassrls, a.oid FROM pg_catalog.pg_authid a";
        }

        // A derived table (id, keys): per `table` row, the attnums of its attoid list `list`, in the list's order; the
        // attoids are columns of the relation in `relation`. A row with an empty list has no row here.
        std::string attnums_of(const char* table, const char* id, const char* list, const char* relation) {
            const std::string attoids = "string_to_array(s." + std::string{list} + ", ',')";
            return "(SELECT s." + std::string{id} + " AS id, array_agg(a.attnum ORDER BY array_position(" + attoids +
                   ", CAST(a.attoid AS text))) AS keys FROM pg_catalog." + table + " s JOIN " + presented_attributes() +
                   " a ON a.attrelid = s." + relation + " AND CAST(a.attoid AS text) = ANY(" + attoids +
                   ") GROUP BY s." + id + ")";
        }

        // PostgreSQL's conkey/confkey: the attnums of the key columns, int4[] (PostgreSQL int2[]).
        std::string pg_constraint_body(const shown_t&) {
            return "SELECT c.oid, c.conname, c.conrelid, c.contype, c.confrelid, k.keys AS conkey, f.keys AS confkey, "
                   "c.confmatchtype, c.confdeltype, c.confupdtype, c.conexpr FROM pg_catalog.pg_constraint_store c "
                   "LEFT JOIN " +
                   attnums_of("pg_constraint_store", "oid", "conkey", "conrelid") + " k ON k.id = c.oid LEFT JOIN " +
                   attnums_of("pg_constraint_store", "oid", "confkey", "confrelid") + " f ON f.id = c.oid";
        }

        // PostgreSQL's indkey: the attnums of the key columns, int4[] (PostgreSQL int2vector). No index is unique,
        // primary, an exclusion or on expressions; every key column is a key column (no INCLUDE).
        std::string pg_index_body(const shown_t&) {
            return "SELECT i.indexrelid, i.indrelid, CAST(coalesce(array_length(k.keys, 1), 0) AS smallint) AS "
                   "indnatts, CAST(coalesce(array_length(k.keys, 1), 0) AS smallint) AS indnkeyatts, CAST(false AS "
                   "boolean) AS indisunique, CAST(false AS boolean) AS indnullsnotdistinct, CAST(false AS boolean) AS "
                   "indisprimary, CAST(false AS boolean) AS indisexclusion, CAST(true AS boolean) AS indimmediate, "
                   "CAST(false AS boolean) AS indisclustered, i.indisvalid, CAST(false AS boolean) AS indcheckxmin, "
                   "i.indisvalid AS indisready, CAST(true AS boolean) AS indislive, CAST(false AS boolean) AS "
                   "indisreplident, k.keys AS indkey, CAST(NULL AS oid[]) AS indcollation, CAST(NULL AS oid[]) AS "
                   "indclass, CAST(NULL AS smallint[]) AS indoption, CAST(NULL AS text) AS indexprs, CAST(NULL AS "
                   "text) AS indpred, i.indtype FROM pg_catalog.pg_index_store i LEFT JOIN " +
                   attnums_of("pg_index_store", "indexrelid", "indkey", "indrelid") + " k ON k.id = i.indexrelid";
        }

        // PostgreSQL 18's pg_class, then otterbrix's relstoragemode. relnatts counts the columns ever added (a dropped
        // one keeps its attnum), relhasindex reads pg_index, relchecks the CHECK constraints; a view and a
        // materialized view have their rule. Nothing records whether REFRESH filled a materialized view
        // (relispopulated NULL), nor the pages (relpages 0); reltuples is a table's live rows, -1 for a relation
        // without rows of its own.
        std::string pg_class_body(const shown_t&) {
            return "SELECT c.oid, c.relname, c.relnamespace, c.reltype, CAST(0 AS oid) AS reloftype, CAST(" +
                   std::to_string(static_cast<unsigned>(well_known_oid::bootstrap_role)) +
                   " AS oid) AS relowner, CAST(0 AS oid) AS relam, CAST(0 AS oid) AS relfilenode, CAST(0 AS oid) AS "
                   "reltablespace, CAST(0 AS integer) AS relpages, CAST(CASE WHEN c.relkind IN ('r', 'm') THEN "
                   "pg_catalog.pg_stat_get_live_tuples(c.oid) ELSE -1 END AS real) AS reltuples, CAST(0 AS integer) "
                   "AS relallvisible, CAST(0 AS oid) AS reltoastrelid, CAST(ix.id IS NOT NULL AS boolean) AS "
                   "relhasindex, CAST(false AS boolean) AS relisshared, CAST('p' AS text) AS relpersistence, "
                   "c.relkind, CAST(coalesce(na.columns, 0) AS smallint) AS relnatts, CAST(coalesce(ck.checks, 0) AS "
                   "smallint) AS relchecks, CAST(c.relkind IN ('v', 'm') AS boolean) AS relhasrules, CAST(false AS "
                   "boolean) AS relhastriggers, CAST(false AS boolean) AS relhassubclass, CAST(false AS boolean) AS "
                   "relrowsecurity, CAST(false AS boolean) AS relforcerowsecurity, CAST(CASE WHEN c.relkind = 'm' THEN "
                   "NULL ELSE true END AS boolean) AS relispopulated, CAST('d' AS text) AS relreplident, "
                   "c.relispartition, CAST(0 AS oid) AS relrewrite, CAST(NULL AS text[]) AS relacl, CAST(NULL AS "
                   "text[]) AS reloptions, CAST(NULL AS text) AS relpartbound, c.relstoragemode FROM " +
                   presented_classes() + " c" + std::string{indexed_relations} +
                   " LEFT JOIN (SELECT attrelid AS id, count(*) AS columns FROM " + presented_attributes() +
                   " p WHERE attnum > 0 GROUP BY attrelid) na ON na.id = c.oid LEFT JOIN (SELECT conrelid AS id, "
                   "count(*) AS checks FROM pg_catalog.pg_constraint_store WHERE contype = 'c' GROUP BY conrelid) ck "
                   "ON ck.id = c.oid";
        }

        // PostgreSQL 18's pg_attribute, then otterbrix's own columns. attlen and attbyval are the type's (NULL for a
        // column of no pg_type row); there are no identity, generated or inherited columns, and no collations.
        std::string pg_attribute_body(const shown_t&) {
            return "SELECT a.attrelid, a.attname, a.atttypid, t.typlen AS attlen, a.attnum, CAST(NULL AS integer) AS "
                   "attcacheoff, a.atttypmod, a.attndims, t.typbyval AS attbyval, a.attnotnull, a.atthasdefault, "
                   "CAST(false AS boolean) AS atthasmissing, CAST('' AS text) AS attidentity, CAST('' AS text) AS "
                   "attgenerated, a.attisdropped, CAST(true AS boolean) AS attislocal, CAST(0 AS smallint) AS "
                   "attinhcount, CAST(NULL AS smallint) AS attstattarget, CAST(0 AS oid) AS attcollation, CAST(NULL "
                   "AS text[]) AS attacl, CAST(NULL AS text[]) AS attoptions, a.attoid, a.atttypspec, "
                   "a.added_at_commit_id, a.dropped_at_commit_id FROM " +
                   presented_attributes() +
                   " a LEFT JOIN "
                   "pg_catalog.pg_type t ON t.oid = a.atttypid";
        }

        types::complex_logical_type oid_list() { return types::complex_logical_type::create_list(logical_type::OID); }
        types::complex_logical_type smallint_list() {
            return types::complex_logical_type::create_list(logical_type::SMALLINT);
        }
        types::complex_logical_type text_list() { return types::complex_logical_type::create_list(logical_type::TEXT); }

        const std::vector<system_view_t>& pg_catalog_system_views() {
            static const std::vector<system_view_t> views{
                {"pg_tables",
                 {{"schemaname", logical_type::TEXT},
                  {"tablename", logical_type::TEXT},
                  {"tableowner", logical_type::TEXT},
                  {"tablespace", logical_type::TEXT},
                  {"hasindexes", logical_type::BOOLEAN},
                  {"hasrules", logical_type::BOOLEAN},
                  {"hastriggers", logical_type::BOOLEAN},
                  {"rowsecurity", logical_type::BOOLEAN}},
                 {well_known_oid::pg_class_table, well_known_oid::pg_namespace_table, well_known_oid::pg_index_table},
                 &pg_tables_body},
                {"pg_views",
                 {{"schemaname", logical_type::TEXT},
                  {"viewname", logical_type::TEXT},
                  {"viewowner", logical_type::TEXT},
                  {"definition", logical_type::TEXT}},
                 {well_known_oid::pg_class_table, well_known_oid::pg_namespace_table},
                 &pg_views_body},
                {"pg_matviews",
                 {{"schemaname", logical_type::TEXT},
                  {"matviewname", logical_type::TEXT},
                  {"matviewowner", logical_type::TEXT},
                  {"tablespace", logical_type::TEXT},
                  {"hasindexes", logical_type::BOOLEAN},
                  {"ispopulated", logical_type::BOOLEAN},
                  {"definition", logical_type::TEXT}},
                 {well_known_oid::pg_class_table, well_known_oid::pg_namespace_table, well_known_oid::pg_index_table},
                 &pg_matviews_body},
                {"pg_roles",
                 {{"rolname", logical_type::TEXT},
                  {"rolsuper", logical_type::BOOLEAN},
                  {"rolinherit", logical_type::BOOLEAN},
                  {"rolcreaterole", logical_type::BOOLEAN},
                  {"rolcreatedb", logical_type::BOOLEAN},
                  {"rolcanlogin", logical_type::BOOLEAN},
                  {"rolreplication", logical_type::BOOLEAN},
                  {"rolconnlimit", logical_type::INTEGER},
                  {"rolpassword", logical_type::TEXT},
                  {"rolvaliduntil", logical_type::TIMESTAMP_TZ},
                  {"rolbypassrls", logical_type::BOOLEAN},
                  {"oid", logical_type::OID}},
                 {well_known_oid::pg_authid_table},
                 &pg_roles_body},
                {"pg_constraint",
                 {{"oid", logical_type::OID},
                  {"conname", logical_type::TEXT},
                  {"conrelid", logical_type::OID},
                  {"contype", logical_type::TEXT},
                  {"confrelid", logical_type::OID},
                  {"conkey", types::complex_logical_type::create_list(logical_type::INTEGER)},
                  {"confkey", types::complex_logical_type::create_list(logical_type::INTEGER)},
                  {"confmatchtype", logical_type::TEXT},
                  {"confdeltype", logical_type::TEXT},
                  {"confupdtype", logical_type::TEXT},
                  {"conexpr", logical_type::TEXT}},
                 {well_known_oid::pg_constraint_table, well_known_oid::pg_attribute_table},
                 &pg_constraint_body},
                {"pg_index",
                 {{"indexrelid", logical_type::OID},
                  {"indrelid", logical_type::OID},
                  {"indnatts", logical_type::SMALLINT},
                  {"indnkeyatts", logical_type::SMALLINT},
                  {"indisunique", logical_type::BOOLEAN},
                  {"indnullsnotdistinct", logical_type::BOOLEAN},
                  {"indisprimary", logical_type::BOOLEAN},
                  {"indisexclusion", logical_type::BOOLEAN},
                  {"indimmediate", logical_type::BOOLEAN},
                  {"indisclustered", logical_type::BOOLEAN},
                  {"indisvalid", logical_type::BOOLEAN},
                  {"indcheckxmin", logical_type::BOOLEAN},
                  {"indisready", logical_type::BOOLEAN},
                  {"indislive", logical_type::BOOLEAN},
                  {"indisreplident", logical_type::BOOLEAN},
                  {"indkey", types::complex_logical_type::create_list(logical_type::INTEGER)},
                  {"indcollation", oid_list()},
                  {"indclass", oid_list()},
                  {"indoption", smallint_list()},
                  {"indexprs", logical_type::TEXT},
                  {"indpred", logical_type::TEXT},
                  {"indtype", logical_type::TEXT}},
                 {well_known_oid::pg_index_table, well_known_oid::pg_attribute_table},
                 &pg_index_body},
                {"pg_indexes",
                 {{"schemaname", logical_type::TEXT},
                  {"tablename", logical_type::TEXT},
                  {"indexname", logical_type::TEXT},
                  {"tablespace", logical_type::TEXT},
                  {"indexdef", logical_type::TEXT}},
                 {well_known_oid::pg_index_table, well_known_oid::pg_class_table, well_known_oid::pg_namespace_table},
                 &pg_indexes_body},
                {"pg_sequences",
                 {{"schemaname", logical_type::TEXT},
                  {"sequencename", logical_type::TEXT},
                  {"sequenceowner", logical_type::TEXT},
                  {"data_type", logical_type::TEXT},
                  {"start_value", logical_type::BIGINT},
                  {"min_value", logical_type::BIGINT},
                  {"max_value", logical_type::BIGINT},
                  {"increment_by", logical_type::BIGINT},
                  {"cycle", logical_type::BOOLEAN},
                  {"cache_size", logical_type::BIGINT},
                  {"last_value", logical_type::BIGINT}},
                 {well_known_oid::pg_sequence_table,
                  well_known_oid::pg_class_table,
                  well_known_oid::pg_namespace_table},
                 &pg_sequences_body},
                {"pg_class",
                 {{"oid", logical_type::OID},
                  {"relname", logical_type::TEXT},
                  {"relnamespace", logical_type::OID},
                  {"reltype", logical_type::OID},
                  {"reloftype", logical_type::OID},
                  {"relowner", logical_type::OID},
                  {"relam", logical_type::OID},
                  {"relfilenode", logical_type::OID},
                  {"reltablespace", logical_type::OID},
                  {"relpages", logical_type::INTEGER},
                  {"reltuples", logical_type::FLOAT},
                  {"relallvisible", logical_type::INTEGER},
                  {"reltoastrelid", logical_type::OID},
                  {"relhasindex", logical_type::BOOLEAN},
                  {"relisshared", logical_type::BOOLEAN},
                  {"relpersistence", logical_type::TEXT},
                  {"relkind", logical_type::TEXT},
                  {"relnatts", logical_type::SMALLINT},
                  {"relchecks", logical_type::SMALLINT},
                  {"relhasrules", logical_type::BOOLEAN},
                  {"relhastriggers", logical_type::BOOLEAN},
                  {"relhassubclass", logical_type::BOOLEAN},
                  {"relrowsecurity", logical_type::BOOLEAN},
                  {"relforcerowsecurity", logical_type::BOOLEAN},
                  {"relispopulated", logical_type::BOOLEAN},
                  {"relreplident", logical_type::TEXT},
                  {"relispartition", logical_type::BOOLEAN},
                  {"relrewrite", logical_type::OID},
                  {"relacl", text_list()},
                  {"reloptions", text_list()},
                  {"relpartbound", logical_type::TEXT},
                  {"relstoragemode", logical_type::TEXT}},
                 {well_known_oid::pg_class_table,
                  well_known_oid::pg_index_table,
                  well_known_oid::pg_attribute_table,
                  well_known_oid::pg_constraint_table},
                 &pg_class_body},
                {"pg_attribute",
                 {{"attrelid", logical_type::OID},
                  {"attname", logical_type::TEXT},
                  {"atttypid", logical_type::OID},
                  {"attlen", logical_type::SMALLINT},
                  {"attnum", logical_type::INTEGER},
                  {"attcacheoff", logical_type::INTEGER},
                  {"atttypmod", logical_type::INTEGER},
                  {"attndims", logical_type::SMALLINT},
                  {"attbyval", logical_type::BOOLEAN},
                  {"attnotnull", logical_type::BOOLEAN},
                  {"atthasdefault", logical_type::BOOLEAN},
                  {"atthasmissing", logical_type::BOOLEAN},
                  {"attidentity", logical_type::TEXT},
                  {"attgenerated", logical_type::TEXT},
                  {"attisdropped", logical_type::BOOLEAN},
                  {"attislocal", logical_type::BOOLEAN},
                  {"attinhcount", logical_type::SMALLINT},
                  {"attstattarget", logical_type::SMALLINT},
                  {"attcollation", logical_type::OID},
                  {"attacl", text_list()},
                  {"attoptions", text_list()},
                  {"attoid", logical_type::OID},
                  {"atttypspec", logical_type::TEXT},
                  {"added_at_commit_id", logical_type::BIGINT},
                  {"dropped_at_commit_id", logical_type::BIGINT}},
                 {well_known_oid::pg_attribute_table, well_known_oid::pg_type_table},
                 &pg_attribute_body},
                // Catalogs psql reads that otterbrix has no rows for: no inheritance, triggers, row security
                // policies, publications or extended statistics.
                {"pg_inherits",
                 {{"inhrelid", logical_type::OID},
                  {"inhparent", logical_type::OID},
                  {"inhseqno", logical_type::INTEGER},
                  {"inhdetachpending", logical_type::BOOLEAN}},
                 {well_known_oid::pg_namespace_table},
                 nullptr},
                {"pg_trigger",
                 {{"oid", logical_type::OID},
                  {"tgrelid", logical_type::OID},
                  {"tgparentid", logical_type::OID},
                  {"tgname", logical_type::TEXT},
                  {"tgfoid", logical_type::OID},
                  {"tgtype", logical_type::SMALLINT},
                  {"tgenabled", logical_type::TEXT},
                  {"tgisinternal", logical_type::BOOLEAN},
                  {"tgconstrrelid", logical_type::OID},
                  {"tgconstrindid", logical_type::OID},
                  {"tgconstraint", logical_type::OID},
                  {"tgdeferrable", logical_type::BOOLEAN},
                  {"tginitdeferred", logical_type::BOOLEAN},
                  {"tgnargs", logical_type::SMALLINT},
                  {"tgattr", smallint_list()},
                  {"tgargs", logical_type::TEXT},
                  {"tgqual", logical_type::TEXT},
                  {"tgoldtable", logical_type::TEXT},
                  {"tgnewtable", logical_type::TEXT}},
                 {well_known_oid::pg_namespace_table},
                 nullptr},
                {"pg_policy",
                 {{"oid", logical_type::OID},
                  {"polname", logical_type::TEXT},
                  {"polrelid", logical_type::OID},
                  {"polcmd", logical_type::TEXT},
                  {"polpermissive", logical_type::BOOLEAN},
                  {"polroles", oid_list()},
                  {"polqual", logical_type::TEXT},
                  {"polwithcheck", logical_type::TEXT}},
                 {well_known_oid::pg_namespace_table},
                 nullptr},
                {"pg_publication",
                 {{"oid", logical_type::OID},
                  {"pubname", logical_type::TEXT},
                  {"pubowner", logical_type::OID},
                  {"puballtables", logical_type::BOOLEAN},
                  {"pubinsert", logical_type::BOOLEAN},
                  {"pubupdate", logical_type::BOOLEAN},
                  {"pubdelete", logical_type::BOOLEAN},
                  {"pubtruncate", logical_type::BOOLEAN},
                  {"pubviaroot", logical_type::BOOLEAN},
                  {"pubgencols", logical_type::TEXT}},
                 {well_known_oid::pg_namespace_table},
                 nullptr},
                {"pg_publication_rel",
                 {{"oid", logical_type::OID},
                  {"prpubid", logical_type::OID},
                  {"prrelid", logical_type::OID},
                  {"prqual", logical_type::TEXT},
                  {"prattrs", smallint_list()}},
                 {well_known_oid::pg_namespace_table},
                 nullptr},
                {"pg_publication_namespace",
                 {{"oid", logical_type::OID}, {"pnpubid", logical_type::OID}, {"pnnspid", logical_type::OID}},
                 {well_known_oid::pg_namespace_table},
                 nullptr},
                {"pg_statistic_ext",
                 {{"oid", logical_type::OID},
                  {"stxrelid", logical_type::OID},
                  {"stxname", logical_type::TEXT},
                  {"stxnamespace", logical_type::OID},
                  {"stxowner", logical_type::OID},
                  {"stxkeys", smallint_list()},
                  {"stxstattarget", logical_type::SMALLINT},
                  {"stxkind", text_list()},
                  {"stxexprs", logical_type::TEXT}},
                 {well_known_oid::pg_namespace_table},
                 nullptr},
            };
            return views;
        }

        // The view, its row type and array type, and its rule, besides one attoid per column.
        constexpr std::size_t oids_per_view = 4;

    } // namespace

    std::size_t information_schema_oid_demand() {
        std::size_t demand = 0;
        for (const auto& view : system_views()) {
            demand += oids_per_view + view.columns.size();
        }
        return demand;
    }

    std::vector<information_schema_view_t> information_schema_views() {
        std::vector<information_schema_view_t> views;
        std::size_t offset = 0;
        for (const auto& view : system_views()) {
            views.push_back({view.name, offset});
            offset += oids_per_view + view.columns.size();
        }
        return views;
    }

    std::string
    information_schema_view_body(const std::string& database, oid_t database_oid, std::string_view view_name) {
        const auto shown = shown_by(database, database_oid);
        for (const auto& view : system_views()) {
            if (view.name == view_name) {
                return body_of(view, shown);
            }
        }
        return {};
    }

    std::vector<catalog_write_t> build_information_schema_writes(std::pmr::memory_resource* resource,
                                                                 const std::string& database,
                                                                 oid_t database_oid,
                                                                 oid_t namespace_oid,
                                                                 oid_batch_t& oid_batch) {
        auto writes = build_information_schema_writes(resource,
                                                      database,
                                                      database_oid,
                                                      namespace_oid,
                                                      oid_batch,
                                                      std::vector<bool>(system_views().size(), true));
        // The full include always matches system_views(): the check is a guard for the caller that passes one.
        if (writes.has_error()) {
            return {};
        }
        return std::move(writes.value());
    }

    core::result_wrapper_t<std::vector<catalog_write_t>>
    build_information_schema_writes(std::pmr::memory_resource* resource,
                                    const std::string& database,
                                    oid_t database_oid,
                                    oid_t namespace_oid,
                                    oid_batch_t& oid_batch,
                                    const std::vector<bool>& include) {
        if (include.size() != system_views().size()) {
            return core::error_t{core::error_code_t::invalid_parameter,
                                 std::pmr::string{"build_information_schema_writes: include has " +
                                                      std::to_string(include.size()) + " flags for " +
                                                      std::to_string(system_views().size()) + " views",
                                                  resource}};
        }
        const shown_t shown = shown_by(database, database_oid);
        std::vector<catalog_write_t> writes;
        for (std::size_t index = 0; index < system_views().size(); ++index) {
            const auto& view = system_views()[index];
            if (!include[index]) {
                for (std::size_t skipped = 0; skipped < oids_per_view + view.columns.size(); ++skipped) {
                    static_cast<void>(oid_batch.allocate());
                }
                continue;
            }
            const oid_t view_oid = oid_batch.allocate();
            const oid_t row_type_oid = oid_batch.allocate();
            const oid_t row_array_oid = oid_batch.allocate();
            const oid_t rule_oid = oid_batch.allocate();
            const std::string name{view.name};
            writes.push_back(
                build_view_class_row(resource, view_oid, name, namespace_oid, relkind::view, row_type_oid));
            auto row_type = build_row_type_writes(resource, name, namespace_oid, view_oid, row_type_oid, row_array_oid);
            writes.insert(writes.end(),
                          std::make_move_iterator(row_type.begin()),
                          std::make_move_iterator(row_type.end()));

            std::vector<table::column_definition_t> columns;
            columns.reserve(view.columns.size());
            for (const auto& column : view.columns) {
                columns.emplace_back(column.name, column.type);
            }
            // Its names are pg_catalog's, which is pinned: bound, but no pg_depend edge, as PostgreSQL records none.
            std::vector<view_binding_t> bindings;
            for (const auto read : view.reads) {
                view_binding_t binding;
                binding.refkind = view_refkind::relation;
                binding.schema = core::schema_t{std::string{"pg_catalog"}};
                binding.relname = core::relname_t{std::string{find_system_table(read)->name}};
                binding.refobjid = read;
                bindings.push_back(std::move(binding));
            }
            auto body = build_view_body_writes(resource,
                                               view_oid,
                                               columns,
                                               bindings,
                                               {},
                                               namespace_oid,
                                               rule_oid,
                                               name,
                                               body_of(view, shown),
                                               relkind::view,
                                               oid_batch);
            writes.insert(writes.end(), std::make_move_iterator(body.begin()), std::make_move_iterator(body.end()));
        }
        return writes;
    }

    std::size_t pg_catalog_view_oid_demand() {
        std::size_t demand = 0;
        for (const auto& view : pg_catalog_system_views()) {
            demand += oids_per_view + view.columns.size();
        }
        return demand;
    }

    std::vector<pg_catalog_view_t> pg_catalog_views() {
        std::vector<pg_catalog_view_t> views;
        std::size_t offset = 0;
        for (const auto& view : pg_catalog_system_views()) {
            views.push_back({view.name, offset});
            offset += oids_per_view + view.columns.size();
        }
        return views;
    }

    oid_t pg_catalog_view_oid(std::string_view name) {
        for (const auto& view : pg_catalog_views()) {
            if (view.name == name) {
                return oid_t{static_cast<unsigned>(FIRST_PG_CATALOG_VIEW_OID) + static_cast<unsigned>(view.oid_offset)};
            }
        }
        return INVALID_OID;
    }

    const std::vector<catalog_stand_in_t>& catalog_stand_ins() {
        static const std::vector<catalog_stand_in_t> stand_ins = [] {
            std::vector<catalog_stand_in_t> found;
            for (const auto& view : pg_catalog_views()) {
                if (const auto* store = find_system_table_by_name(view.name + "_store")) {
                    found.push_back({view.name, pg_catalog_view_oid(view.name), store->relation_oid});
                }
            }
            return found;
        }();
        return stand_ins;
    }

    core::result_wrapper_t<std::vector<catalog_write_t>>
    build_pg_catalog_views_writes(std::pmr::memory_resource* resource,
                                  oid_t namespace_oid,
                                  oid_batch_t& oid_batch,
                                  const std::vector<bool>& include) {
        if (include.size() != pg_catalog_system_views().size()) {
            return core::error_t{core::error_code_t::invalid_parameter,
                                 std::pmr::string{"build_pg_catalog_views_writes: include has " +
                                                      std::to_string(include.size()) + " flags for " +
                                                      std::to_string(pg_catalog_system_views().size()) + " views",
                                                  resource}};
        }
        std::vector<catalog_write_t> writes;
        for (std::size_t index = 0; index < pg_catalog_system_views().size(); ++index) {
            const auto& view = pg_catalog_system_views()[index];
            if (!include[index]) {
                for (std::size_t skipped = 0; skipped < oids_per_view + view.columns.size(); ++skipped) {
                    static_cast<void>(oid_batch.allocate());
                }
                continue;
            }
            const oid_t view_oid = oid_batch.allocate();
            const oid_t row_type_oid = oid_batch.allocate();
            const oid_t row_array_oid = oid_batch.allocate();
            const oid_t rule_oid = oid_batch.allocate();
            const std::string name{view.name};
            writes.push_back(
                build_view_class_row(resource, view_oid, name, namespace_oid, relkind::view, row_type_oid));
            auto row_type = build_row_type_writes(resource, name, namespace_oid, view_oid, row_type_oid, row_array_oid);
            writes.insert(writes.end(),
                          std::make_move_iterator(row_type.begin()),
                          std::make_move_iterator(row_type.end()));
            std::vector<table::column_definition_t> columns;
            columns.reserve(view.columns.size());
            for (const auto& column : view.columns) {
                columns.emplace_back(column.name, column.type);
            }
            std::vector<view_binding_t> bindings;
            for (const auto read : view.reads) {
                view_binding_t binding;
                binding.refkind = view_refkind::relation;
                binding.schema = core::schema_t{std::string{"pg_catalog"}};
                binding.relname = core::relname_t{std::string{find_system_table(read)->name}};
                binding.refobjid = read;
                bindings.push_back(std::move(binding));
            }
            auto body = build_view_body_writes(resource,
                                               view_oid,
                                               columns,
                                               bindings,
                                               {},
                                               namespace_oid,
                                               rule_oid,
                                               name,
                                               body_of(view, shown_t{}),
                                               relkind::view,
                                               oid_batch);
            writes.insert(writes.end(), std::make_move_iterator(body.begin()), std::make_move_iterator(body.end()));
        }
        return writes;
    }

} // namespace components::catalog
