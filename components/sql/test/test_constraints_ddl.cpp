#include <catch2/catch_test_macros.hpp>
#include <components/logical_plan/node_create_collection.hpp>
#include <components/logical_plan/node_create_macro.hpp>
#include <components/logical_plan/node_create_sequence.hpp>
#include <components/logical_plan/node_create_view.hpp>
#include <components/logical_plan/node_drop.hpp>
#include <components/sql/parser/parser.h>
#include <components/sql/parser/pg_functions.h>
#include <components/sql/test/parse_ok.hpp>
#include <components/sql/transformer/transformer.hpp>
#include <components/sql/transformer/utils.hpp>

using namespace components::sql;
using namespace components::logical_plan;
using namespace components::types;
using namespace components::sql::transform;
using namespace components::table;

namespace {
    // Transformer now wraps CREATE TABLE in sequence_t(resolve_*..., create_collection);
    // descend to the create_collection consumer for inspection.
    components::logical_plan::node_ptr ddl_consumer(components::logical_plan::node_ptr n) {
        if (n && n->type() == components::logical_plan::node_type::sequence_t) {
            return n->children().back();
        }
        return n;
    }
} // namespace

TEST_CASE("components::sql::constraints::not_null_and_default") {
    auto resource = core::pmr::otterbrix_resource();
    std::pmr::monotonic_buffer_resource arena_resource(&resource);
    transform::transformer transformer(&resource);

    SECTION("CREATE TABLE with NOT NULL") {
        auto stmt = parse_ok(&arena_resource, "CREATE TABLE db.tbl (id INTEGER NOT NULL, name TEXT)")->lst.front().data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto node = ddl_consumer(result.sub_queries.back());
        auto* data = static_cast<node_create_collection_t*>(node.get());

        const auto& col_defs = data->column_definitions();
        REQUIRE(col_defs.size() == 2);
        REQUIRE(col_defs[0].name() == "id");
        REQUIRE(col_defs[0].is_not_null() == true);
        REQUIRE(col_defs[1].name() == "name");
        REQUIRE(col_defs[1].is_not_null() == false);
    }

    SECTION("CREATE TABLE with DEFAULT") {
        auto stmt = parse_ok(&arena_resource, "CREATE TABLE db.tbl (id INTEGER, name TEXT DEFAULT 'unknown')")
                        ->lst.front()
                        .data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto node = ddl_consumer(result.sub_queries.back());
        auto* data = static_cast<node_create_collection_t*>(node.get());

        const auto& col_defs = data->column_definitions();
        REQUIRE(col_defs.size() == 2);
        REQUIRE(col_defs[0].name() == "id");
        REQUIRE(col_defs[0].has_default_value() == false);
        REQUIRE(col_defs[1].name() == "name");
        REQUIRE(col_defs[1].has_default_value() == true);
        REQUIRE(col_defs[1].default_value().get_value<std::string_view>(0) == "unknown");
    }

    SECTION("CREATE TABLE with NOT NULL and DEFAULT combined") {
        auto stmt = parse_ok(&arena_resource, "CREATE TABLE db.tbl (id INTEGER NOT NULL, score DOUBLE DEFAULT 0)")
                        ->lst.front()
                        .data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto node = ddl_consumer(result.sub_queries.back());
        auto* data = static_cast<node_create_collection_t*>(node.get());

        const auto& col_defs = data->column_definitions();
        REQUIRE(col_defs.size() == 2);
        REQUIRE(col_defs[0].name() == "id");
        REQUIRE(col_defs[0].is_not_null() == true);
        REQUIRE(col_defs[0].has_default_value() == false);
        REQUIRE(col_defs[1].name() == "score");
        REQUIRE(col_defs[1].has_default_value() == true);
    }

    SECTION("CREATE TABLE with PRIMARY KEY column-level") {
        auto stmt =
            parse_ok(&arena_resource, "CREATE TABLE db.tbl (id INTEGER PRIMARY KEY, name TEXT)")->lst.front().data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto node = ddl_consumer(result.sub_queries.back());
        auto* data = static_cast<node_create_collection_t*>(node.get());

        const auto& col_defs = data->column_definitions();
        REQUIRE(col_defs.size() == 2);
        // PRIMARY KEY implies NOT NULL
        REQUIRE(col_defs[0].name() == "id");
        REQUIRE(col_defs[0].is_not_null() == true);
    }

    SECTION("CREATE TABLE with table-level PRIMARY KEY") {
        auto stmt = parse_ok(&arena_resource, "CREATE TABLE db.tbl (id INTEGER, name TEXT, PRIMARY KEY (id))")
                        ->lst.front()
                        .data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto node = ddl_consumer(result.sub_queries.back());
        auto* data = static_cast<node_create_collection_t*>(node.get());

        const auto& constraints = data->constraints();
        REQUIRE(constraints.size() == 1);
        REQUIRE(constraints[0].type == table_constraint_type::PRIMARY_KEY);
        REQUIRE(constraints[0].columns.size() == 1);
        REQUIRE(constraints[0].columns[0] == "id");
    }

    SECTION("CREATE TABLE with table-level UNIQUE") {
        auto stmt =
            parse_ok(&arena_resource, "CREATE TABLE db.tbl (id INTEGER, email TEXT, UNIQUE (email))")->lst.front().data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto node = ddl_consumer(result.sub_queries.back());
        auto* data = static_cast<node_create_collection_t*>(node.get());

        const auto& constraints = data->constraints();
        REQUIRE(constraints.size() == 1);
        REQUIRE(constraints[0].type == table_constraint_type::UNIQUE);
        REQUIRE(constraints[0].columns.size() == 1);
        REQUIRE(constraints[0].columns[0] == "email");
    }
}

TEST_CASE("components::sql::sequence") {
    auto resource = core::pmr::otterbrix_resource();
    std::pmr::monotonic_buffer_resource arena_resource(&resource);
    transform::transformer transformer(&resource);

    SECTION("CREATE SEQUENCE basic") {
        auto stmt = parse_ok(&arena_resource, "CREATE SEQUENCE db.my_seq")->lst.front().data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto node = ddl_consumer(result.sub_queries.back());
        REQUIRE(node->type() == node_type::create_sequence_t);
        // to_string carries no db name: namespace resolution is by sibling OID.
        REQUIRE(node->to_string() == "$create_sequence: my_seq");
    }

    SECTION("CREATE SEQUENCE with options") {
        auto stmt = parse_ok(&arena_resource, "CREATE SEQUENCE db.my_seq START 10 INCREMENT 2")->lst.front().data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto node = ddl_consumer(result.sub_queries.back());
        REQUIRE(node->type() == node_type::create_sequence_t);
        auto* seq = static_cast<node_create_sequence_t*>(node.get());
        REQUIRE(seq->start() == 10);
        REQUIRE(seq->increment() == 2);
    }

    SECTION("DROP SEQUENCE") {
        auto stmt = parse_ok(&arena_resource, "DROP SEQUENCE db.my_seq")->lst.front().data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto node = result.sub_queries.back();
        // DROP SEQUENCE registers a namespace + table lookup; the drop node itself
        // is the plan root and carries the names.
        REQUIRE(node->type() == node_type::drop_t);
        REQUIRE(result.catalog_resolves.namespaces->entries().size() == 1);
        REQUIRE(result.catalog_resolves.tables->entries().size() == 1);
    }
}

TEST_CASE("components::sql::view") {
    auto resource = core::pmr::otterbrix_resource();
    std::pmr::monotonic_buffer_resource arena_resource(&resource);

    SECTION("CREATE VIEW") {
        const char* sql = "CREATE VIEW db.my_view AS SELECT * FROM db.tbl";
        transform::transformer transformer(&resource, sql);
        auto stmt = parse_ok(&arena_resource, sql)->lst.front().data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto node = result.sub_queries.back();
        REQUIRE(node->type() == node_type::create_view_t);
        REQUIRE(result.catalog_resolves.namespaces->entries().size() == 1);
    }

    SECTION("CREATE VIEW without the statement text is refused, not guessed") {
        transform::transformer transformer(&resource);
        auto stmt = parse_ok(&arena_resource, "CREATE VIEW db.my_view AS SELECT * FROM db.tbl")->lst.front().data;
        auto wrapped = transformer.transform(pg_cell_to_node_cast(stmt)).finalize();
        REQUIRE(wrapped.has_error());
    }

    SECTION("CREATE VIEW body is the text that was written, whatever the spacing") {
        // A newline after AS, and `AS(SELECT ...)` with no space: both defeat an
        // " AS " substring search, which then falls back to "SELECT *".
        for (const char* sql : {"CREATE VIEW db.my_view AS\nSELECT id FROM db.tbl WHERE id > 10",
                                "CREATE VIEW db.my_view AS(SELECT id FROM db.tbl WHERE id > 10)"}) {
            transform::transformer transformer(&resource, sql);
            auto stmt = parse_ok(&arena_resource, sql)->lst.front().data;
            auto result = ([](auto _w) {
                REQUIRE_FALSE(_w.has_error());
                return _w.value();
            }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
            auto view_node = boost::static_pointer_cast<node_create_view_t>(result.sub_queries.back());
            INFO(sql);
            REQUIRE(view_node->query_sql().find("SELECT id FROM db.tbl WHERE id > 10") != std::string::npos);
        }
    }

    SECTION("CREATE VIEW keeps WITH CHECK OPTION out of the stored body") {
        const char* sql = "CREATE VIEW db.my_view AS SELECT id FROM db.tbl WITH CHECK OPTION";
        transform::transformer transformer(&resource, sql);
        auto stmt = parse_ok(&arena_resource, sql)->lst.front().data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto view_node = boost::static_pointer_cast<node_create_view_t>(result.sub_queries.back());
        REQUIRE(view_node->query_sql() == "SELECT id FROM db.tbl");
    }

    SECTION("CREATE VIEW with a column alias list stores the renaming wrapper") {
        // Since 04 the list rides pg_rewrite as the wrapper a read re-parses (PostgreSQL writes its rule
        // with the aliases applied); the body itself stays verbatim inside.
        const char* sql = "CREATE VIEW db.my_view (x) AS SELECT id FROM db.tbl -- trailing\n";
        transform::transformer transformer(&resource, sql);
        auto stmt = parse_ok(&arena_resource, sql)->lst.front().data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto view_node = boost::static_pointer_cast<node_create_view_t>(result.sub_queries.back());
        REQUIRE(view_node->query_sql() == "SELECT * FROM (SELECT id FROM db.tbl -- trailing\n) AS \"my_view\" (\"x\")");
    }

    SECTION("CREATE VIEW with raw_sql extracts query") {
        const char* sql = "CREATE VIEW db.my_view AS SELECT id, name FROM db.tbl WHERE id > 10";
        transform::transformer transformer(&resource, sql);
        auto stmt = parse_ok(&arena_resource, sql)->lst.front().data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto view_node = boost::static_pointer_cast<node_create_view_t>(result.sub_queries.back());
        REQUIRE(view_node->type() == node_type::create_view_t);
        REQUIRE(view_node->query_sql() == "SELECT id, name FROM db.tbl WHERE id > 10");
    }

    SECTION("DROP VIEW") {
        transform::transformer transformer(&resource);
        auto stmt = parse_ok(&arena_resource, "DROP VIEW db.my_view")->lst.front().data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto node = result.sub_queries.back();
        // DROP VIEW registers a namespace + table lookup; the drop node is the root.
        REQUIRE(node->type() == node_type::drop_t);
        REQUIRE(result.catalog_resolves.namespaces->entries().size() == 1);
        REQUIRE(result.catalog_resolves.tables->entries().size() == 1);
    }
}

TEST_CASE("components::sql::check_constraint_whitelist") {
    auto resource = core::pmr::otterbrix_resource();
    std::pmr::monotonic_buffer_resource arena_resource(&resource);

    // What the catalog stores for a CHECK is the expression as written, taken out of the
    // statement text — so each case has to transform its own statement, with that text.
    auto stored_check = [&](const char* sql) -> core::result_wrapper_t<std::string> {
        auto stmt = linitial(parse_ok(&arena_resource, sql));
        transform::transformer local(&resource, sql);
        auto transformed = local.transform(pg_cell_to_node_cast(stmt)).finalize();
        if (transformed.has_error()) {
            return transformed.error();
        }
        auto node = ddl_consumer(transformed.value().sub_queries.back());
        auto* data = static_cast<node_create_collection_t*>(node.get());
        if (data->constraints().size() != 1) {
            return core::error_t{core::error_code_t::internal_error,
                                 std::pmr::string{"expected exactly one constraint", &resource}};
        }
        return data->constraints()[0].check_expression;
    };

    auto stored = [&](const char* sql) {
        auto result = stored_check(sql);
        INFO(sql);
        REQUIRE_FALSE(result.has_error());
        return result.value();
    };

    // A CHECK admits what a row predicate admits, and the text kept is the text written.
    SECTION("the expression is stored as written") {
        CHECK(stored("CREATE TABLE t (x INTEGER, CHECK(x > 0))") == "x > 0");
        CHECK(stored("CREATE TABLE t (x INTEGER, CHECK(x IS NOT NULL))") == "x IS NOT NULL");
        CHECK(stored("CREATE TABLE t (x INTEGER, CHECK(x > 0 AND x < 100))") == "x > 0 AND x < 100");
        CHECK(stored("CREATE TABLE t (x INTEGER, CHECK(NOT (x > 0)))") == "NOT (x > 0)");
        CHECK(stored("CREATE TABLE t (x INTEGER, CHECK(abs(x) > 0))") == "abs(x) > 0");
        CHECK(stored("CREATE TABLE t (x INTEGER, CHECK(x * -1 > 0))") == "x * -1 > 0");
    }

    // Column-level CHECK reaches extract_column_constraints, table-level reaches
    // extract_table_constraints; both must stamp the same Constraint::location.
    SECTION("a column-level CHECK is stored the same way") {
        CHECK(stored("CREATE TABLE t (x INTEGER CHECK(x > 0))") == "x > 0");
        CHECK(stored("CREATE TABLE t (x INTEGER CONSTRAINT ck CHECK(x > 0 AND x < 100))") == "x > 0 AND x < 100");
    }

    // gram.y desugars BETWEEN into an AND of two comparisons, but the stored text is the source, spelled as written.
    SECTION("BETWEEN keeps its written spelling") {
        CHECK(stored("CREATE TABLE t (x INTEGER, CHECK(x BETWEEN 1 AND 10))") == "x BETWEEN 1 AND 10");
    }

    // The slice steps over whole lexical regions, not raw characters.
    SECTION("parens and operators inside a string literal are not punctuation") {
        CHECK(stored("CREATE TABLE t (s TEXT, CHECK(s = 'a > b'))") == "s = 'a > b'");
        CHECK(stored("CREATE TABLE t (s TEXT, CHECK(s <> ')'))") == "s <> ')'");
    }

    // Without the statement text there is nothing to read the expression out of.
    SECTION("a transformer with no statement text refuses") {
        const char* sql = "CREATE TABLE t (x INTEGER, CHECK(x > 0))";
        auto stmt = linitial(parse_ok(&arena_resource, sql));
        transform::transformer local(&resource);
        REQUIRE(local.transform(pg_cell_to_node_cast(stmt)).finalize().has_error());
    }
}

TEST_CASE("components::sql::macro") {
    auto resource = core::pmr::otterbrix_resource();
    std::pmr::monotonic_buffer_resource arena_resource(&resource);
    transform::transformer transformer(&resource);

    SECTION("DROP FUNCTION (macro)") {
        auto stmt = parse_ok(&arena_resource, "DROP FUNCTION db.my_macro()")->lst.front().data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto node = result.sub_queries.back();
        // DROP FUNCTION registers a namespace + table lookup; the drop node is the root.
        REQUIRE(node->type() == node_type::drop_t);
        REQUIRE(result.catalog_resolves.namespaces->entries().size() == 1);
        REQUIRE(result.catalog_resolves.tables->entries().size() == 1);
    }

    SECTION("DROP FUNCTION simple name") {
        auto stmt = parse_ok(&arena_resource, "DROP FUNCTION my_macro()")->lst.front().data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto node = result.sub_queries.back();
        // No db prefix → the table lookup carries an empty dbname, and no namespace
        // lookup is registered at all.
        REQUIRE(node->type() == node_type::drop_t);
        REQUIRE(result.catalog_resolves.namespaces == nullptr);
        REQUIRE(result.catalog_resolves.tables->entries().size() == 1);
    }
}

#include <components/logical_plan/node_create_database.hpp>

// PostgreSQL CREATE DATABASE / CREATE TABLE IF NOT EXISTS — parser & transformer
// propagate the if_not_exists flag through to the logical plan nodes. Dispatcher
// short-circuits on existing target without erroring (covered in integration tests).
TEST_CASE("components::sql::if_not_exists") {
    auto resource = core::pmr::otterbrix_resource();
    std::pmr::monotonic_buffer_resource arena_resource(&resource);
    transform::transformer transformer(&resource);

    SECTION("CREATE DATABASE without IF NOT EXISTS") {
        // Transformer wraps create_database in sequence_t(resolve_namespace, create_database).
        // dbname lives in the resolve_namespace sibling; flag is on the create_database node.
        auto stmt = parse_ok(&arena_resource, "CREATE DATABASE mydb")->lst.front().data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto node = ddl_consumer(result.sub_queries.back());
        auto* d = static_cast<node_create_database_t*>(node.get());
        REQUIRE_FALSE(d->if_not_exists());
    }

    SECTION("CREATE DATABASE IF NOT EXISTS sets flag") {
        auto stmt = parse_ok(&arena_resource, "CREATE DATABASE IF NOT EXISTS mydb")->lst.front().data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto node = ddl_consumer(result.sub_queries.back());
        auto* d = static_cast<node_create_database_t*>(node.get());
        REQUIRE(d->if_not_exists());
    }

    SECTION("CREATE TABLE IF NOT EXISTS sets flag on collection node") {
        auto stmt = parse_ok(&arena_resource, "CREATE TABLE IF NOT EXISTS db.tbl (id INTEGER)")->lst.front().data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto node = ddl_consumer(result.sub_queries.back());
        auto* cc = static_cast<node_create_collection_t*>(node.get());
        REQUIRE(cc->target().collection.t == "tbl");
        REQUIRE(cc->if_not_exists());
    }

    SECTION("CREATE TABLE without IF NOT EXISTS leaves flag false") {
        auto stmt = parse_ok(&arena_resource, "CREATE TABLE db.tbl (id INTEGER)")->lst.front().data;
        auto result = ([](auto _w) {
            REQUIRE_FALSE(_w.has_error());
            return _w.value();
        }(transformer.transform(pg_cell_to_node_cast(stmt)).finalize()));
        auto node = ddl_consumer(result.sub_queries.back());
        auto* cc = static_cast<node_create_collection_t*>(node.get());
        REQUIRE_FALSE(cc->if_not_exists());
    }
}

// scan.l's process_integer_literal sends every literal outside int32 out as FCONST/T_Float, so a
// bare intVal() on e.g. MAXVALUE 9223372036854775807 reads the Value union's char* half as a number.
TEST_CASE("components::sql::sequence_bounds_are_read_by_node_tag") {
    auto resource = core::pmr::otterbrix_resource();
    std::pmr::monotonic_buffer_resource arena_resource(&resource);
    transform::transformer transformer(&resource);

    auto plan_of = [&](const char* query) {
        auto stmt = parse_ok(&arena_resource, query)->lst.front().data;
        return transformer.transform(pg_cell_to_node_cast(stmt)).finalize();
    };
    auto sequence_of = [&](const char* query) {
        auto result = plan_of(query);
        REQUIRE_FALSE(result.has_error());
        auto node = ddl_consumer(result.value().sub_queries.back());
        REQUIRE(node->type() == node_type::create_sequence_t);
        return boost::static_pointer_cast<node_create_sequence_t>(node);
    };

    SECTION("a bound outside int32 is the value that was written, not a pointer") {
        // Read through a bare intVal(): the bit pattern of the char* holding "5000000000".
        auto seq = sequence_of("CREATE SEQUENCE db.big_seq START WITH 5000000000");
        CHECK(seq->start() == 5000000000LL);
    }

    SECTION("the int64 ceiling round-trips exactly") {
        auto seq = sequence_of("CREATE SEQUENCE db.max_seq MAXVALUE 9223372036854775807");
        CHECK(seq->max_value() == std::numeric_limits<int64_t>::max());
    }

    SECTION("a negative bound outside int32 keeps its sign") {
        auto seq = sequence_of("CREATE SEQUENCE db.neg_seq MINVALUE -5000000000 START WITH -4000000000");
        CHECK(seq->min_value() == -5000000000LL);
        CHECK(seq->start() == -4000000000LL);
    }

    SECTION("a fractional bound is refused, not rounded or read as a pointer") {
        // PostgreSQL runs the FCONST text through int8in and rejects "1.5"; so do we.
        auto result = plan_of("CREATE SEQUENCE db.frac_seq START WITH 1.5");
        REQUIRE(result.has_error());
        CHECK(std::string{result.error().what}.find("1.5") != std::string::npos);
        CHECK(std::string{result.error().what}.find("start") != std::string::npos);
    }

    SECTION("every bound option is checked, not just START") {
        REQUIRE(plan_of("CREATE SEQUENCE db.s1 INCREMENT BY 2.5").has_error());
        REQUIRE(plan_of("CREATE SEQUENCE db.s2 MINVALUE 0.5").has_error());
        REQUIRE(plan_of("CREATE SEQUENCE db.s3 MAXVALUE 1e6").has_error());
    }

    SECTION("a bound wider than int64 is refused rather than truncated") {
        REQUIRE(plan_of("CREATE SEQUENCE db.huge_seq MAXVALUE 99999999999999999999").has_error());
    }

    SECTION("plain int32 bounds are unchanged") {
        auto seq = sequence_of("CREATE SEQUENCE db.small_seq START 10 INCREMENT 2 MINVALUE 5 MAXVALUE 100");
        CHECK(seq->start() == 10);
        CHECK(seq->increment() == 2);
        CHECK(seq->min_value() == 5);
        CHECK(seq->max_value() == 100);
    }
}
