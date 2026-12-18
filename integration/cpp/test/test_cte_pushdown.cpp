// Predicate pushdown INTO a (non-recursive) CTE / FROM-subquery body.
//
// A non-recursive CTE reference is INLINED by the SQL transformer as a table-scan
// aggregate (the CTE body) directly below the consumer aggregate that carries the
// outer WHERE. The optimizer (pushdown_filter) pushes the consumer's pushable WHERE
// conjuncts INTO that body so the filter reaches the base scan: the disk then takes a
// plain compare as the WHERE of the body's read (Seq Scan, storage_offer) = disk pushdown +
// column pruning, instead of a Filter above a Project above a Seq Scan.
//
// EXPLAIN signal used below:
//   * pushed     -> the pushable conjunct fuses into the scan; there is NO "Filter"
//                   line for it (matches a direct `... FROM t WHERE ...`, which renders
//                   `Project -> Seq Scan on t`).
//   * NOT pushed -> a "Filter" line remains above the body's Project / Limit.
//
// The predicate reads columns by PATH INDEX against the BASE scan: a column the body
// projection passes through unchanged is pushed re-addressed to its base column, so a
// reorder (SELECT b,a) pushes too. Renamed/computed CTE-output columns (SELECT a AS x) are a
// separate PRE-EXISTING resolution limitation (`WHERE x` fails to resolve regardless of
// pushdown) and are intentionally not exercised here.

#include "integration_fixture_path.hpp"
#include "test_config.hpp"

#include <catch2/catch_test_macros.hpp>

#include <components/cursor/cursor.hpp>

#include <string>
#include <string_view>

using namespace components::cursor;

namespace {

    std::string plan_text(const cursor_t_ptr& cur) {
        std::string out;
        for (std::size_t r = 0; r < cur->size(); ++r) {
            auto cell0 = cur->get<std::string_view>(0, r);
            REQUIRE_FALSE(cell0.has_error());
            out += std::string(cell0.value());
            out += '\n';
        }
        return out;
    }

    bool contains(const std::string& hay, const std::string& needle) { return hay.find(needle) != std::string::npos; }

    // TestDatabase.big rows: a in {1,2,3,6,7,8}; a>5 -> {6,7,8}; a<3 -> {1,2}.
    // b = a*10, c = a*100 (so c>50 holds for every a>5 row).
    void setup(otterbrix::wrapper_dispatcher_t* dispatcher) {
        {
            auto s = otterbrix::session_id_t();
            dispatcher->execute_sql(s, "CREATE SCHEMA TestDatabase;");
        }
        {
            auto s = otterbrix::session_id_t();
            REQUIRE(dispatcher->execute_sql(s, "CREATE TABLE TestDatabase.big(a int, b int, c int);")->is_success());
        }
        {
            auto s = otterbrix::session_id_t();
            REQUIRE(dispatcher
                        ->execute_sql(s,
                                      "INSERT INTO TestDatabase.big (a, b, c) VALUES "
                                      "(1,10,100),(2,20,200),(3,30,300),(6,60,600),(7,70,700),(8,80,800);")
                        ->is_success());
        }
    }

} // namespace

TEST_CASE("integration::cte_pushdown::pushes_into_body") {
    auto config = test_create_config(integration_fixture_path("test_cte_pushdown/pos"));
    test_clear_directory(config);
    test_spaces space(config);
    auto* dispatcher = space.dispatcher();
    setup(dispatcher);

    INFO("POSITIVE identity projection: WHERE reaches big's scan (no residual Filter)");
    {
        auto s = otterbrix::session_id_t();
        auto plan = dispatcher->execute_sql(
            s,
            "EXPLAIN WITH c AS (SELECT a,b FROM TestDatabase.big) SELECT * FROM c WHERE a > 5;");
        REQUIRE(plan->is_success());
        const auto t = plan_text(plan);
        REQUIRE(contains(t, "Seq Scan on big"));
        REQUIRE_FALSE(contains(t, "Filter")); // fused into the scan -> pushed

        auto s2 = otterbrix::session_id_t();
        auto cur =
            dispatcher->execute_sql(s2, "WITH c AS (SELECT a,b FROM TestDatabase.big) SELECT * FROM c WHERE a > 5;");
        REQUIRE(cur->is_success());
        REQUIRE(cur->size() == 3);
    }

    INFO("POSITIVE SELECT * body: filter fuses into the scan");
    {
        auto s = otterbrix::session_id_t();
        auto plan =
            dispatcher->execute_sql(s,
                                    "EXPLAIN WITH c AS (SELECT * FROM TestDatabase.big) SELECT * FROM c WHERE a > 5;");
        REQUIRE(plan->is_success());
        const auto t = plan_text(plan);
        REQUIRE(contains(t, "Seq Scan on big"));
        REQUIRE_FALSE(contains(t, "Filter"));

        auto s2 = otterbrix::session_id_t();
        auto cur =
            dispatcher->execute_sql(s2, "WITH c AS (SELECT * FROM TestDatabase.big) SELECT * FROM c WHERE a > 5;");
        REQUIRE(cur->is_success());
        REQUIRE(cur->size() == 3);
    }

    INFO("POSITIVE body with its own WHERE: outer filter MERGES into the body scan");
    {
        auto s = otterbrix::session_id_t();
        auto plan = dispatcher->execute_sql(
            s,
            "EXPLAIN WITH c AS (SELECT a,b FROM TestDatabase.big WHERE b > 0) SELECT * FROM c WHERE a > 5;");
        REQUIRE(plan->is_success());
        const auto t = plan_text(plan);
        REQUIRE(contains(t, "Seq Scan on big"));
        REQUIRE_FALSE(contains(t, "Filter")); // both b>0 and a>5 fused into the scan

        auto s2 = otterbrix::session_id_t();
        auto cur = dispatcher->execute_sql(
            s2,
            "WITH c AS (SELECT a,b FROM TestDatabase.big WHERE b > 0) SELECT * FROM c WHERE a > 5;");
        REQUIRE(cur->is_success());
        REQUIRE(cur->size() == 3); // b>0 keeps all; a>5 -> {6,7,8}
    }

    INFO("POSITIVE partial push: a (prefix-identity) reaches the scan, c (ordinal!=base index) stays residual");
    {
        // Body SELECT a, c: a is output ordinal 0 == base index 0 (pushable);
        // c is output ordinal 1 but base index 2 (NOT prefix-identity) -> stays as a Filter
        // above the Project. Both `c` refs are real base columns (no rename), so both resolve.
        auto s = otterbrix::session_id_t();
        auto plan = dispatcher->execute_sql(
            s,
            "EXPLAIN WITH c AS (SELECT a,c FROM TestDatabase.big) SELECT * FROM c WHERE a > 5 AND c > 50;");
        REQUIRE(plan->is_success());
        const auto t = plan_text(plan);
        REQUIRE(contains(t, "Seq Scan on big"));
        REQUIRE(contains(t, "Filter")); // residual c>50 remains above the body

        auto s2 = otterbrix::session_id_t();
        auto cur = dispatcher->execute_sql(
            s2,
            "WITH c AS (SELECT a,c FROM TestDatabase.big) SELECT * FROM c WHERE a > 5 AND c > 50;");
        REQUIRE(cur->is_success());
        REQUIRE(cur->size() == 3); // a>5 -> {6,7,8}; their c = {600,700,800} all > 50
    }
}

TEST_CASE("integration::cte_pushdown::negatives_stay_correct") {
    auto config = test_create_config(integration_fixture_path("test_cte_pushdown/neg"));
    test_clear_directory(config);
    test_spaces space(config);
    auto* dispatcher = space.dispatcher();
    setup(dispatcher);

    INFO("NEGATIVE LIMIT: filter must NOT sink below ORDER BY .. LIMIT");
    {
        auto s = otterbrix::session_id_t();
        auto plan = dispatcher->execute_sql(
            s,
            "EXPLAIN WITH c AS (SELECT a FROM TestDatabase.big ORDER BY a LIMIT 3) SELECT * FROM c WHERE a > 5;");
        REQUIRE(plan->is_success());
        const auto t = plan_text(plan);
        REQUIRE(contains(t, "Filter")); // WHERE stays ABOVE the Limit
        REQUIRE(contains(t, "Limit"));
        REQUIRE(t.find("Filter") < t.find("Limit")); // Filter is above Limit in the tree

        auto s2 = otterbrix::session_id_t();
        auto cur = dispatcher->execute_sql(
            s2,
            "WITH c AS (SELECT a FROM TestDatabase.big ORDER BY a LIMIT 3) SELECT * FROM c WHERE a > 5;");
        REQUIRE(cur->is_success());
        // ORDER BY a LIMIT 3 -> {1,2,3}; then a>5 -> {} (0). A wrong push-below-LIMIT -> {6,7,8} (3).
        REQUIRE(cur->size() == 0);
    }

    INFO("reorder projection: SELECT b,a pushes with `a` re-addressed to its base column");
    {
        // Kept at its output ordinal (1), `a` would index base column `b` at the scan -> wrong rows; the push
        // re-addresses it to the column the projection passes through.
        auto s = otterbrix::session_id_t();
        auto plan = dispatcher->execute_sql(
            s,
            "EXPLAIN WITH c AS (SELECT b,a FROM TestDatabase.big) SELECT * FROM c WHERE a > 5;");
        REQUIRE(plan->is_success());
        REQUIRE_FALSE(contains(plan_text(plan), "Filter")); // fused into the scan

        auto s2 = otterbrix::session_id_t();
        auto cur =
            dispatcher->execute_sql(s2, "WITH c AS (SELECT b,a FROM TestDatabase.big) SELECT * FROM c WHERE a > 5;");
        REQUIRE(cur->is_success());
        REQUIRE(cur->size() == 3); // a>5 -> {6,7,8}, NOT b>5
    }

    INFO("NEGATIVE multi-reference: each inlined copy filtered independently, no cross-contamination");
    {
        // c is referenced twice with DIFFERENT filters. Each reference is inlined as its own
        // body; pushing a>5 into one and a<3 into the other must not corrupt the other arm.
        auto s2 = otterbrix::session_id_t();
        auto cur = dispatcher->execute_sql(s2,
                                           "WITH c AS (SELECT a FROM TestDatabase.big) "
                                           "SELECT a FROM c WHERE a > 5 "
                                           "UNION ALL "
                                           "SELECT a FROM c WHERE a < 3;");
        REQUIRE(cur->is_success());
        REQUIRE(cur->size() == 5); // {6,7,8} + {1,2}
    }
}

// A derived table that reorders its input over a join or a union: a WHERE moved into it reads the input, so its columns
// are re-addressed to the input's positions.
TEST_CASE("integration::cte_pushdown::reordered_body_over_a_join") {
    auto config = test_create_config(integration_fixture_path("test_cte_pushdown/reordered_join"));
    test_clear_directory(config);
    test_spaces space(config);
    auto* dispatcher = space.dispatcher();
    setup(dispatcher);
    auto run = [dispatcher](const std::string& sql) {
        auto session = otterbrix::session_id_t();
        auto cur = dispatcher->execute_sql(session, sql);
        INFO(sql);
        REQUIRE(cur->is_success());
        return cur;
    };
    run("CREATE TABLE TestDatabase.small(a int, d int);");
    run("INSERT INTO TestDatabase.small (a, d) VALUES (6, 1), (8, 3);");

    SECTION("inner join") {
        auto cur = run("SELECT d, b FROM (SELECT y.d, x.b, x.a FROM TestDatabase.big x JOIN TestDatabase.small y ON "
                       "y.a = x.a) q WHERE a = 6;");
        REQUIRE(cur->size() == 1);
        auto cell = cur->get<int32_t>(1, 0);
        REQUIRE_FALSE(cell.has_error());
        CHECK(cell.value() == 60);
    }
    SECTION("left join keeps the unmatched row") {
        auto cur = run("SELECT d, b FROM (SELECT y.d, x.b, x.a FROM TestDatabase.big x LEFT JOIN TestDatabase.small y "
                       "ON y.a = x.a) q WHERE a = 7;");
        REQUIRE(cur->size() == 1);
        auto cell = cur->get<int32_t>(1, 0);
        REQUIRE_FALSE(cell.has_error());
        CHECK(cell.value() == 70);
    }
    SECTION("a view") {
        run("CREATE VIEW TestDatabase.joined AS SELECT y.d, x.c, x.a FROM TestDatabase.big x LEFT JOIN "
            "TestDatabase.small y ON y.a = x.a;");
        auto cur = run("SELECT c FROM TestDatabase.joined WHERE a = 8 AND d = 3;");
        REQUIRE(cur->size() == 1);
        auto cell = cur->get<int32_t>(0, 0);
        REQUIRE_FALSE(cell.has_error());
        CHECK(cell.value() == 800);
    }
    SECTION("a table's columns out of order, the body filtered too") {
        auto cur = run("SELECT c FROM (SELECT c, a FROM TestDatabase.big WHERE b > 20) q WHERE a < 7;");
        REQUIRE(cur->size() == 2);
    }
    SECTION("a table's columns out of order under ORDER BY") {
        auto cur = run("SELECT c FROM (SELECT c, a FROM TestDatabase.big ORDER BY b) q WHERE a < 3;");
        REQUIRE(cur->size() == 2);
        auto cell = cur->get<int32_t>(0, 0);
        REQUIRE_FALSE(cell.has_error());
        CHECK(cell.value() == 100);
    }
    SECTION("a table's columns out of order under GROUP BY") {
        auto cur = run("SELECT c FROM (SELECT c, a FROM TestDatabase.big GROUP BY c, a) q WHERE a < 3;");
        REQUIRE(cur->size() == 2);
        auto counted = run("SELECT a FROM (SELECT c, a, count(*) AS n FROM TestDatabase.big GROUP BY c, a) q "
                           "WHERE a > 6;");
        REQUIRE(counted->size() == 2);
    }
    SECTION("union branches") {
        auto cur =
            run("SELECT b FROM (SELECT b, a FROM TestDatabase.big UNION ALL SELECT c, a FROM TestDatabase.big) q "
                "WHERE a = 3;");
        REQUIRE(cur->size() == 2);
    }
}

TEST_CASE("integration::cte_pushdown::distinct_survives_full_push") {
    auto config = test_create_config(integration_fixture_path("test_cte_pushdown/distinct"));
    test_clear_directory(config);
    test_spaces space(config);
    auto* dispatcher = space.dispatcher();
    {
        auto s = otterbrix::session_id_t();
        dispatcher->execute_sql(s, "CREATE SCHEMA DD;");
    }
    {
        auto s = otterbrix::session_id_t();
        REQUIRE(dispatcher->execute_sql(s, "CREATE TABLE DD.dup(a int, b int);")->is_success());
    }
    {
        auto s = otterbrix::session_id_t();
        REQUIRE(dispatcher
                    ->execute_sql(s,
                                  "INSERT INTO DD.dup (a, b) VALUES "
                                  "(1,10),(1,10),(2,20),(6,60),(6,60);")
                    ->is_success());
    }

    INFO("DISTINCT over a CTE: the fully-pushed WHERE must not collapse the DISTINCT-carrying consumer");
    {
        // The whole WHERE (a = 1) is pushed into the CTE body, the consumer match
        // child empties, and the consumer aggregate — which carries the DISTINCT
        // flag — must survive the collapse. Rows with a = 1: (1,10) twice ->
        // DISTINCT keeps exactly one. A dropped DISTINCT returns both duplicates.
        auto s = otterbrix::session_id_t();
        auto cur =
            dispatcher->execute_sql(s, "WITH c AS (SELECT a,b FROM DD.dup) SELECT DISTINCT * FROM c WHERE a = 1;");
        REQUIRE(cur->is_success());
        REQUIRE(cur->size() == 1);
    }

    INFO("DISTINCT over a FROM-subquery UNION ALL: same guarantee on the union full-push site");
    {
        // Both union arms expose (a,b) identically, so a = 1 is pushed into each
        // arm and the outer match empties. The DISTINCT flag on the consumer must
        // survive: rows with a = 1 are (1,10) twice per arm = 4 under UNION ALL,
        // DISTINCT collapses them to one. A dropped DISTINCT returns all 4.
        auto s = otterbrix::session_id_t();
        auto cur = dispatcher->execute_sql(s,
                                           "SELECT DISTINCT * FROM ("
                                           "SELECT a,b FROM DD.dup UNION ALL SELECT a,b FROM DD.dup"
                                           ") u WHERE a = 1;");
        REQUIRE(cur->is_success());
        REQUIRE(cur->size() == 1);
    }

    INFO("no DISTINCT: the pass-through consumer still collapses (plan stays minimal, rows unchanged)");
    {
        auto s = otterbrix::session_id_t();
        auto plan =
            dispatcher->execute_sql(s, "EXPLAIN WITH c AS (SELECT a,b FROM DD.dup) SELECT * FROM c WHERE a = 1;");
        REQUIRE(plan->is_success());
        const auto t = plan_text(plan);
        REQUIRE(contains(t, "Seq Scan on dup"));
        REQUIRE_FALSE(contains(t, "Filter"));

        auto s2 = otterbrix::session_id_t();
        auto cur = dispatcher->execute_sql(s2, "WITH c AS (SELECT a,b FROM DD.dup) SELECT * FROM c WHERE a = 1;");
        REQUIRE(cur->is_success());
        REQUIRE(cur->size() == 2); // both duplicates: no DISTINCT requested
    }
}

TEST_CASE("integration::cte_pushdown::recursive_untouched") {
    auto config = test_create_config(integration_fixture_path("test_cte_pushdown/rec"));
    test_clear_directory(config);
    test_spaces space(config);
    auto* dispatcher = space.dispatcher();
    {
        auto s = otterbrix::session_id_t();
        dispatcher->execute_sql(s, "CREATE SCHEMA RC;");
    }
    {
        auto s = otterbrix::session_id_t();
        REQUIRE(
            dispatcher->execute_sql(s, "CREATE TABLE RC.OrgChart(id int, manager_id int, name string);")->is_success());
    }
    {
        auto s = otterbrix::session_id_t();
        REQUIRE(dispatcher
                    ->execute_sql(s,
                                  "INSERT INTO RC.OrgChart (id, manager_id, name) VALUES "
                                  "(1,0,'ceo'),(2,1,'vp'),(3,2,'dir'),(4,3,'mgr'),(5,4,'ic');")
                    ->is_success());
    }

    INFO("NEGATIVE recursive CTE: outer WHERE must NOT be pushed into the recursive body");
    {
        // Levels by id: ceo(1), vp(2), dir(3), mgr(4), ic(5). Outer WHERE id > 2 -> {3,4,5}.
        auto s2 = otterbrix::session_id_t();
        auto cur = dispatcher->execute_sql(s2,
                                           "WITH RECURSIVE h AS ("
                                           "  SELECT id, manager_id, name FROM RC.OrgChart WHERE manager_id = 0 "
                                           "  UNION ALL "
                                           "  SELECT e.id, e.manager_id, e.name "
                                           "  FROM RC.OrgChart e JOIN h ON e.manager_id = h.id"
                                           ") "
                                           "SELECT id FROM h WHERE id > 2 ORDER BY id;");
        REQUIRE(cur->is_success());
        REQUIRE(cur->size() == 3); // {3,4,5}
        auto cell1 = cur->get<int64_t>(0, 0);
        REQUIRE_FALSE(cell1.has_error());
        REQUIRE(cell1.value() == 3);
        auto cell2 = cur->get<int64_t>(0, 2);
        REQUIRE_FALSE(cell2.has_error());
        REQUIRE(cell2.value() == 5);
    }
}
