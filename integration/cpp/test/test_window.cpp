#include "integration_fixture_path.hpp"
#include "test_config.hpp"
#include <catch2/catch_test_macros.hpp>
#include <string>
#include <vector>

namespace {
    using test_helpers::exec;
    using test_helpers::ok;
    using L = std::vector<std::string>;

    template<typename D>
    L col(D* d, const std::string& sql, uint64_t column = 0) {
        auto c = exec(d, sql);
        REQUIRE(c);
        INFO(sql);
        REQUIRE(c->is_success());
        L out;
        for (uint64_t r = 0; r < c->size(); ++r) {
            auto is_null = c->is_null(column, r);
            REQUIRE_FALSE(is_null.has_error());
            if (is_null.value()) {
                out.push_back("NULL");
            } else {
                auto value = c->template get<int64_t>(column, r);
                REQUIRE_FALSE(value.has_error());
                out.push_back(std::to_string(value.value()));
            }
        }
        return out;
    }

    // result_wrapper_t::value() asserts (in builds without NDEBUG) that the error was checked
    // first, so never call it on a bare get().
    inline int64_t cell(const components::cursor::cursor_t_ptr& c, uint64_t column, uint64_t row) {
        auto value = c->template get<int64_t>(column, row);
        REQUIRE_FALSE(value.has_error());
        return value.value();
    }

    template<typename D>
    L text_col(D* d, const std::string& sql, uint64_t column = 0) {
        auto c = exec(d, sql);
        REQUIRE(c);
        INFO(sql);
        REQUIRE(c->is_success());
        L out;
        for (uint64_t r = 0; r < c->size(); ++r) {
            auto is_null = c->is_null(column, r);
            REQUIRE_FALSE(is_null.has_error());
            if (is_null.value()) {
                out.push_back("NULL");
            } else {
                auto value = c->template get<std::string_view>(column, r);
                REQUIRE_FALSE(value.has_error());
                out.push_back(std::string{value.value()});
            }
        }
        return out;
    }

    template<typename D>
    void seed(D* d) {
        REQUIRE(ok(d, "CREATE SCHEMA m;"));
        REQUIRE(ok(d, "CREATE TABLE m.t (id BIGINT, g BIGINT);"));
        REQUIRE(ok(d, "INSERT INTO m.t (id, g) VALUES (1,1),(2,1),(3,2);"));
    }
} // namespace

TEST_CASE("integration::cpp::window::row_number_partition") {
    auto config = test_helpers::make_test_config(integration_fixture_path("window/row_number_partition"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    seed(d);
    CHECK(col(d, "SELECT id, g, row_number() OVER (PARTITION BY g ORDER BY id) AS rn FROM m.t ORDER BY id;", 2) ==
          L{"1", "2", "1"});
    CHECK(col(d, "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM m.t ORDER BY id;", 1) == L{"1", "2", "3"});
    CHECK(col(d, "SELECT id, row_number() OVER () AS rn FROM m.t ORDER BY id;", 1) == L{"1", "2", "3"});
}

TEST_CASE("integration::cpp::window::filters_above_the_window") {
    auto config = test_helpers::make_test_config(integration_fixture_path("window/filters_above"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    seed(d);
    CHECK(col(d,
              "SELECT * FROM (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM m.t) s "
              "WHERE rn <= 2 ORDER BY id;",
              0) == L{"1", "2"});
    CHECK(col(d,
              "SELECT * FROM (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM m.t) s "
              "WHERE id > 1 ORDER BY id;",
              1) == L{"2", "3"});
    CHECK(col(d, "SELECT count(*) FROM (SELECT row_number() OVER (ORDER BY id) AS rn FROM m.t) s;") == L{"3"});
    CHECK(col(d,
              "SELECT id FROM (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM m.t) s "
              "ORDER BY id LIMIT 2;") == L{"1", "2"});
    CHECK(col(d,
              "SELECT * FROM (SELECT g, id, row_number() OVER (ORDER BY id) AS rn FROM m.t) s "
              "WHERE id = 1;",
              0) == L{"1"});
    auto star = exec(d, "SELECT *, row_number() OVER (ORDER BY id) AS rn FROM m.t ORDER BY id;");
    REQUIRE(star);
    CHECK_FALSE(star->is_success());
    CHECK(star->get_error().what.find("SELECT * with a window function") != std::string::npos);
}

TEST_CASE("integration::cpp::window::alias_and_duplicate_columns") {
    auto config = test_helpers::make_test_config(integration_fixture_path("window/alias_duplicate"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    seed(d);
    REQUIRE(ok(d, "CREATE TABLE m.u (id BIGINT, k BIGINT);"));
    REQUIRE(ok(d, "INSERT INTO m.u (id, k) VALUES (7,1),(8,2);"));
    CHECK(col(d,
              "SELECT * FROM (SELECT g, row_number() OVER (ORDER BY id DESC) AS id FROM m.t) s "
              "WHERE id = 1;",
              0) == L{"2"});
    auto duplicate = exec(d,
                          "SELECT a.id, b.id, row_number() OVER (ORDER BY a.id) AS rn "
                          "FROM m.t a JOIN m.u b ON a.id = b.k ORDER BY a.id;");
    REQUIRE(duplicate);
    REQUIRE(duplicate->is_success());
    REQUIRE(duplicate->column_count() == 3);
    CHECK(cell(duplicate, 0, 0) == 1);
    CHECK(cell(duplicate, 1, 0) == 7);
    CHECK(cell(duplicate, 2, 0) == 1);
}

TEST_CASE("integration::cpp::window::internal_name_does_not_collide") {
    auto config = test_helpers::make_test_config(integration_fixture_path("window/internal_name"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    seed(d);
    REQUIRE(ok(d, "CREATE TABLE m.c (id BIGINT, __otx_row_number BIGINT);"));
    REQUIRE(ok(d, "INSERT INTO m.c VALUES (1, 10), (2, 20);"));
    auto c = exec(d,
                  "SELECT id, __otx_row_number, row_number() OVER (ORDER BY id) AS rn "
                  "FROM m.c ORDER BY id;");
    REQUIRE(c);
    REQUIRE(c->is_success());
    REQUIRE(c->column_count() == 3);
    CHECK(cell(c, 1, 0) == 10);
    CHECK(cell(c, 2, 1) == 2);
}

TEST_CASE("integration::cpp::window::empty_and_order_keys") {
    auto config = test_helpers::make_test_config(integration_fixture_path("window/empty_order"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    seed(d);
    REQUIRE(ok(d, "CREATE TABLE m.e (id BIGINT);"));
    auto empty = exec(d, "SELECT row_number() OVER (ORDER BY id) AS rn FROM m.e;");
    REQUIRE(empty);
    REQUIRE(empty->is_success());
    CHECK(empty->column_count() == 1);
    CHECK(empty->size() == 0);
    REQUIRE(ok(d, "CREATE TABLE m.n (id BIGINT, g BIGINT, x BIGINT);"));
    REQUIRE(ok(d, "INSERT INTO m.n VALUES (1,1,2),(2,1,2),(3,2,NULL),(4,2,1);"));
    CHECK(col(d, "SELECT id, row_number() OVER (PARTITION BY g ORDER BY x) AS rn FROM m.n ORDER BY id;", 1) ==
          L{"1", "2", "2", "1"});
}

TEST_CASE("integration::cpp::window::nullif_in_select_and_having") {
    auto config = test_helpers::make_test_config(integration_fixture_path("window/nullif"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    seed(d);
    CHECK(col(d, "SELECT nullif(id, 1) FROM m.t ORDER BY id;") == L{"NULL", "2", "3"});
    CHECK(text_col(d, "SELECT nullif('', '') FROM m.t LIMIT 1;") == L{"NULL"});
    CHECK(col(d, "SELECT g FROM m.t GROUP BY g HAVING nullif(sum(id), 0) > 0 ORDER BY g;") == L{"1", "2"});
}

TEST_CASE("integration::cpp::window::row_number_keeps_input_order_across_chunks") {
    auto config = test_helpers::make_test_config(integration_fixture_path("window/stable_chunks"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    seed(d);
    REQUIRE(ok(d, "CREATE TABLE m.big (id BIGINT, g BIGINT);"));
    REQUIRE(ok(d,
               "INSERT INTO m.big (id, g) "
               "SELECT i, 1 FROM generate_series(1, 2500) AS s(i);"));
    // Every row ties on the window's only key, so row_number must keep the input order of
    // the sorted stream, including where one source chunk ends and the next begins.
    // SQL leaves the order of peers undefined; this pins otterbrix's own guarantee (stable sort
    // over an in-order scan). A parallel or reordering scan must revisit this test.
    auto c = exec(d, "SELECT id, row_number() OVER (ORDER BY g) AS rn FROM m.big ORDER BY id;");
    REQUIRE(c);
    REQUIRE(c->is_success());
    REQUIRE(c->size() == 2500);
    for (uint64_t row = 0; row < c->size(); ++row) {
        CHECK(cell(c, 0, row) == static_cast<int64_t>(row + 1));
        CHECK(cell(c, 1, row) == static_cast<int64_t>(row + 1));
    }
}

TEST_CASE("integration::cpp::window::refusals") {
    auto config = test_helpers::make_test_config(integration_fixture_path("window/refusals"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    seed(d);
    auto group = exec(d, "SELECT g, row_number() OVER (ORDER BY g) FROM m.t GROUP BY g;");
    REQUIRE(group);
    CHECK_FALSE(group->is_success());
    auto rank = exec(d, "SELECT rank() OVER (ORDER BY id) FROM m.t;");
    REQUIRE(rank);
    CHECK_FALSE(rank->is_success());
    CHECK(rank->get_error().what.find("window function OVER is not supported yet") != std::string::npos);
    auto computed = exec(d, "SELECT row_number() OVER (PARTITION BY id + 1) FROM m.t;");
    REQUIRE(computed);
    CHECK_FALSE(computed->is_success());
    CHECK(computed->get_error().what.find("computed PARTITION BY keys") != std::string::npos);
    auto aggregate = exec(d, "SELECT count(*), row_number() OVER () AS rn FROM m.t;");
    REQUIRE(aggregate);
    CHECK_FALSE(aggregate->is_success());
    CHECK(aggregate->get_error().what.find("window functions with aggregate functions") != std::string::npos);
    auto aggregate2 = exec(d, "SELECT count(id), row_number() OVER () AS rn FROM m.t;");
    REQUIRE(aggregate2);
    CHECK_FALSE(aggregate2->is_success());
    CHECK(aggregate2->get_error().what.find("window functions with aggregate functions") != std::string::npos);
    auto order_expr = exec(d, "SELECT row_number() OVER (ORDER BY id + 1) FROM m.t;");
    REQUIRE(order_expr);
    CHECK_FALSE(order_expr->is_success());
    CHECK(order_expr->get_error().what.find("ORDER BY key must be a plain column") != std::string::npos);
    auto frame = exec(d, "SELECT row_number() OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM m.t;");
    REQUIRE(frame);
    CHECK_FALSE(frame->is_success());
    CHECK(frame->get_error().what.find("window frame clauses") != std::string::npos);
}
