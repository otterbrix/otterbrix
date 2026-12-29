#include <catch2/catch_approx.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_floating_point.hpp>
#include <components/logical_plan/node_catalog_resolve.hpp>
#include <map>

#include <components/casts/default_casts.hpp>
#include <components/compute/function.hpp>
#include <components/expressions/aggregate_expression.hpp>
#include <components/expressions/cast_expression.hpp>
#include <components/expressions/compare_expression.hpp>
#include <components/expressions/function_expression.hpp>
#include <components/expressions/scalar_expression.hpp>
#include <components/logical_plan/index_facts.hpp>
#include <components/logical_plan/node_aggregate.hpp>
#include <components/logical_plan/node_catalog_resolve.hpp>
#include <components/logical_plan/node_cte_scan.hpp>
#include <components/logical_plan/node_data.hpp>
#include <components/logical_plan/node_delete.hpp>
#include <components/logical_plan/node_fk_cascade.hpp>
#include <components/logical_plan/node_group.hpp>
#include <components/logical_plan/node_having.hpp>
#include <components/logical_plan/node_join.hpp>
#include <components/logical_plan/node_match.hpp>
#include <components/logical_plan/node_select.hpp>
#include <components/logical_plan/node_sequence.hpp>
#include <components/logical_plan/node_sort.hpp>
#include <components/logical_plan/node_union.hpp>
#include <components/logical_plan/node_update.hpp>
#include <components/logical_plan/param_storage.hpp>
#include <components/planner/optimizer.hpp>
#include <components/planner/optimizer/rules/constant_folding.hpp>
#include <components/planner/optimizer/rules/drop_redundant_distinct.hpp>
#include <components/planner/optimizer/rules/eager_aggregation.hpp>
#include <components/planner/optimizer/rules/hash_join.hpp>
#include <components/planner/optimizer/rules/promote_cross_join.hpp>
#include <components/planner/optimizer/rules/pushdown_filter.hpp>
#include <components/tests/generaty.hpp>
#include <components/types/types.hpp>
#include <components/vector/vector_builders.hpp>
#include <services/dispatcher/validate_logical_plan.hpp>

namespace {
    const components::casts::cast_registry_t* test_cast_registry() {
        static const components::casts::cast_registry_t& registry = []() -> components::casts::cast_registry_t& {
            static components::casts::cast_registry_t r{std::pmr::new_delete_resource()};
            components::casts::register_default_casts(r);
            return r;
        }();
        return &registry;
    }

    const components::graph_execution_context& test_execution_context() {
        static const components::graph_execution_context execution_context{};
        return execution_context;
    }

    // A statement over tables without an index.
    const components::logical_plan::index_facts_t& no_indexes() {
        static const components::logical_plan::index_facts_t indexes{std::pmr::new_delete_resource()};
        return indexes;
    }

    services::dispatcher::validation::validation_context_t
    test_validation_context(std::pmr::memory_resource* resource) {
        static const components::graph_execution_context execution_context{};
        static components::compute::function_registry_t& functions = []() -> components::compute::function_registry_t& {
            static components::compute::function_registry_t f{std::pmr::new_delete_resource()};
            components::compute::register_default_functions(f);
            return f;
        }();
        return {resource, nullptr, *test_cast_registry(), functions, execution_context};
    }
} // namespace

using namespace components::logical_plan;
using namespace components::expressions;
using key = components::expressions::key_t;

namespace {
    // The column the left / right ON operand reads: rewrite_hash_joins puts the left side's operand first.
    size_t on_column(const components::logical_plan::node_join_t* join, bool right) {
        REQUIRE_FALSE(join->expressions().empty());
        const auto* on =
            static_cast<const components::expressions::compare_expression_t*>(join->expressions().front().get());
        const auto& operand = right ? on->right() : on->left();
        REQUIRE(components::expressions::is_key(operand));
        return components::expressions::as_key(operand).path()[0];
    }
    size_t on_left_col(const components::logical_plan::node_join_t* join) { return on_column(join, false); }
    size_t on_right_col(const components::logical_plan::node_join_t* join) { return on_column(join, true); }
} // namespace

constexpr auto database_name = "database";
constexpr auto collection_name = "collection";

static node_ptr make_match_with_expr(std::pmr::memory_resource* r, const expression_ptr& expr) {
    return make_node_match(r, qualified_name_t{core::schema_t{database_name}, core::relname_t{collection_name}}, expr);
}

TEST_CASE("optimizer::scalar_fold_add") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(2)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);

    auto scalar = make_scalar_expression(&resource, scalar_type::add);
    scalar->set_result_type(components::types::complex_logical_type(components::types::logical_type::BIGINT));
    scalar->append_param(id0);
    scalar->append_param(id1);

    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(scalar));
    auto node = make_match_with_expr(&resource, comp);

    auto result = components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* s = static_cast<scalar_expression_t*>(scalar.get());
    REQUIRE(s->params().size() == 1);
    REQUIRE(std::holds_alternative<core::parameter_id_t>(s->params()[0]));
    auto new_id = std::get<core::parameter_id_t>(s->params()[0]);
    REQUIRE(new_id != id0);
    REQUIRE(new_id != id1);
    REQUIRE(params->parameter(id0).get_value<int64_t>(0) == 2);
    REQUIRE(params->parameter(id1).get_value<int64_t>(0) == 3);
    REQUIRE(params->parameter(new_id).get_value<int64_t>(0) == 5);
}

TEST_CASE("optimizer::scalar_fold_subtract") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(10)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);

    auto scalar = make_scalar_expression(&resource, scalar_type::subtract);
    scalar->set_result_type(components::types::complex_logical_type(components::types::logical_type::BIGINT));
    scalar->append_param(id0);
    scalar->append_param(id1);

    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(scalar));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* s = static_cast<scalar_expression_t*>(scalar.get());
    REQUIRE(s->params().size() == 1);
    auto new_id = std::get<core::parameter_id_t>(s->params()[0]);
    REQUIRE(new_id != id0);
    REQUIRE(new_id != id1);
    REQUIRE(params->parameter(id0).get_value<int64_t>(0) == 10);
    REQUIRE(params->parameter(id1).get_value<int64_t>(0) == 3);
    REQUIRE(params->parameter(new_id).get_value<int64_t>(0) == 7);
}

TEST_CASE("optimizer::scalar_fold_multiply") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(4)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);

    auto scalar = make_scalar_expression(&resource, scalar_type::multiply);
    scalar->set_result_type(components::types::complex_logical_type(components::types::logical_type::BIGINT));
    scalar->append_param(id0);
    scalar->append_param(id1);

    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(scalar));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* s = static_cast<scalar_expression_t*>(scalar.get());
    REQUIRE(s->params().size() == 1);
    auto new_id = std::get<core::parameter_id_t>(s->params()[0]);
    REQUIRE(new_id != id0);
    REQUIRE(new_id != id1);
    REQUIRE(params->parameter(id0).get_value<int64_t>(0) == 4);
    REQUIRE(params->parameter(id1).get_value<int64_t>(0) == 5);
    REQUIRE(params->parameter(new_id).get_value<int64_t>(0) == 20);
}

TEST_CASE("optimizer::scalar_fold_divide") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(10)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);

    auto scalar = make_scalar_expression(&resource, scalar_type::divide);
    scalar->set_result_type(components::types::complex_logical_type(components::types::logical_type::BIGINT));
    scalar->append_param(id0);
    scalar->append_param(id1);

    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(scalar));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* s = static_cast<scalar_expression_t*>(scalar.get());
    REQUIRE(s->params().size() == 1);
    auto new_id = std::get<core::parameter_id_t>(s->params()[0]);
    REQUIRE(new_id != id0);
    REQUIRE(new_id != id1);
    REQUIRE(params->parameter(id0).get_value<int64_t>(0) == 10);
    REQUIRE(params->parameter(id1).get_value<int64_t>(0) == 3);
    REQUIRE(params->parameter(new_id).get_value<int64_t>(0) == 3);
}

TEST_CASE("optimizer::scalar_fold_mod") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(10)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);

    auto scalar = make_scalar_expression(&resource, scalar_type::mod);
    scalar->set_result_type(components::types::complex_logical_type(components::types::logical_type::BIGINT));
    scalar->append_param(id0);
    scalar->append_param(id1);

    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(scalar));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* s = static_cast<scalar_expression_t*>(scalar.get());
    REQUIRE(s->params().size() == 1);
    auto new_id = std::get<core::parameter_id_t>(s->params()[0]);
    REQUIRE(new_id != id0);
    REQUIRE(new_id != id1);
    REQUIRE(params->parameter(id0).get_value<int64_t>(0) == 10);
    REQUIRE(params->parameter(id1).get_value<int64_t>(0) == 3);
    REQUIRE(params->parameter(new_id).get_value<int64_t>(0) == 1);
}

TEST_CASE("optimizer::compare_fold_eq_true") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::eq, id0, id1);
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::all_true);
}

// An execution-kind slot (a sub-query result, a LATERAL outer cell) is written while the statement runs, so
// nothing reading it may fold, whatever it holds at optimization time.
TEST_CASE("optimizer::execution_slot_is_not_folded") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::execution);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);

    SECTION("a comparison") {
        auto comp = make_compare_expression(&resource, compare_type::eq, id0, id1);
        auto node = make_match_with_expr(&resource, comp);
        components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());
        REQUIRE(static_cast<compare_expression_t*>(comp.get())->type() == compare_type::eq);
    }

    SECTION("an arithmetic expression") {
        auto scalar = make_scalar_expression(&resource, scalar_type::add);
        scalar->set_result_type(components::types::complex_logical_type(components::types::logical_type::BIGINT));
        scalar->append_param(id0);
        scalar->append_param(id1);
        auto comp =
            make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(scalar));
        auto node = make_match_with_expr(&resource, comp);
        components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());
        REQUIRE(static_cast<scalar_expression_t*>(scalar.get())->params().size() == 2);
    }
}

TEST_CASE("optimizer::compare_fold_eq_false") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(7)),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::eq, id0, id1);
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::all_false);
}

TEST_CASE("optimizer::compare_fold_gt_true") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(10)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::gt, id0, id1);
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::all_true);
}

TEST_CASE("optimizer::compare_fold_lt_false") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(10)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::lt, id0, id1);
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::all_false);
}

TEST_CASE("optimizer::compare_fold_ne_true") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(7)),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::ne, id0, id1);
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::all_true);
}

TEST_CASE("optimizer::compare_fold_ne_false") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::ne, id0, id1);
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::all_false);
}

TEST_CASE("optimizer::compare_fold_gte_true_equal") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::gte, id0, id1);
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::all_true);
}

TEST_CASE("optimizer::compare_fold_gte_true_greater") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(10)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::gte, id0, id1);
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::all_true);
}

TEST_CASE("optimizer::compare_fold_gte_false") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::gte, id0, id1);
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::all_false);
}

TEST_CASE("optimizer::compare_fold_lte_true_equal") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::lte, id0, id1);
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::all_true);
}

TEST_CASE("optimizer::compare_fold_lte_true_less") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::lte, id0, id1);
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::all_true);
}

TEST_CASE("optimizer::compare_fold_lte_false") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(10)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::lte, id0, id1);
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::all_false);
}

TEST_CASE("optimizer::compare_fold_lt_true") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(10)),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::lt, id0, id1);
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::all_true);
}

TEST_CASE("optimizer::no_fold_key_param") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), id0);
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::eq);
}

TEST_CASE("optimizer::no_fold_null_param") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(
        components::vector::make_null(&resource,
                                      components::types::complex_logical_type{components::types::logical_type::NA}),
        components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);

    auto scalar = make_scalar_expression(&resource, scalar_type::add);
    scalar->append_param(id0);
    scalar->append_param(id1);

    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(scalar));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* s = static_cast<scalar_expression_t*>(scalar.get());
    REQUIRE(s->params().size() == 2);
}

TEST_CASE("optimizer::no_fold_group_node") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(2)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);

    auto scalar = make_scalar_expression(&resource, scalar_type::add, key(&resource, "result"));
    scalar->append_param(id0);
    scalar->append_param(id1);

    std::vector<expression_ptr> expressions;
    expressions.emplace_back(std::move(scalar));
    auto group_node = make_node_group(&resource, expressions);

    components::planner::optimize(&resource, group_node, params.get(), test_execution_context(), no_indexes());

    auto* s = static_cast<scalar_expression_t*>(group_node->expressions()[0].get());
    REQUIRE(s->params().size() == 2);
}

TEST_CASE("optimizer::nested_scalar_in_compare") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(2)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);

    auto scalar = make_scalar_expression(&resource, scalar_type::add);
    scalar->set_result_type(components::types::complex_logical_type(components::types::logical_type::BIGINT));
    scalar->append_param(id0);
    scalar->append_param(id1);

    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(scalar));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* s = static_cast<scalar_expression_t*>(scalar.get());
    REQUIRE(s->params().size() == 1);
    auto new_id = std::get<core::parameter_id_t>(s->params()[0]);
    REQUIRE(new_id != id0);
    REQUIRE(new_id != id1);
    REQUIRE(params->parameter(id0).get_value<int64_t>(0) == 2);
    REQUIRE(params->parameter(id1).get_value<int64_t>(0) == 3);
    REQUIRE(params->parameter(new_id).get_value<int64_t>(0) == 5);

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::eq);
}

TEST_CASE("optimizer::div_by_zero_skip") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(10)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(0)),
                                     components::vector::parameter_kind::literal);

    auto scalar = make_scalar_expression(&resource, scalar_type::divide);
    scalar->set_result_type(components::types::complex_logical_type(components::types::logical_type::BIGINT));
    scalar->append_param(id0);
    scalar->append_param(id1);

    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(scalar));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* s = static_cast<scalar_expression_t*>(scalar.get());
    // The kernel refuses a zero divisor, so the runtime keeps the error.
    REQUIRE(s->params().size() == 2);
    REQUIRE(params->parameters().size() == 2);
}

namespace {
    components::types::complex_logical_type bigint_type() {
        return components::types::complex_logical_type(components::types::logical_type::BIGINT);
    }

    components::types::complex_logical_type double_type() {
        return components::types::complex_logical_type(components::types::logical_type::DOUBLE);
    }

    components::casts::cast_t test_cast(const components::types::complex_logical_type& from,
                                        const components::types::complex_logical_type& to) {
        auto cast = test_cast_registry()->resolve(from, to, components::casts::cast_type::explicit_only);
        REQUIRE(cast.has_value());
        return *cast;
    }
} // namespace

TEST_CASE("optimizer::cast_of_a_constant_folds_into_a_new_id") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);

    const components::types::complex_logical_type target(components::types::logical_type::DOUBLE);
    auto cast = make_cast_expression(&resource,
                                     id0,
                                     target,
                                     test_cast(bigint_type(), double_type()),
                                     components::casts::cast_kind::cast);
    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(cast));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(std::holds_alternative<core::parameter_id_t>(c->right()));
    const auto new_id = std::get<core::parameter_id_t>(c->right());
    REQUIRE(new_id != id0);
    REQUIRE(params->parameter(id0).get_value<int64_t>(0) == 3);
    REQUIRE(params->parameter(new_id).type().type() == components::types::logical_type::DOUBLE);
    REQUIRE(params->parameter(new_id).get_value<double>(0) == Catch::Approx(3.0));
}

TEST_CASE("optimizer::cast_of_an_execution_slot_is_not_folded") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::execution);

    auto cast = make_cast_expression(&resource,
                                     id0,
                                     components::types::complex_logical_type(components::types::logical_type::DOUBLE),
                                     test_cast(bigint_type(), double_type()),
                                     components::casts::cast_kind::cast);
    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(cast));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    REQUIRE(std::holds_alternative<expression_ptr>(static_cast<compare_expression_t*>(comp.get())->right()));
    REQUIRE(params->parameters().size() == 1);
}

TEST_CASE("optimizer::cast_the_kernel_refuses_is_left_for_the_runtime") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(1000)),
                                     components::vector::parameter_kind::literal);

    auto decimal = components::types::complex_logical_type::create_decimal(&resource, 4, 2);
    REQUIRE(!decimal.has_error());
    const components::types::complex_logical_type target = decimal.value();
    auto cast = make_cast_expression(&resource,
                                     id0,
                                     target,
                                     test_cast(bigint_type(), target),
                                     components::casts::cast_kind::cast);
    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(cast));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    REQUIRE(std::holds_alternative<expression_ptr>(static_cast<compare_expression_t*>(comp.get())->right()));
    REQUIRE(params->parameters().size() == 1);
}

TEST_CASE("optimizer::cast_of_a_null_constant_is_not_folded") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_null(&resource, components::types::logical_type::BIGINT),
                                     components::vector::parameter_kind::literal);

    auto cast = make_cast_expression(&resource,
                                     id0,
                                     components::types::complex_logical_type(components::types::logical_type::DOUBLE),
                                     test_cast(bigint_type(), double_type()),
                                     components::casts::cast_kind::cast);
    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(cast));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    REQUIRE(static_cast<compare_expression_t*>(comp.get())->type() == compare_type::eq);
    REQUIRE(std::holds_alternative<expression_ptr>(static_cast<compare_expression_t*>(comp.get())->right()));
    REQUIRE(params->parameters().size() == 1);
}

namespace {
    // WHERE field = <unary_minus over id>; comp_out is the compare, to see what became of its right side.
    void unary_minus_in_compare(std::pmr::memory_resource* resource,
                                components::logical_plan::parameter_node_t* params,
                                core::parameter_id_t id,
                                const components::types::complex_logical_type& result_type,
                                expression_ptr& comp_out) {
        auto scalar = make_scalar_expression(resource, scalar_type::unary_minus);
        scalar->set_result_type(result_type);
        scalar->append_param(id);
        comp_out = make_compare_expression(resource, compare_type::eq, key(resource, "field"), expression_ptr(scalar));
        auto node = make_match_with_expr(resource, comp_out);
        components::planner::optimize(resource, node, params, test_execution_context(), no_indexes());
    }
} // namespace

TEST_CASE("optimizer::unary_minus_the_fold_declines_stays_an_expression") {
    auto resource = core::pmr::otterbrix_resource();
    const components::types::complex_logical_type bigint(components::types::logical_type::BIGINT);

    SECTION("an execution slot") {
        auto params = make_parameter_node(&resource);
        auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                         components::vector::parameter_kind::execution);
        expression_ptr comp;
        unary_minus_in_compare(&resource, params.get(), id0, bigint, comp);
        REQUIRE(std::holds_alternative<expression_ptr>(static_cast<compare_expression_t*>(comp.get())->right()));
        REQUIRE(params->parameters().size() == 1);
    }

    SECTION("a result type validation did not stamp") {
        auto params = make_parameter_node(&resource);
        auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                         components::vector::parameter_kind::literal);
        expression_ptr comp;
        unary_minus_in_compare(&resource,
                               params.get(),
                               id0,
                               components::types::complex_logical_type(components::types::logical_type::INVALID),
                               comp);
        REQUIRE(std::holds_alternative<expression_ptr>(static_cast<compare_expression_t*>(comp.get())->right()));
        REQUIRE(params->parameters().size() == 1);
    }

    SECTION("a NULL operand") {
        auto params = make_parameter_node(&resource);
        auto id0 = params->add_parameter(components::vector::make_null(&resource, bigint),
                                         components::vector::parameter_kind::literal);
        expression_ptr comp;
        unary_minus_in_compare(&resource, params.get(), id0, bigint, comp);
        REQUIRE(std::holds_alternative<expression_ptr>(static_cast<compare_expression_t*>(comp.get())->right()));
        REQUIRE(params->parameters().size() == 1);
    }

    SECTION("an operand the kernel refuses to negate") {
        auto params = make_parameter_node(&resource);
        auto id0 = params->add_parameter(components::vector::make_scalar(&resource, uint64_t(5)),
                                         components::vector::parameter_kind::literal);
        expression_ptr comp;
        unary_minus_in_compare(&resource,
                               params.get(),
                               id0,
                               components::types::complex_logical_type(components::types::logical_type::UBIGINT),
                               comp);
        REQUIRE(std::holds_alternative<expression_ptr>(static_cast<compare_expression_t*>(comp.get())->right()));
        REQUIRE(params->parameters().size() == 1);
    }
}

TEST_CASE("optimizer::try_cast_that_answers_null_is_not_folded") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(100000)),
                                     components::vector::parameter_kind::literal);

    const components::types::complex_logical_type bigint(components::types::logical_type::BIGINT);
    const components::types::complex_logical_type smallint(components::types::logical_type::SMALLINT);
    auto cast = make_cast_expression(&resource,
                                     id0,
                                     smallint,
                                     test_cast(bigint, smallint),
                                     components::casts::cast_kind::try_cast);
    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(cast));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    REQUIRE(static_cast<compare_expression_t*>(comp.get())->type() == compare_type::eq);
    REQUIRE(std::holds_alternative<expression_ptr>(static_cast<compare_expression_t*>(comp.get())->right()));
    REQUIRE(params->parameters().size() == 1);
}

TEST_CASE("optimizer::unary_minus_of_a_constant_folds_into_a_new_id") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);

    auto scalar = make_scalar_expression(&resource, scalar_type::unary_minus);
    scalar->set_result_type(components::types::complex_logical_type(components::types::logical_type::BIGINT));
    scalar->append_param(id0);
    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(scalar));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(std::holds_alternative<core::parameter_id_t>(c->right()));
    const auto new_id = std::get<core::parameter_id_t>(c->right());
    REQUIRE(new_id != id0);
    REQUIRE(params->parameter(id0).get_value<int64_t>(0) == 3);
    REQUIRE(params->parameter(new_id).get_value<int64_t>(0) == -3);
}

TEST_CASE("optimizer::union_and_fold") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);
    auto id2 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(10)),
                                     components::vector::parameter_kind::literal);

    auto child1 = make_compare_expression(&resource, compare_type::eq, id0, id1);
    auto child2 = make_compare_expression(&resource, compare_type::gt, key(&resource, "field"), id2);

    auto union_and = make_compare_union_expression(&resource, compare_type::union_and);
    union_and->append_child(child1);
    union_and->append_child(child2);

    auto node = make_match_with_expr(&resource, union_and);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c1 = static_cast<compare_expression_t*>(child1.get());
    REQUIRE(c1->type() == compare_type::all_true);

    auto* c2 = static_cast<compare_expression_t*>(child2.get());
    REQUIRE(c2->type() == compare_type::gt);
}

TEST_CASE("optimizer::union_or_fold") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(7)),
                                     components::vector::parameter_kind::literal);
    auto id2 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(10)),
                                     components::vector::parameter_kind::literal);
    auto id3 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);

    auto child1 = make_compare_expression(&resource, compare_type::eq, id0, id1);
    auto child2 = make_compare_expression(&resource, compare_type::gt, id2, id3);

    auto union_or = make_compare_union_expression(&resource, compare_type::union_or);
    union_or->append_child(child1);
    union_or->append_child(child2);

    auto node = make_match_with_expr(&resource, union_or);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c1 = static_cast<compare_expression_t*>(child1.get());
    REQUIRE(c1->type() == compare_type::all_false);

    auto* c2 = static_cast<compare_expression_t*>(child2.get());
    REQUIRE(c2->type() == compare_type::all_true);
}

TEST_CASE("optimizer::deep_nested_scalar") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(2)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);
    auto id2 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(4)),
                                     components::vector::parameter_kind::literal);

    auto inner = make_scalar_expression(&resource, scalar_type::add);
    inner->set_result_type(components::types::complex_logical_type(components::types::logical_type::BIGINT));
    inner->append_param(id0);
    inner->append_param(id1);

    auto outer = make_scalar_expression(&resource, scalar_type::multiply);
    outer->set_result_type(components::types::complex_logical_type(components::types::logical_type::BIGINT));
    outer->append_param(expression_ptr(inner));
    outer->append_param(id2);

    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(outer));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* s = static_cast<scalar_expression_t*>(outer.get());
    REQUIRE(s->params().size() == 1);
    auto new_id = std::get<core::parameter_id_t>(s->params()[0]);
    REQUIRE(new_id != id0);
    REQUIRE(new_id != id1);
    REQUIRE(new_id != id2);
    REQUIRE(params->parameter(id0).get_value<int64_t>(0) == 2);
    REQUIRE(params->parameter(id1).get_value<int64_t>(0) == 3);
    REQUIRE(params->parameter(id2).get_value<int64_t>(0) == 4);
    REQUIRE(params->parameter(new_id).get_value<int64_t>(0) == 20);
}

TEST_CASE("optimizer::triple_nested_scalar") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(2)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);
    auto id2 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(4)),
                                     components::vector::parameter_kind::literal);
    auto id3 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(1)),
                                     components::vector::parameter_kind::literal);

    auto add_inner = make_scalar_expression(&resource, scalar_type::add);
    add_inner->set_result_type(components::types::complex_logical_type(components::types::logical_type::BIGINT));
    add_inner->append_param(id0);
    add_inner->append_param(id1);

    auto mul_mid = make_scalar_expression(&resource, scalar_type::multiply);
    mul_mid->set_result_type(components::types::complex_logical_type(components::types::logical_type::BIGINT));
    mul_mid->append_param(expression_ptr(add_inner));
    mul_mid->append_param(id2);

    auto add_outer = make_scalar_expression(&resource, scalar_type::add);
    add_outer->set_result_type(components::types::complex_logical_type(components::types::logical_type::BIGINT));
    add_outer->append_param(expression_ptr(mul_mid));
    add_outer->append_param(id3);

    auto comp =
        make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(add_outer));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* s = static_cast<scalar_expression_t*>(add_outer.get());
    REQUIRE(s->params().size() == 1);
    auto new_id = std::get<core::parameter_id_t>(s->params()[0]);
    REQUIRE(new_id != id0);
    REQUIRE(new_id != id1);
    REQUIRE(new_id != id2);
    REQUIRE(new_id != id3);
    REQUIRE(params->parameter(id0).get_value<int64_t>(0) == 2);
    REQUIRE(params->parameter(id1).get_value<int64_t>(0) == 3);
    REQUIRE(params->parameter(id2).get_value<int64_t>(0) == 4);
    REQUIRE(params->parameter(id3).get_value<int64_t>(0) == 1);
    REQUIRE(params->parameter(new_id).get_value<int64_t>(0) == 21);
}

TEST_CASE("optimizer::scalar_fold_double") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, double(2.5)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, double(1.5)),
                                     components::vector::parameter_kind::literal);

    auto scalar = make_scalar_expression(&resource, scalar_type::add);
    scalar->set_result_type(components::types::complex_logical_type(components::types::logical_type::DOUBLE));
    scalar->append_param(id0);
    scalar->append_param(id1);

    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(scalar));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* s = static_cast<scalar_expression_t*>(scalar.get());
    REQUIRE(s->params().size() == 1);
    auto new_id = std::get<core::parameter_id_t>(s->params()[0]);
    REQUIRE(new_id != id0);
    REQUIRE(new_id != id1);
    REQUIRE_THAT(params->parameter(id0).get_value<double>(0), Catch::Matchers::WithinULP(2.5, 0));
    REQUIRE_THAT(params->parameter(id1).get_value<double>(0), Catch::Matchers::WithinULP(1.5, 0));
    REQUIRE(params->parameter(new_id).get_value<double>(0) == Catch::Approx(4.0));
}

// A BIGINT * DOUBLE pair reaches the optimizer only when a cast was not spliced in; the kernel refuses it and
// the expression stays for the runtime. SQL `3 * 2.5` is 7.5 either way (test_arithmetic.cpp).
TEST_CASE("optimizer::scalar_fold_mixed_types") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, double(2.5)),
                                     components::vector::parameter_kind::literal);

    auto scalar = make_scalar_expression(&resource, scalar_type::multiply);
    scalar->set_result_type(components::types::complex_logical_type(components::types::logical_type::DOUBLE));
    scalar->append_param(id0);
    scalar->append_param(id1);

    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(scalar));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* s = static_cast<scalar_expression_t*>(scalar.get());
    REQUIRE(s->params().size() == 2);
    REQUIRE(params->parameters().size() == 2);
}

TEST_CASE("optimizer::compare_fold_double") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, double(3.14)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, double(2.71)),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::gt, id0, id1);
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::all_true);
}

TEST_CASE("optimizer::aggregate_match_folds_group_not") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);
    auto id2 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(2)),
                                     components::vector::parameter_kind::literal);
    auto id3 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);

    auto aggregate =
        make_node_aggregate(&resource,
                            qualified_name_t{core::schema_t{database_name}, core::relname_t{collection_name}});

    auto comp = make_compare_expression(&resource, compare_type::eq, id0, id1);
    aggregate->append_child(
        make_node_match(&resource,
                        qualified_name_t{core::schema_t{database_name}, core::relname_t{collection_name}},
                        comp));

    auto scalar = make_scalar_expression(&resource, scalar_type::add, key(&resource, "result"));
    scalar->append_param(id2);
    scalar->append_param(id3);
    std::vector<expression_ptr> group_exprs;
    group_exprs.emplace_back(std::move(scalar));
    aggregate->append_child(make_node_group(&resource, group_exprs));

    components::planner::optimize(&resource, aggregate, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::all_true);

    auto* gs = static_cast<scalar_expression_t*>(aggregate->children()[1]->expressions()[0].get());
    REQUIRE(gs->params().size() == 2);
}

TEST_CASE("optimizer::multiple_match_nodes") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(10)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);
    auto id2 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);
    auto id3 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(10)),
                                     components::vector::parameter_kind::literal);

    auto aggregate =
        make_node_aggregate(&resource,
                            qualified_name_t{core::schema_t{database_name}, core::relname_t{collection_name}});

    auto comp1 = make_compare_expression(&resource, compare_type::gt, id0, id1);
    aggregate->append_child(
        make_node_match(&resource,
                        qualified_name_t{core::schema_t{database_name}, core::relname_t{collection_name}},
                        comp1));

    auto comp2 = make_compare_expression(&resource, compare_type::lt, id2, id3);
    aggregate->append_child(
        make_node_match(&resource,
                        qualified_name_t{core::schema_t{database_name}, core::relname_t{collection_name}},
                        comp2));

    components::planner::optimize(&resource, aggregate, params.get(), test_execution_context(), no_indexes());

    auto* c1 = static_cast<compare_expression_t*>(comp1.get());
    REQUIRE(c1->type() == compare_type::all_true);

    auto* c2 = static_cast<compare_expression_t*>(comp2.get());
    REQUIRE(c2->type() == compare_type::all_true);
}

TEST_CASE("optimizer::has_index_on_positive") {
    auto resource = core::pmr::otterbrix_resource();
    components::logical_plan::index_facts_t ctx(&resource);
    constexpr auto table_oid = components::catalog::oid_t{701};

    components::logical_plan::keys_base_storage_t keys(&resource);
    keys.push_back(key(&resource, "age"));
    ctx.index_info_slot(table_oid).keys.push_back(std::move(keys));

    REQUIRE(ctx.has_index_on(table_oid, key(&resource, "age")) == true);
}

TEST_CASE("optimizer::has_index_on_negative") {
    auto resource = core::pmr::otterbrix_resource();
    components::logical_plan::index_facts_t ctx(&resource);
    constexpr auto table_oid = components::catalog::oid_t{702};

    components::logical_plan::keys_base_storage_t keys(&resource);
    keys.push_back(key(&resource, "age"));
    ctx.index_info_slot(table_oid).keys.push_back(std::move(keys));

    REQUIRE(ctx.has_index_on(table_oid, key(&resource, "name")) == false);
}

TEST_CASE("optimizer::has_index_on_multi_field_skip") {
    auto resource = core::pmr::otterbrix_resource();
    components::logical_plan::index_facts_t ctx(&resource);
    constexpr auto table_oid = components::catalog::oid_t{703};

    components::logical_plan::keys_base_storage_t keys(&resource);
    keys.push_back(key(&resource, "a"));
    keys.push_back(key(&resource, "b"));
    ctx.index_info_slot(table_oid).keys.push_back(std::move(keys));

    REQUIRE(ctx.has_index_on(table_oid, key(&resource, "a")) == false);
}

TEST_CASE("optimizer::has_index_on_empty") {
    auto resource = core::pmr::otterbrix_resource();
    components::logical_plan::index_facts_t ctx(&resource);
    constexpr auto table_oid = components::catalog::oid_t{704};

    REQUIRE(ctx.has_index_on(table_oid, key(&resource, "any")) == false);
}

TEST_CASE("optimizer::param_copy_survives") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(2)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(3)),
                                     components::vector::parameter_kind::literal);

    params->set_parameter(id0, components::vector::make_scalar(&resource, int64_t(5)));
    REQUIRE(params->parameter(id0).get_value<int64_t>(0) == 5);

    storage_parameters copy1 = params->parameters().clone(&resource);
    REQUIRE(copy1.size() == 2);
    REQUIRE(copy1.at(id0).get_value<int64_t>(0) == 5);
    REQUIRE(copy1.at(id1).get_value<int64_t>(0) == 3);

    storage_parameters copy2 = copy1.clone(&resource);
    REQUIRE(copy2.at(id0).get_value<int64_t>(0) == 5);

    storage_parameters moved = std::move(copy2);
    REQUIRE(moved.at(id0).get_value<int64_t>(0) == 5);
}

// A comma join's WHERE equi conjunct moves onto a fresh INNER join, classified by path range.
namespace {
    // Left unstamped on purpose: validate_schema derives output_types() from the data chunk.
    static node_ptr make_promote_scan(std::pmr::memory_resource* r, std::initializer_list<const char*> cols) {
        std::pmr::vector<components::types::complex_logical_type> types(r);
        for (const char* name : cols) {
            types.emplace_back(components::types::logical_type::BIGINT, name);
        }
        auto chunk = gen_data_chunk(/*size=*/1, /*start=*/0, types, r);
        return make_node_raw_data(r, std::move(chunk));
    }
} // namespace

TEST_CASE("optimizer::promote_cross_join::comma_join_becomes_inner_hash") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto lt_param = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                          components::vector::parameter_kind::literal);

    auto scan_a = make_promote_scan(&resource, {"ak", "ap"});
    auto scan_b = make_promote_scan(&resource, {"bk"});

    auto join = make_node_join(&resource, join_type::cross);
    join->append_child(scan_a);
    join->append_child(scan_b);
    join->append_expression(make_compare_expression(&resource, compare_type::all_true));

    auto eq = make_compare_expression(&resource, compare_type::eq, key(&resource, "ak"), key(&resource, "bk"));
    auto lt = make_compare_expression(&resource, compare_type::lt, key(&resource, "ap"), lt_param);
    auto where = make_compare_union_expression(&resource, compare_type::union_and);
    where->append_child(eq);
    where->append_child(lt);

    auto outer = make_node_aggregate(&resource,
                                     qualified_name_t{core::schema_t{database_name}, core::relname_t{collection_name}});
    outer->append_child(join);
    outer->append_child(
        make_node_match(&resource,
                        qualified_name_t{core::schema_t{database_name}, core::relname_t{collection_name}},
                        where));

    auto sum_expr = make_aggregate_expression(&resource, "sum", key(&resource, "sum_ap"));
    sum_expr->append_param(key(&resource, "ap"));
    std::vector<expression_ptr> group_exprs;
    group_exprs.emplace_back(expression_ptr(sum_expr));
    outer->append_child(make_node_group(&resource, group_exprs));

    auto validated =
        services::dispatcher::validate_schema(test_validation_context(&resource), outer.get(), params->parameters());
    REQUIRE_FALSE(validated.has_error());
    REQUIRE(scan_a->output_types().size() == 2);
    REQUIRE(scan_b->output_types().size() == 1);

    node_ptr out = components::planner::optimizer::promote_cross_joins(&resource, outer);
    out = components::planner::optimizer::rewrite_hash_joins(&resource, out, nullptr);

    REQUIRE(out == outer);
    auto* agg = static_cast<node_aggregate_t*>(out.get());
    REQUIRE(agg->children().size() == 3);

    REQUIRE(agg->children()[0]->type() == node_type::join_t);
    auto* jn = static_cast<node_join_t*>(agg->children()[0].get());
    REQUIRE(jn->type() == join_type::inner);
    REQUIRE(jn->algo() == node_join_t::join_algo::hash);
    // The ON counts b's columns after a's two.
    REQUIRE(on_left_col(jn) == 0);
    REQUIRE(on_right_col(jn) == 2);

    REQUIRE(jn->expressions().size() == 1);
    auto* on = static_cast<compare_expression_t*>(jn->expressions()[0].get());
    REQUIRE(on->type() == compare_type::eq);
    REQUIRE(is_key(on->left()));
    REQUIRE(is_key(on->right()));
    REQUIRE(as_key(on->left()).path().size() == 1);
    REQUIRE(as_key(on->right()).path().size() == 1);

    REQUIRE(agg->children()[1]->type() == node_type::match_t);
    auto residual_match = agg->children()[1];
    REQUIRE(residual_match->expressions().size() == 1);
    auto* residual = static_cast<compare_expression_t*>(residual_match->expressions()[0].get());
    REQUIRE(residual->type() == compare_type::lt);

    REQUIRE(agg->children()[2]->type() == node_type::group_t);
}

// Regression: folding union_not must yield the complementary constant, not a partial fold that asserts in Release.
TEST_CASE("optimizer::not_fold_all_false_child") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(1)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(2)),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_union_expression(&resource, compare_type::union_not);
    comp->append_child(make_compare_expression(&resource, compare_type::eq, id0, id1));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::all_true);
    REQUIRE(c->children().empty());
}

TEST_CASE("optimizer::not_fold_all_true_child") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(1)),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(1)),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_union_expression(&resource, compare_type::union_not);
    comp->append_child(make_compare_expression(&resource, compare_type::eq, id0, id1));
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* c = static_cast<compare_expression_t*>(comp.get());
    REQUIRE(c->type() == compare_type::all_false);
    REQUIRE(c->children().empty());
}

namespace {
    using components::catalog::oid_t;
    constexpr auto prune_db = "database";
    constexpr auto prune_rel = "collection";

    core::schema_t pdb() { return core::schema_t{std::string{prune_db}}; }
    core::relname_t prel() { return core::relname_t{std::string{prune_rel}}; }

    // `idx` counts a join's right input after its left one, as an ON key does.
    key pruned_key(std::pmr::memory_resource* r, const char* name, size_t idx) {
        key k(r, name);
        std::pmr::vector<size_t> p{r};
        p.push_back(idx);
        k.set_path(std::move(p));
        return k;
    }

    expression_ptr proj_get_field(std::pmr::memory_resource* r, const char* name, size_t idx) {
        return expression_ptr(make_scalar_expression(r, scalar_type::get_field, pruned_key(r, name, idx)));
    }

    // A stored table of `ncols` BIGINT columns.
    components::logical_plan::resolved_table_metadata_t pruned_table(oid_t oid, size_t ncols) {
        components::logical_plan::resolved_table_metadata_t md;
        md.table_oid = oid;
        md.relkind = 'r';
        md.columns.resize(ncols);
        return md;
    }

    std::pmr::vector<components::types::complex_logical_type> bigints(std::pmr::memory_resource* r, size_t ncols) {
        return std::pmr::vector<components::types::complex_logical_type>(
            ncols,
            components::types::complex_logical_type{components::types::logical_type::BIGINT},
            r);
    }

    node_aggregate_ptr make_scan_agg(std::pmr::memory_resource* r,
                                     const components::logical_plan::resolved_table_metadata_t& md) {
        auto agg = make_node_aggregate(r, qualified_name_t{pdb(), prel()});
        agg->set_table_oid(md.table_oid);
        agg->set_table_metadata(&md);
        return agg;
    }

    size_t own_column(const expression_ptr& expression) { return expression->key().path().front(); }
} // namespace

TEST_CASE("optimizer::column_pruning") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto pid = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                     components::vector::parameter_kind::literal);

    SECTION("plain select") {
        const auto md = pruned_table(oid_t{9100}, 4);
        auto sel = make_node_select(&resource);
        sel->append_expression(proj_get_field(&resource, "a", 0));
        sel->append_expression(proj_get_field(&resource, "c", 2));
        auto agg = make_scan_agg(&resource, md);
        agg->append_child(sel);

        components::planner::optimize(&resource, agg, params.get(), test_execution_context(), no_indexes());
        REQUIRE(agg->projected_cols() == (std::vector<size_t>{0, 2}));
        REQUIRE(own_column(sel->expressions()[0]) == 0);
        REQUIRE(own_column(sel->expressions()[1]) == 1);
    }

    SECTION("where on an unselected column") {
        const auto md = pruned_table(oid_t{9102}, 4);
        auto sel = make_node_select(&resource);
        sel->append_expression(proj_get_field(&resource, "a", 0));
        auto where = make_compare_expression(&resource, compare_type::gt, pruned_key(&resource, "c", 2), pid);
        auto agg = make_scan_agg(&resource, md);
        agg->append_child(sel);
        agg->append_child(make_node_match(&resource, qualified_name_t{pdb(), prel()}, where));

        components::planner::optimize(&resource, agg, params.get(), test_execution_context(), no_indexes());
        REQUIRE(agg->projected_cols() == (std::vector<size_t>{0, 2}));
        REQUIRE(as_key(static_cast<compare_expression_t*>(where.get())->left()).path().front() == 1);
    }

    SECTION("select star") {
        const auto md = pruned_table(oid_t{9103}, 3);
        auto sel = make_node_select(&resource);
        sel->append_expression(
            expression_ptr(make_scalar_expression(&resource, scalar_type::star_expand, key{&resource})));
        auto agg = make_scan_agg(&resource, md);
        agg->append_child(sel);

        components::planner::optimize(&resource, agg, params.get(), test_execution_context(), no_indexes());
        REQUIRE(agg->projected_cols().empty());
    }

    SECTION("scan without projection") {
        const auto md = pruned_table(oid_t{9104}, 3);
        auto where = make_compare_expression(&resource, compare_type::gt, pruned_key(&resource, "c", 2), pid);
        auto agg = make_scan_agg(&resource, md);
        agg->append_child(make_node_match(&resource, qualified_name_t{pdb(), prel()}, where));

        components::planner::optimize(&resource, agg, params.get(), test_execution_context(), no_indexes());
        REQUIRE(agg->projected_cols().empty());
        REQUIRE(as_key(static_cast<compare_expression_t*>(where.get())->left()).path().front() == 2);
    }

    SECTION("group by") {
        const auto md = pruned_table(oid_t{9105}, 4);
        std::vector<expression_ptr> group_exprs;
        group_exprs.push_back(
            expression_ptr(make_scalar_expression(&resource, scalar_type::group_field, pruned_key(&resource, "k", 1))));
        auto sum = make_aggregate_expression(&resource, "sum", key(&resource, "sum_x"));
        sum->append_param(pruned_key(&resource, "x", 3));
        group_exprs.push_back(expression_ptr(sum));
        auto group = make_node_group(&resource, group_exprs);
        group->set_input_types(bigints(&resource, 4));

        // The group's $select reads the group output, not the scan.
        auto sel = make_node_select(&resource);
        sel->append_expression(proj_get_field(&resource, "k", 0));
        sel->append_expression(proj_get_field(&resource, "sum_x", 1));

        auto agg = make_scan_agg(&resource, md);
        agg->append_child(group);
        agg->append_child(sel);

        components::planner::optimize(&resource, agg, params.get(), test_execution_context(), no_indexes());
        REQUIRE(agg->projected_cols() == (std::vector<size_t>{1, 3}));
        REQUIRE(own_column(group->expressions()[0]) == 0);
        REQUIRE(as_key(static_cast<aggregate_expression_t*>(sum.get())->params().front()).path().front() == 1);
        REQUIRE(group->input_types().size() == 2);
        REQUIRE(own_column(sel->expressions()[0]) == 0);
        REQUIRE(own_column(sel->expressions()[1]) == 1);
    }

    SECTION("inner join") {
        const auto md1 = pruned_table(oid_t{9110}, 3);
        const auto md2 = pruned_table(oid_t{9111}, 3);

        auto agg_t1 = make_scan_agg(&resource, md1);
        agg_t1->set_output_types(bigints(&resource, 3));
        auto agg_t2 = make_scan_agg(&resource, md2);
        agg_t2->set_output_types(bigints(&resource, 3));

        // t1 (a, k, z) JOIN t2 (k, y, w) ON t1.k = t2.k
        auto join = make_node_join(&resource, join_type::inner);
        join->append_child(agg_t1);
        join->append_child(agg_t2);
        auto on = make_compare_expression(&resource,
                                          compare_type::eq,
                                          pruned_key(&resource, "k", 1),
                                          pruned_key(&resource, "k", 3));
        join->append_expression(on);
        join->set_output_types(bigints(&resource, 6));

        // SELECT t1.a, t2.y: joined positions 0 and 3 + 1.
        auto sel = make_node_select(&resource);
        sel->append_expression(proj_get_field(&resource, "a", 0));
        sel->append_expression(proj_get_field(&resource, "y", 4));

        auto parent = make_node_aggregate(&resource, qualified_name_t{pdb(), prel()});
        parent->append_child(join);
        parent->append_child(sel);

        components::planner::optimize(&resource,
                                      boost::static_pointer_cast<components::logical_plan::node_t>(parent),
                                      params.get(),
                                      test_execution_context(),
                                      no_indexes());

        REQUIRE(agg_t1->projected_cols() == (std::vector<size_t>{0, 1}));
        REQUIRE(agg_t2->projected_cols() == (std::vector<size_t>{0, 1}));
        REQUIRE(agg_t1->output_types().size() == 2);
        REQUIRE(join->output_types().size() == 4);
        auto* on_compare = static_cast<compare_expression_t*>(on.get());
        REQUIRE(as_key(on_compare->left()).path().front() == 1);
        REQUIRE(as_key(on_compare->right()).path().front() == 2);
        REQUIRE(own_column(sel->expressions()[0]) == 0);
        REQUIRE(own_column(sel->expressions()[1]) == 3);
    }

    SECTION("delete") {
        auto md = pruned_table(oid_t{9120}, 6);
        md.columns[3].attname = "k";

        // DELETE FROM t (c0..c5) WHERE c4 > 5, an index on c3, an FK whose parent column is c1.
        auto where = make_compare_expression(&resource, compare_type::gt, pruned_key(&resource, "c4", 4), pid);
        auto del = make_node_delete(&resource,
                                    make_node_match(&resource, qualified_name_t{pdb(), prel()}, where),
                                    make_node_limit(&resource, limit_t::all()));
        del->set_table_oid(md.table_oid);
        del->set_table_metadata(&md);
        del->set_index_key_columns({3});
        components::catalog::fk_info_t fk;
        fk.parent_col_indices = {1};
        del->set_referencing_fks({fk});
        auto cascade = boost::intrusive_ptr(new node_fk_cascade_t(&resource, core::schema_t{}, core::relname_t{}, fk));
        cascade->append_child(del);

        components::planner::optimize(&resource, cascade, params.get(), test_execution_context(), no_indexes());
        REQUIRE(del->projected_cols() == (std::vector<size_t>{1, 3, 4}));
        REQUIRE(as_key(static_cast<compare_expression_t*>(where.get())->left()).path().front() == 2);
        REQUIRE(del->referencing_fks().front().parent_col_indices == std::vector<size_t>{0});
        REQUIRE(cascade->fk().parent_col_indices == std::vector<size_t>{0});
    }
}

// A WHERE match above a union is cloned onto each branch via positional identity (output column i == branch
// column i); a conjunct a branch can't expose via that mapping stays residual above instead.
namespace {
    static node_ptr branch_match_child(const node_ptr& branch) {
        if (!branch || branch->type() != node_type::aggregate_t) {
            return nullptr;
        }
        for (const auto& c : branch->children()) {
            if (c && c->type() == node_type::match_t) {
                return c;
            }
        }
        return nullptr;
    }

    static node_ptr build_union_over_where(std::pmr::memory_resource* r,
                                           components::logical_plan::parameter_node_t* params,
                                           std::initializer_list<const char*> left_cols,
                                           std::initializer_list<const char*> right_cols,
                                           bool all,
                                           const expression_ptr& where) {
        auto scan_l = make_promote_scan(r, left_cols);
        auto scan_r = make_promote_scan(r, right_cols);
        auto uni = make_node_union(r, scan_l, scan_r, all);
        auto outer =
            make_node_aggregate(r, qualified_name_t{core::schema_t{database_name}, core::relname_t{collection_name}});
        outer->append_child(uni);
        outer->append_child(
            make_node_match(r,
                            qualified_name_t{core::schema_t{database_name}, core::relname_t{collection_name}},
                            where));
        auto validated =
            services::dispatcher::validate_schema(test_validation_context(r), outer.get(), params->parameters());
        REQUIRE_FALSE(validated.has_error());
        return outer;
    }
} // namespace

TEST_CASE("optimizer::pushdown_filter::union_all_pushes_into_each_branch") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto gt = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                    components::vector::parameter_kind::literal);

    auto where = make_compare_expression(&resource, compare_type::gt, key(&resource, "a"), gt);
    auto outer = build_union_over_where(&resource, params.get(), {"a", "b"}, {"a", "b"}, /*all=*/true, where);

    node_ptr out = components::planner::optimizer::pushdown_filter(&resource, outer);

    REQUIRE(out->type() == node_type::union_t);
    REQUIRE(out->children().size() == 2);
    for (const auto& branch : out->children()) {
        auto m = branch_match_child(branch);
        REQUIRE(m != nullptr);
        REQUIRE(m->expressions().size() == 1);
        auto* cmp = static_cast<compare_expression_t*>(m->expressions()[0].get());
        REQUIRE(cmp->type() == compare_type::gt);
        REQUIRE(is_key(cmp->left()));
        REQUIRE(as_key(cmp->left()).as_string() == "a");
        REQUIRE(branch->children()[0]->type() == node_type::data_t);
    }
}

TEST_CASE("optimizer::pushdown_filter::plain_union_pushes_into_each_branch") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto gt = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                    components::vector::parameter_kind::literal);

    auto where = make_compare_expression(&resource, compare_type::gt, key(&resource, "a"), gt);
    auto outer = build_union_over_where(&resource, params.get(), {"a", "b"}, {"a", "b"}, /*all=*/false, where);

    node_ptr out = components::planner::optimizer::pushdown_filter(&resource, outer);

    REQUIRE(out->type() == node_type::union_t);
    REQUIRE(static_cast<node_union_t*>(out.get())->all() == false);
    REQUIRE(out->children().size() == 2);
    for (const auto& branch : out->children()) {
        REQUIRE(branch_match_child(branch) != nullptr);
    }
}

TEST_CASE("optimizer::pushdown_filter::union_conjunction_all_mappable") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto gt = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                    components::vector::parameter_kind::literal);
    auto lt = params->add_parameter(components::vector::make_scalar(&resource, int64_t(10)),
                                    components::vector::parameter_kind::literal);

    auto c1 = make_compare_expression(&resource, compare_type::gt, key(&resource, "a"), gt);
    auto c2 = make_compare_expression(&resource, compare_type::lt, key(&resource, "b"), lt);
    auto where = make_compare_union_expression(&resource, compare_type::union_and);
    where->append_child(c1);
    where->append_child(c2);

    auto outer = build_union_over_where(&resource, params.get(), {"a", "b"}, {"a", "b"}, /*all=*/true, where);
    node_ptr out = components::planner::optimizer::pushdown_filter(&resource, outer);

    REQUIRE(out->type() == node_type::union_t);
    for (const auto& branch : out->children()) {
        auto m = branch_match_child(branch);
        REQUIRE(m != nullptr);
        REQUIRE(m->expressions().size() == 1);
        auto* cmp = static_cast<compare_expression_t*>(m->expressions()[0].get());
        REQUIRE(is_union_compare_condition(cmp->type()));
        REQUIRE(cmp->children().size() == 2);
    }
}

TEST_CASE("optimizer::pushdown_filter::union_residual_stays_above_for_non_mappable") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto gt = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                    components::vector::parameter_kind::literal);
    auto lt = params->add_parameter(components::vector::make_scalar(&resource, int64_t(10)),
                                    components::vector::parameter_kind::literal);

    auto c1 = make_compare_expression(&resource, compare_type::gt, key(&resource, "a"), gt);
    auto c2 = make_compare_expression(&resource, compare_type::lt, key(&resource, "b"), lt);
    auto where = make_compare_union_expression(&resource, compare_type::union_and);
    where->append_child(c1);
    where->append_child(c2);

    auto outer = build_union_over_where(&resource, params.get(), {"a", "b"}, {"a", "c"}, /*all=*/true, where);
    node_ptr out = components::planner::optimizer::pushdown_filter(&resource, outer);

    REQUIRE(out->type() == node_type::aggregate_t);
    REQUIRE(out->children()[0]->type() == node_type::union_t);

    node_ptr residual_match;
    for (const auto& c : out->children()) {
        if (c->type() == node_type::match_t) {
            residual_match = c;
        }
    }
    REQUIRE(residual_match != nullptr);
    REQUIRE(residual_match->expressions().size() == 1);
    auto* rcmp = static_cast<compare_expression_t*>(residual_match->expressions()[0].get());
    REQUIRE(rcmp->type() == compare_type::lt);
    REQUIRE(is_key(rcmp->left()));
    REQUIRE(as_key(rcmp->left()).as_string() == "b");

    for (const auto& branch : out->children()[0]->children()) {
        auto m = branch_match_child(branch);
        REQUIRE(m != nullptr);
        auto* cmp = static_cast<compare_expression_t*>(m->expressions()[0].get());
        REQUIRE(cmp->type() == compare_type::gt);
        REQUIRE(as_key(cmp->left()).as_string() == "a");
    }
}

// A filtered column name colliding across join sides would strand both under name-based bucketing; this
// buckets by the stamped path instead.
namespace {
    node_aggregate_ptr join_scan(std::pmr::memory_resource* r, std::initializer_list<const char*> cols) {
        auto agg = make_node_aggregate(r, qualified_name_t{pdb(), prel()});
        std::pmr::vector<components::types::complex_logical_type> out(r);
        for (const char* c : cols) {
            out.emplace_back(components::types::logical_type::BIGINT, c);
        }
        agg->set_output_types(std::move(out));
        return agg;
    }
} // namespace

TEST_CASE("optimizer::pushdown_filter::join_shared_column_name_buckets_by_side") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto p5 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                    components::vector::parameter_kind::literal);
    auto p7 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(7)),
                                    components::vector::parameter_kind::literal);

    auto left = join_scan(&resource, {"id", "k"});
    auto right = join_scan(&resource, {"id", "k"});
    auto join = make_node_join(&resource, join_type::inner);
    join->append_child(left);
    join->append_child(right);
    join->append_expression(make_compare_expression(&resource,
                                                    compare_type::eq,
                                                    pruned_key(&resource, "k", 1),
                                                    pruned_key(&resource, "k", 3)));

    auto c1 = make_compare_expression(&resource, compare_type::eq, pruned_key(&resource, "id", 0), p5);
    auto c2 = make_compare_expression(&resource, compare_type::eq, pruned_key(&resource, "id", 2), p7);
    auto where = make_compare_union_expression(&resource, compare_type::union_and);
    where->append_child(c1);
    where->append_child(c2);

    auto outer = make_node_aggregate(&resource, qualified_name_t{pdb(), prel()});
    outer->append_child(join);
    outer->append_child(make_node_match(&resource, qualified_name_t{pdb(), prel()}, where));

    node_ptr out = components::planner::optimizer::pushdown_filter(&resource, outer);

    REQUIRE(out == join);
    REQUIRE(join->children()[0]->type() == node_type::aggregate_t);
    REQUIRE(join->children()[0]->children().size() == 2);
    REQUIRE(join->children()[0]->children()[0] == left);
    REQUIRE(join->children()[0]->children()[1]->type() == node_type::match_t);
    REQUIRE(join->children()[1]->type() == node_type::aggregate_t);
    REQUIRE(join->children()[1]->children().size() == 2);
    REQUIRE(join->children()[1]->children()[0] == right);
    REQUIRE(join->children()[1]->children()[1]->type() == node_type::match_t);
}

TEST_CASE("optimizer::pushdown_filter::left_join_null_padded_side_filter_stays_residual") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto p5 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                    components::vector::parameter_kind::literal);
    auto p7 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(7)),
                                    components::vector::parameter_kind::literal);

    auto left = join_scan(&resource, {"id", "k"});
    auto right = join_scan(&resource, {"id", "k"});
    auto join = make_node_join(&resource, join_type::left);
    join->append_child(left);
    join->append_child(right);
    join->append_expression(make_compare_expression(&resource,
                                                    compare_type::eq,
                                                    pruned_key(&resource, "k", 1),
                                                    pruned_key(&resource, "k", 3)));

    auto c1 = make_compare_expression(&resource, compare_type::eq, pruned_key(&resource, "id", 0), p5);
    auto c2 = make_compare_expression(&resource, compare_type::eq, pruned_key(&resource, "id", 2), p7);
    auto where = make_compare_union_expression(&resource, compare_type::union_and);
    where->append_child(c1);
    where->append_child(c2);

    auto outer = make_node_aggregate(&resource, qualified_name_t{pdb(), prel()});
    outer->append_child(join);
    outer->append_child(make_node_match(&resource, qualified_name_t{pdb(), prel()}, where));

    node_ptr out = components::planner::optimizer::pushdown_filter(&resource, outer);

    REQUIRE(out == outer);
    REQUIRE(out->children()[0] == join);

    REQUIRE(join->children()[0]->type() == node_type::aggregate_t);
    REQUIRE(join->children()[0]->children().size() == 2);
    REQUIRE(join->children()[0]->children()[0] == left);
    REQUIRE(join->children()[0]->children()[1]->type() == node_type::match_t);

    REQUIRE(join->children()[1] == right);

    node_ptr residual_match;
    for (const auto& c : out->children()) {
        if (c->type() == node_type::match_t) {
            residual_match = c;
        }
    }
    REQUIRE(residual_match != nullptr);
    REQUIRE(residual_match->expressions().size() == 1);
    auto* rcmp = static_cast<compare_expression_t*>(residual_match->expressions()[0].get());
    REQUIRE(rcmp->type() == compare_type::eq);
    REQUIRE(is_key(rcmp->left()));
    REQUIRE(as_key(rcmp->left()).path().size() == 1);
    REQUIRE(as_key(rcmp->left()).path()[0] == 2);
}

// An equi-join condition lets a WHERE on one side (`t1.k=5`) synthesize the same filter on the other side
// (`t2.k2=5`) and push it below both scans.
TEST_CASE("optimizer::pushdown_filter::inner_join_transitive_equi_propagation") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto p5 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                    components::vector::parameter_kind::literal);

    auto left = join_scan(&resource, {"a", "k"});
    auto right = join_scan(&resource, {"b", "k2"});
    auto join = make_node_join(&resource, join_type::inner);
    join->append_child(left);
    join->append_child(right);
    join->append_expression(make_compare_expression(&resource,
                                                    compare_type::eq,
                                                    pruned_key(&resource, "k", 1),
                                                    pruned_key(&resource, "k2", 3)));

    auto where = make_compare_expression(&resource, compare_type::eq, pruned_key(&resource, "k", 1), p5);

    auto outer = make_node_aggregate(&resource, qualified_name_t{pdb(), prel()});
    outer->append_child(join);
    outer->append_child(make_node_match(&resource, qualified_name_t{pdb(), prel()}, where));

    node_ptr out = components::planner::optimizer::pushdown_filter(&resource, outer);

    REQUIRE(out == join);

    REQUIRE(join->children()[0]->type() == node_type::aggregate_t);
    REQUIRE(join->children()[0]->children().size() == 2);
    REQUIRE(join->children()[0]->children()[0] == left);
    auto lm = join->children()[0]->children()[1];
    REQUIRE(lm->type() == node_type::match_t);
    auto* lcmp = static_cast<compare_expression_t*>(lm->expressions()[0].get());
    REQUIRE(lcmp->type() == compare_type::eq);
    REQUIRE(is_key(lcmp->left()));
    REQUIRE(as_key(lcmp->left()).as_string() == "k");
    REQUIRE(as_key(lcmp->left()).path()[0] == 1);
    REQUIRE(is_parameter(lcmp->right()));
    REQUIRE(as_parameter(lcmp->right()) == p5);

    REQUIRE(join->children()[1]->type() == node_type::aggregate_t);
    REQUIRE(join->children()[1]->children().size() == 2);
    REQUIRE(join->children()[1]->children()[0] == right);
    auto rm = join->children()[1]->children()[1];
    REQUIRE(rm->type() == node_type::match_t);
    auto* rc = static_cast<compare_expression_t*>(rm->expressions()[0].get());
    REQUIRE(rc->type() == compare_type::eq);
    REQUIRE(is_key(rc->left()));
    REQUIRE(as_key(rc->left()).as_string() == "k2");
    REQUIRE(as_key(rc->left()).path().size() == 1);
    REQUIRE(as_key(rc->left()).path()[0] == 1);
    REQUIRE(is_parameter(rc->right()));
    REQUIRE(as_parameter(rc->right()) == p5);
}

TEST_CASE("optimizer::pushdown_filter::inner_join_transitive_range_propagation") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto p5 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                    components::vector::parameter_kind::literal);

    auto left = join_scan(&resource, {"a", "k"});
    auto right = join_scan(&resource, {"b", "k2"});
    auto join = make_node_join(&resource, join_type::inner);
    join->append_child(left);
    join->append_child(right);
    join->append_expression(make_compare_expression(&resource,
                                                    compare_type::eq,
                                                    pruned_key(&resource, "k", 1),
                                                    pruned_key(&resource, "k2", 3)));

    auto where = make_compare_expression(&resource, compare_type::gt, pruned_key(&resource, "k", 1), p5);

    auto outer = make_node_aggregate(&resource, qualified_name_t{pdb(), prel()});
    outer->append_child(join);
    outer->append_child(make_node_match(&resource, qualified_name_t{pdb(), prel()}, where));

    node_ptr out = components::planner::optimizer::pushdown_filter(&resource, outer);

    REQUIRE(out == join);

    REQUIRE(join->children()[1]->type() == node_type::aggregate_t);
    REQUIRE(join->children()[1]->children().size() == 2);
    REQUIRE(join->children()[1]->children()[0] == right);
    auto rm = join->children()[1]->children()[1];
    REQUIRE(rm->type() == node_type::match_t);
    auto* rc = static_cast<compare_expression_t*>(rm->expressions()[0].get());
    REQUIRE(rc->type() == compare_type::gt);
    REQUIRE(is_key(rc->left()));
    REQUIRE(as_key(rc->left()).as_string() == "k2");
    REQUIRE(as_key(rc->left()).path()[0] == 1);
    REQUIRE(is_parameter(rc->right()));
    REQUIRE(as_parameter(rc->right()) == p5);
}

// Transitive propagation is gated to INNER/CROSS: on LEFT join, an unmatched row has the right key NULL.
TEST_CASE("optimizer::pushdown_filter::left_join_no_transitive_propagation") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto p5 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                    components::vector::parameter_kind::literal);

    auto left = join_scan(&resource, {"a", "k"});
    auto right = join_scan(&resource, {"b", "k2"});
    auto join = make_node_join(&resource, join_type::left);
    join->append_child(left);
    join->append_child(right);
    join->append_expression(make_compare_expression(&resource,
                                                    compare_type::eq,
                                                    pruned_key(&resource, "k", 1),
                                                    pruned_key(&resource, "k2", 3)));

    auto where = make_compare_expression(&resource, compare_type::eq, pruned_key(&resource, "k", 1), p5);

    auto outer = make_node_aggregate(&resource, qualified_name_t{pdb(), prel()});
    outer->append_child(join);
    outer->append_child(make_node_match(&resource, qualified_name_t{pdb(), prel()}, where));

    node_ptr out = components::planner::optimizer::pushdown_filter(&resource, outer);

    REQUIRE(out == join);
    REQUIRE(join->children()[0]->type() == node_type::aggregate_t);
    REQUIRE(join->children()[0]->children().size() == 2);
    REQUIRE(join->children()[0]->children()[0] == left);
    REQUIRE(join->children()[0]->children()[1]->type() == node_type::match_t);

    REQUIRE(join->children()[1] == right);
}

namespace {
    using components::logical_plan::make_node_group;
    using components::logical_plan::make_node_select;
    using components::logical_plan::node_aggregate_t;

    scalar_expression_ptr drd_proj_col(std::pmr::memory_resource* r, const std::string& name, size_t pos) {
        auto se = make_scalar_expression(r, scalar_type::get_field, key(r, name));
        se->key().path().push_back(pos);
        return se;
    }

    key drd_on_key(std::pmr::memory_resource* r, const std::string& name, size_t pos) {
        key k(r, name);
        k.path().push_back(pos);
        return k;
    }

    size_t drd_column(const std::string& name) {
        if (name == "a") {
            return 0;
        }
        if (name == "b") {
            return 1;
        }
        return 2;
    }

    node_group_ptr drd_group(std::pmr::memory_resource* r,
                             const std::vector<std::string>& keys,
                             const std::vector<std::string>& projected,
                             bool with_count) {
        std::vector<expression_ptr> exprs;
        for (const auto& k : keys) {
            auto se = make_scalar_expression(r, scalar_type::group_field, key(r, k));
            se->key().path().push_back(drd_column(k));
            exprs.push_back(se);
        }
        for (const auto& p : projected) {
            exprs.push_back(drd_proj_col(r, p, drd_column(p)));
        }
        if (with_count) {
            auto cnt = make_aggregate_expression(r, "count", key(r, "c"));
            cnt->append_param(key(r, "v"));
            exprs.push_back(expression_ptr(cnt));
        }
        return make_node_group(r, exprs);
    }

    node_aggregate_ptr
    drd_agg(std::pmr::memory_resource* r, const node_group_ptr& group, const node_select_ptr& select) {
        auto agg =
            make_node_aggregate(r, qualified_name_t{core::schema_t{database_name}, core::relname_t{collection_name}});
        agg->set_distinct(true);
        if (group) {
            agg->append_child(group);
        }
        if (select) {
            agg->append_child(select);
        }
        return agg;
    }

    bool drd_is_distinct_after(std::pmr::memory_resource* r, const node_aggregate_ptr& agg) {
        auto out = components::planner::optimizer::drop_redundant_distinct(r, agg);
        return static_cast<node_aggregate_t*>(out.get())->is_distinct();
    }
} // namespace

TEST_CASE("optimizer::drop_redundant_distinct::plain_keys_equal_projection") {
    auto resource = core::pmr::otterbrix_resource();
    auto group = drd_group(&resource, {"a", "b"}, {"a", "b"}, /*with_count=*/false);
    REQUIRE_FALSE(drd_is_distinct_after(&resource, drd_agg(&resource, group, node_select_ptr{})));
}

TEST_CASE("optimizer::drop_redundant_distinct::plain_keys_subset_of_projection") {
    auto resource = core::pmr::otterbrix_resource();
    auto group = drd_group(&resource, {"a"}, {"a", "b"}, /*with_count=*/false);
    REQUIRE_FALSE(drd_is_distinct_after(&resource, drd_agg(&resource, group, node_select_ptr{})));
}

TEST_CASE("optimizer::drop_redundant_distinct::plain_subset_with_aggregate_projection") {
    auto resource = core::pmr::otterbrix_resource();
    auto group = drd_group(&resource, {"a"}, {"a"}, /*with_count=*/true);
    REQUIRE_FALSE(drd_is_distinct_after(&resource, drd_agg(&resource, group, node_select_ptr{})));
}

TEST_CASE("optimizer::drop_redundant_distinct::plain_trap_group_not_subset") {
    auto resource = core::pmr::otterbrix_resource();
    auto group = drd_group(&resource, {"a", "b"}, {"a"}, /*with_count=*/false);
    REQUIRE(drd_is_distinct_after(&resource, drd_agg(&resource, group, node_select_ptr{})));
}

TEST_CASE("optimizer::drop_redundant_distinct::no_group_by_untouched") {
    auto resource = core::pmr::otterbrix_resource();
    auto select = make_node_select(&resource);
    select->append_expression(drd_proj_col(&resource, "a", 0));
    REQUIRE(drd_is_distinct_after(&resource, drd_agg(&resource, node_group_ptr{}, select)));
}

TEST_CASE("optimizer::drop_redundant_distinct::distinct_on_keys_subset") {
    auto resource = core::pmr::otterbrix_resource();
    auto group = drd_group(&resource, {"a", "b"}, {"a", "b"}, /*with_count=*/false);
    auto agg = drd_agg(&resource, group, node_select_ptr{});
    std::pmr::vector<key> on(&resource);
    on.push_back(drd_on_key(&resource, "a", 0));
    on.push_back(drd_on_key(&resource, "b", 1));
    agg->set_distinct_on_keys(std::move(on));
    auto out = components::planner::optimizer::drop_redundant_distinct(&resource, agg);
    auto* a = static_cast<node_aggregate_t*>(out.get());
    REQUIRE_FALSE(a->is_distinct());
    REQUIRE(a->distinct_on_keys().empty());
}

TEST_CASE("optimizer::drop_redundant_distinct::distinct_on_keys_not_subset") {
    auto resource = core::pmr::otterbrix_resource();
    auto group = drd_group(&resource, {"a", "b"}, {"a", "b"}, /*with_count=*/false);
    auto agg = drd_agg(&resource, group, node_select_ptr{});
    std::pmr::vector<key> on(&resource);
    on.push_back(drd_on_key(&resource, "a", 0));
    agg->set_distinct_on_keys(std::move(on));
    auto out = components::planner::optimizer::drop_redundant_distinct(&resource, agg);
    REQUIRE(static_cast<node_aggregate_t*>(out.get())->is_distinct());
}

// eager_aggregation pushes a MIN/MAX partial onto the single join side owning every group key and aggregate arg.
namespace { namespace eag {
    std::pmr::vector<size_t> path1(std::pmr::memory_resource* r, size_t i) {
        std::pmr::vector<size_t> p{r};
        p.push_back(i);
        return p;
    }

    node_aggregate_ptr leaf(std::pmr::memory_resource* r,
                            const char* rel,
                            components::catalog::oid_t oid,
                            std::initializer_list<const char*> cols) {
        auto a = make_node_aggregate(r, qualified_name_t{core::schema_t{"db"}, core::relname_t{rel}});
        a->set_table_oid(oid);
        std::pmr::vector<components::types::complex_logical_type> types(r);
        for (const char* c : cols) {
            types.emplace_back(components::types::logical_type::BIGINT, c);
        }
        a->set_output_types(std::move(types));
        return a;
    }

    key col(std::pmr::memory_resource* r, const char* name, size_t path) {
        key k(r, name);
        k.set_path(path1(r, path));
        return k;
    }

    node_aggregate_ptr make_join_agg(std::pmr::memory_resource* r,
                                     const std::string& fn,
                                     bool hash = true,
                                     size_t key_path = 0,
                                     size_t agg_arg_path = 2) {
        auto a = leaf(r, "a", components::catalog::oid_t{100}, {"g", "k", "x"});
        auto b = leaf(r, "b", components::catalog::oid_t{200}, {"k"});
        auto join = make_node_join(r, join_type::inner);
        join->append_child(a);
        join->append_child(b);
        join->append_expression(
            make_compare_expression(r, compare_type::eq, param_storage{col(r, "k", 1)}, param_storage{col(r, "k", 3)}));
        if (hash) {
            join->set_algo(node_join_t::join_algo::hash);
        }
        auto gexpr = make_scalar_expression(r, scalar_type::group_field, col(r, "g", key_path));
        auto aexpr = make_aggregate_expression(r, fn, key(r, "m"), col(r, "x", agg_arg_path));
        aexpr->set_mergeable(true);
        aexpr->set_result_type(components::types::complex_logical_type{components::types::logical_type::BIGINT});
        std::vector<expression_ptr> gxs;
        gxs.emplace_back(gexpr);
        gxs.emplace_back(expression_ptr(aexpr));
        auto group = make_node_group(r, gxs);
        auto outer = make_node_aggregate(r, qualified_name_t{});
        outer->append_child(join);
        outer->append_child(group);
        return outer;
    }

    node_group_t* pushed_partial(const node_ptr& outer) {
        auto* join = static_cast<node_join_t*>(outer->children()[0].get());
        for (const auto& c : join->children()[0]->children()) {
            if (c && c->type() == node_type::group_t) {
                return static_cast<node_group_t*>(c.get());
            }
        }
        return nullptr;
    }
}} // namespace ::eag

TEST_CASE("optimizer::eager_aggregation::min_is_pushed") {
    auto resource = core::pmr::otterbrix_resource();
    auto outer = eag::make_join_agg(&resource, "min");
    REQUIRE(eag::pushed_partial(outer) == nullptr);

    components::planner::optimizer::eager_aggregation(&resource, outer);

    auto* partial = eag::pushed_partial(outer);
    REQUIRE(partial != nullptr);
    REQUIRE(partial->expressions().size() == 5);
    for (size_t i = 0; i < 2; i++) {
        REQUIRE(partial->expressions()[i]->group() == expression_group::scalar);
        CHECK(static_cast<scalar_expression_t*>(partial->expressions()[i].get())->type() == scalar_type::group_field);
    }
    for (size_t i = 2; i < 4; i++) {
        REQUIRE(partial->expressions()[i]->group() == expression_group::scalar);
        CHECK(static_cast<scalar_expression_t*>(partial->expressions()[i].get())->type() == scalar_type::get_field);
    }
    REQUIRE(partial->expressions()[4]->group() == expression_group::aggregate);
    CHECK(static_cast<aggregate_expression_t*>(partial->expressions()[4].get())->function_name() == "min");
    CHECK(static_cast<aggregate_expression_t*>(partial->expressions()[4].get())->result_type().type() ==
          components::types::logical_type::BIGINT);

    auto* join = static_cast<node_join_t*>(outer->children()[0].get());
    CHECK(on_left_col(join) == 1);
    // The partial [g, k, m] is as wide as a was, so b.k still counts after three columns.
    CHECK(on_right_col(join) == 3);

    node_group_t* final_group = nullptr;
    for (const auto& c : outer->children()) {
        if (c->type() == node_type::group_t) {
            final_group = static_cast<node_group_t*>(c.get());
        }
    }
    REQUIRE(final_group != nullptr);
    auto* final_agg = static_cast<aggregate_expression_t*>(final_group->expressions()[1].get());
    REQUIRE(final_agg->function_name() == "min");
    REQUIRE(is_key(final_agg->params()[0]));
    CHECK(as_key(final_agg->params()[0]).path().size() == 1);
    CHECK(as_key(final_agg->params()[0]).path()[0] == 2);
}

TEST_CASE("optimizer::eager_aggregation::partial_group_carries_the_partial_output_types") {
    auto resource = core::pmr::otterbrix_resource();
    auto outer = eag::make_join_agg(&resource, "min");
    components::planner::optimizer::eager_aggregation(&resource, outer);
    auto* partial = eag::pushed_partial(outer);
    REQUIRE(partial != nullptr);
    const auto& pushed = static_cast<node_join_t*>(outer->children()[0].get())->children()[0];
    REQUIRE(pushed->has_output_types());
    REQUIRE(partial->has_output_types());
    REQUIRE(partial->output_types().size() == pushed->output_types().size());
    for (size_t i = 0; i < pushed->output_types().size(); ++i) {
        CHECK(partial->output_types()[i] == pushed->output_types()[i]);
        CHECK(partial->output_types()[i].alias() == pushed->output_types()[i].alias());
    }
}

TEST_CASE("optimizer::eager_aggregation::max_is_pushed") {
    auto resource = core::pmr::otterbrix_resource();
    auto outer = eag::make_join_agg(&resource, "max");
    components::planner::optimizer::eager_aggregation(&resource, outer);
    auto* partial = eag::pushed_partial(outer);
    REQUIRE(partial != nullptr);
    REQUIRE(partial->expressions().size() == 5);
    CHECK(static_cast<aggregate_expression_t*>(partial->expressions()[4].get())->function_name() == "max");
}

TEST_CASE("optimizer::eager_aggregation::sum_is_not_pushed") {
    auto resource = core::pmr::otterbrix_resource();
    // SUM over-counts on join duplication and needs a uniqueness proof the plan lacks.
    auto outer = eag::make_join_agg(&resource, "sum");
    components::planner::optimizer::eager_aggregation(&resource, outer);
    REQUIRE(eag::pushed_partial(outer) == nullptr);
}

TEST_CASE("optimizer::eager_aggregation::nested_loop_join_is_not_pushed") {
    auto resource = core::pmr::otterbrix_resource();
    auto outer = eag::make_join_agg(&resource, "min", /*hash=*/false);
    components::planner::optimizer::eager_aggregation(&resource, outer);
    REQUIRE(eag::pushed_partial(outer) == nullptr);
}

TEST_CASE("optimizer::eager_aggregation::cross_side_reference_is_not_pushed") {
    auto resource = core::pmr::otterbrix_resource();
    auto outer = eag::make_join_agg(&resource, "min", /*hash=*/true, /*key_path=*/0, /*agg_arg_path=*/3);
    components::planner::optimizer::eager_aggregation(&resource, outer);
    REQUIRE(eag::pushed_partial(outer) == nullptr);
}

// try_fold_compare must skip (not assert) an unfoldable kind like regex; try_fold_scalar must decline
// non-numeric constants rather than box them, since compute_binary_arithmetic throws on them.
TEST_CASE("optimizer::constant_folding::unfoldable_comparison_kind_is_left_unfolded") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, std::string("abc")),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, std::string("b.*")),
                                     components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::regex, id0, id1);
    auto node = make_match_with_expr(&resource, comp);

    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    REQUIRE(comp->type() == compare_type::regex);
    REQUIRE(std::holds_alternative<core::parameter_id_t>(comp->left()));
    REQUIRE(std::holds_alternative<core::parameter_id_t>(comp->right()));
}

TEST_CASE("optimizer::constant_folding::non_numeric_constant_arithmetic_is_declined_not_folded") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(components::vector::make_scalar(&resource, std::string("a")),
                                     components::vector::parameter_kind::literal);
    auto id1 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(1)),
                                     components::vector::parameter_kind::literal);

    auto scalar = make_scalar_expression(&resource, scalar_type::add);
    scalar->append_param(id0);
    scalar->append_param(id1);

    auto comp = make_compare_expression(&resource, compare_type::eq, key(&resource, "field"), expression_ptr(scalar));
    auto node = make_match_with_expr(&resource, comp);

    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    auto* s = static_cast<scalar_expression_t*>(scalar.get());
    REQUIRE(s->params().size() == 2);
    REQUIRE(s->type() == scalar_type::add);
}

namespace {
    using components::types::complex_logical_type;
    using components::types::logical_type;
    namespace vec = components::vector;

    // Folds `left op right` under a match and returns the scalar expression for inspection.
    boost::intrusive_ptr<scalar_expression_t> fold_scalar_pair(std::pmr::memory_resource* resource,
                                                               const boost::intrusive_ptr<parameter_node_t>& params,
                                                               scalar_type op,
                                                               const complex_logical_type& result,
                                                               core::parameter_id_t left,
                                                               core::parameter_id_t right) {
        auto scalar = make_scalar_expression(resource, op);
        scalar->set_result_type(result);
        scalar->append_param(left);
        scalar->append_param(right);
        auto comp = make_compare_expression(resource, compare_type::eq, key(resource, "field"), expression_ptr(scalar));
        auto node = make_match_with_expr(resource, comp);
        components::planner::optimize(resource, node, params.get(), test_execution_context(), no_indexes());
        return boost::intrusive_ptr<scalar_expression_t>(static_cast<scalar_expression_t*>(scalar.get()));
    }
} // namespace

TEST_CASE("optimizer::fold_needs_a_stamped_result_type") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(vec::make_scalar(&resource, int64_t(2)), vec::parameter_kind::literal);
    auto id1 = params->add_parameter(vec::make_scalar(&resource, int64_t(3)), vec::parameter_kind::literal);

    auto s =
        fold_scalar_pair(&resource, params, scalar_type::add, complex_logical_type{logical_type::INVALID}, id0, id1);

    REQUIRE(s->params().size() == 2);
    REQUIRE(params->parameters().size() == 2);
}

TEST_CASE("optimizer::bound_dollar_parameter_folds") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(vec::make_scalar(&resource, int64_t(2)), vec::parameter_kind::external);
    auto id1 = params->add_parameter(vec::make_scalar(&resource, int64_t(3)), vec::parameter_kind::literal);

    auto s =
        fold_scalar_pair(&resource, params, scalar_type::add, complex_logical_type{logical_type::BIGINT}, id0, id1);

    REQUIRE(s->params().size() == 1);
    auto new_id = std::get<core::parameter_id_t>(s->params()[0]);
    REQUIRE(new_id != id0);
    REQUIRE(params->parameter(new_id).get_value<int64_t>(0) == 5);
    REQUIRE(params->parameter(id0).get_value<int64_t>(0) == 2);
    REQUIRE(params->parameters().kind(new_id) == vec::parameter_kind::literal);
}

TEST_CASE("optimizer::execution_slot_on_either_side_is_not_folded") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(vec::make_scalar(&resource, int64_t(2)), vec::parameter_kind::literal);
    auto id1 = params->add_parameter(vec::make_scalar(&resource, int64_t(3)), vec::parameter_kind::execution);

    auto s =
        fold_scalar_pair(&resource, params, scalar_type::add, complex_logical_type{logical_type::BIGINT}, id0, id1);

    REQUIRE(s->params().size() == 2);
    REQUIRE(params->parameters().size() == 2);
}

TEST_CASE("optimizer::scalar_fold_decimal") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto type = complex_logical_type::create_decimal(&resource, 10, 2);
    REQUIRE_FALSE(type.has_error());
    auto id0 = params->add_parameter(vec::make_decimal(&resource, type.value(), 150), vec::parameter_kind::literal);
    auto id1 = params->add_parameter(vec::make_decimal(&resource, type.value(), 225), vec::parameter_kind::literal);

    auto s = fold_scalar_pair(&resource, params, scalar_type::add, type.value(), id0, id1);

    REQUIRE(s->params().size() == 1);
    auto new_id = std::get<core::parameter_id_t>(s->params()[0]);
    REQUIRE(new_id != id0);
    REQUIRE(params->parameter(new_id).type() == type.value());
    REQUIRE(params->parameter(new_id).get_value<int64_t>(0) == 375);
}

TEST_CASE("optimizer::scalar_fold_decimal_with_different_scales_is_skipped") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto t2 = complex_logical_type::create_decimal(&resource, 10, 2);
    auto t3 = complex_logical_type::create_decimal(&resource, 10, 3);
    REQUIRE_FALSE(t2.has_error());
    REQUIRE_FALSE(t3.has_error());
    auto id0 = params->add_parameter(vec::make_decimal(&resource, t2.value(), 150), vec::parameter_kind::literal);
    auto id1 = params->add_parameter(vec::make_decimal(&resource, t3.value(), 1500), vec::parameter_kind::literal);

    auto s = fold_scalar_pair(&resource, params, scalar_type::multiply, t2.value(), id0, id1);

    REQUIRE(s->params().size() == 2);
    REQUIRE(params->parameters().size() == 2);
}

TEST_CASE("optimizer::scalar_fold_min_over_minus_one_is_skipped") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(vec::make_scalar(&resource, std::numeric_limits<int64_t>::min()),
                                     vec::parameter_kind::literal);
    auto id1 = params->add_parameter(vec::make_scalar(&resource, int64_t(-1)), vec::parameter_kind::literal);

    auto s =
        fold_scalar_pair(&resource, params, scalar_type::divide, complex_logical_type{logical_type::BIGINT}, id0, id1);
    REQUIRE(s->params().size() == 2);
    REQUIRE(params->parameters().size() == 2);
}

TEST_CASE("optimizer::scalar_fold_date_plus_interval") {
    namespace date = core::date;
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    using namespace std::chrono;
    const auto jan31 = date::from_sys_days(sys_days{year{2024} / January / 31});
    const auto feb01 = date::from_sys_days(sys_days{year{2024} / February / 1});
    auto id0 = params->add_parameter(vec::make_scalar(&resource, complex_logical_type{logical_type::DATE}, jan31),
                                     vec::parameter_kind::literal);
    auto id1 =
        params->add_parameter(vec::make_scalar(&resource,
                                               complex_logical_type{logical_type::INTERVAL},
                                               date::interval_t{date::microseconds{0}, date::days{1}, date::months{0}}),
                              vec::parameter_kind::literal);

    auto s = fold_scalar_pair(&resource, params, scalar_type::add, complex_logical_type{logical_type::DATE}, id0, id1);

    REQUIRE(s->params().size() == 1);
    auto new_id = std::get<core::parameter_id_t>(s->params()[0]);
    REQUIRE(params->parameter(new_id).get_value<date::date_t>(0).value == feb01.value);
}

TEST_CASE("optimizer::compare_fold_string") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 =
        params->add_parameter(vec::make_scalar(&resource, std::string_view{"abc"}), vec::parameter_kind::literal);
    auto id1 =
        params->add_parameter(vec::make_scalar(&resource, std::string_view{"abd"}), vec::parameter_kind::literal);

    auto lt = make_compare_expression(&resource, compare_type::lt, id0, id1);
    auto eq = make_compare_expression(&resource, compare_type::eq, id0, id1);
    components::planner::optimize(&resource,
                                  make_match_with_expr(&resource, lt),
                                  params.get(),
                                  test_execution_context(),
                                  no_indexes());
    components::planner::optimize(&resource,
                                  make_match_with_expr(&resource, eq),
                                  params.get(),
                                  test_execution_context(),
                                  no_indexes());

    REQUIRE(static_cast<compare_expression_t*>(lt.get())->type() == compare_type::all_true);
    REQUIRE(static_cast<compare_expression_t*>(eq.get())->type() == compare_type::all_false);
}

TEST_CASE("optimizer::compare_of_mismatched_physical_types_is_not_folded") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto id0 = params->add_parameter(vec::make_scalar(&resource, int64_t(3)), vec::parameter_kind::literal);
    auto id1 = params->add_parameter(vec::make_scalar(&resource, double(3.0)), vec::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::eq, id0, id1);
    components::planner::optimize(&resource,
                                  make_match_with_expr(&resource, comp),
                                  params.get(),
                                  test_execution_context(),
                                  no_indexes());

    REQUIRE(static_cast<compare_expression_t*>(comp.get())->type() == compare_type::eq);
}

// A join key under a cast hashes like a bare one; the rest of the optimizer sees through the cast too.
namespace { namespace cast_key {
    components::types::complex_logical_type int_type() {
        return components::types::complex_logical_type(components::types::logical_type::INTEGER);
    }

    expression_ptr widened(std::pmr::memory_resource* r, const key& k) {
        return expression_ptr(make_cast_expression(r,
                                                   param_storage{k},
                                                   bigint_type(),
                                                   test_cast(int_type(), bigint_type()),
                                                   components::casts::cast_kind::cast));
    }

    // CAST(k AS BIGINT) over the left input's column 1
    param_storage widened_k(std::pmr::memory_resource* r) { return param_storage{widened(r, pruned_key(r, "k", 1))}; }

    const key& key_under_cast(const param_storage& operand) {
        REQUIRE(is_expr(operand));
        REQUIRE(as_expr(operand)->group() == expression_group::cast);
        const auto& child = static_cast<const cast_expression_t*>(as_expr(operand).get())->child();
        REQUIRE(is_key(child));
        return as_key(child);
    }

    // [a BIGINT, k INTEGER] x [b BIGINT, k2 BIGINT]
    node_ptr join_over(std::pmr::memory_resource* r, join_type type, const expression_ptr& on) {
        auto join = make_node_join(r, type);
        auto left = join_scan(r, {"a", "k"});
        std::pmr::vector<components::types::complex_logical_type> types(left->output_types().begin(),
                                                                        left->output_types().end(),
                                                                        r);
        types[1] = components::types::complex_logical_type(components::types::logical_type::INTEGER, "k");
        left->set_output_types(std::move(types));
        join->append_child(left);
        join->append_child(join_scan(r, {"b", "k2"}));
        join->append_expression(on);
        return join;
    }
}} // namespace ::cast_key

TEST_CASE("optimizer::hash_join::cast_key_operand_is_hashed") {
    auto resource = core::pmr::otterbrix_resource();
    for (auto type : {join_type::inner, join_type::left, join_type::right, join_type::full}) {
        auto join = cast_key::join_over(&resource,
                                        type,
                                        make_compare_expression(&resource,
                                                                compare_type::eq,
                                                                cast_key::widened_k(&resource),
                                                                pruned_key(&resource, "k2", 3)));
        auto out = components::planner::optimizer::rewrite_hash_joins(&resource, join, nullptr);
        REQUIRE(out == join);
        CHECK(static_cast<node_join_t*>(join.get())->algo() == node_join_t::join_algo::hash);
    }
}

TEST_CASE("optimizer::hash_join::on_is_normalised_left_operand_first") {
    auto resource = core::pmr::otterbrix_resource();
    auto join = cast_key::join_over(&resource,
                                    join_type::inner,
                                    make_compare_expression(&resource,
                                                            compare_type::eq,
                                                            pruned_key(&resource, "k2", 3),
                                                            cast_key::widened_k(&resource)));
    components::planner::optimizer::rewrite_hash_joins(&resource, join, nullptr);
    REQUIRE(static_cast<node_join_t*>(join.get())->algo() == node_join_t::join_algo::hash);
    auto* on = static_cast<compare_expression_t*>(join->expressions()[0].get());
    CHECK(cast_key::key_under_cast(on->left()).path()[0] == 1);
    REQUIRE(is_key(on->right()));
    CHECK(as_key(on->right()).path()[0] == 3);
}

TEST_CASE("optimizer::hash_join::keys_from_one_side_stay_nested") {
    auto resource = core::pmr::otterbrix_resource();
    auto join = cast_key::join_over(&resource,
                                    join_type::inner,
                                    make_compare_expression(&resource,
                                                            compare_type::eq,
                                                            cast_key::widened_k(&resource),
                                                            pruned_key(&resource, "a", 0)));
    components::planner::optimizer::rewrite_hash_joins(&resource, join, nullptr);
    CHECK(static_cast<node_join_t*>(join.get())->algo() == node_join_t::join_algo::nested);
}

TEST_CASE("optimizer::promote_cross_join::comma_join_on_narrow_key_becomes_inner_hash") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto lt_param = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                          components::vector::parameter_kind::literal);

    auto make_scan = [&](std::initializer_list<std::pair<const char*, components::types::logical_type>> cols) {
        std::pmr::vector<components::types::complex_logical_type> types(&resource);
        for (const auto& [name, type] : cols) {
            types.emplace_back(type, name);
        }
        auto chunk = gen_data_chunk(/*size=*/1, /*start=*/0, types, &resource);
        return make_node_raw_data(&resource, std::move(chunk));
    };
    auto scan_a =
        make_scan({{"ak", components::types::logical_type::INTEGER}, {"ap", components::types::logical_type::BIGINT}});
    auto scan_b = make_scan({{"bk", components::types::logical_type::BIGINT}});

    auto join = make_node_join(&resource, join_type::cross);
    join->append_child(scan_a);
    join->append_child(scan_b);
    join->append_expression(make_compare_expression(&resource, compare_type::all_true));

    auto eq = make_compare_expression(&resource, compare_type::eq, key(&resource, "ak"), key(&resource, "bk"));
    auto lt = make_compare_expression(&resource, compare_type::lt, key(&resource, "ap"), lt_param);
    auto where = make_compare_union_expression(&resource, compare_type::union_and);
    where->append_child(eq);
    where->append_child(lt);

    auto outer = make_node_aggregate(&resource,
                                     qualified_name_t{core::schema_t{database_name}, core::relname_t{collection_name}});
    outer->append_child(join);
    outer->append_child(
        make_node_match(&resource,
                        qualified_name_t{core::schema_t{database_name}, core::relname_t{collection_name}},
                        where));
    auto sum_expr = make_aggregate_expression(&resource, "sum", key(&resource, "sum_ap"));
    sum_expr->append_param(key(&resource, "ap"));
    std::vector<expression_ptr> group_exprs;
    group_exprs.emplace_back(expression_ptr(sum_expr));
    outer->append_child(make_node_group(&resource, group_exprs));

    auto validated =
        services::dispatcher::validate_schema(test_validation_context(&resource), outer.get(), params->parameters());
    REQUIRE_FALSE(validated.has_error());

    node_ptr out = components::planner::optimizer::promote_cross_joins(&resource, outer);
    out = components::planner::optimizer::rewrite_hash_joins(&resource, out, nullptr);

    REQUIRE(out == outer);
    auto* agg = static_cast<node_aggregate_t*>(out.get());
    REQUIRE(agg->children().size() == 3);
    REQUIRE(agg->children()[0]->type() == node_type::join_t);
    auto* jn = static_cast<node_join_t*>(agg->children()[0].get());
    REQUIRE(jn->type() == join_type::inner);
    REQUIRE(jn->algo() == node_join_t::join_algo::hash);

    REQUIRE(jn->expressions().size() == 1);
    auto* on = static_cast<compare_expression_t*>(jn->expressions()[0].get());
    REQUIRE(on->type() == compare_type::eq);
    const auto& lk = cast_key::key_under_cast(on->left());
    REQUIRE(lk.path().size() == 1);
    CHECK(lk.path()[0] == 0);
    REQUIRE(is_key(on->right()));
    const auto& rk = as_key(on->right());
    REQUIRE(rk.path().size() == 1);
    // b's column counts after a's two.
    CHECK(rk.path()[0] == 2);

    REQUIRE(agg->children()[1]->type() == node_type::match_t);
    auto* residual = static_cast<compare_expression_t*>(agg->children()[1]->expressions()[0].get());
    CHECK(residual->type() == compare_type::lt);
}

namespace { namespace one_sided {
    node_ptr scan(std::pmr::memory_resource* r, std::initializer_list<const char*> cols) {
        std::pmr::vector<components::types::complex_logical_type> types(r);
        for (const char* name : cols) {
            types.emplace_back(components::types::logical_type::BIGINT, name);
        }
        auto chunk = gen_data_chunk(/*size=*/1, /*start=*/0, types, r);
        return make_node_raw_data(r, std::move(chunk));
    }

    expression_ptr abs_of(std::pmr::memory_resource* r, param_storage arg) {
        std::pmr::vector<param_storage> args(r);
        args.push_back(std::move(arg));
        return expression_ptr(
            make_function_expression(r, function_qualified_name_t{core::function_name_t{"abs"}}, std::move(args)));
    }

    // SELECT SUM(ap) FROM a(ak, ap), b(bk) WHERE `where`, validated and then promoted; returns the FROM node.
    node_ptr promote(std::pmr::memory_resource* r, const expression_ptr& where) {
        auto params = make_parameter_node(r);
        auto join = make_node_join(r, join_type::cross);
        join->append_child(scan(r, {"ak", "ap"}));
        join->append_child(scan(r, {"bk"}));
        join->append_expression(make_compare_expression(r, compare_type::all_true));
        const qualified_name_t name{core::schema_t{database_name}, core::relname_t{collection_name}};
        auto outer = make_node_aggregate(r, name);
        outer->append_child(join);
        outer->append_child(make_node_match(r, name, where));
        auto sum_expr = make_aggregate_expression(r, "sum", key(r, "sum_ap"));
        sum_expr->append_param(key(r, "ap"));
        std::vector<expression_ptr> group_exprs;
        group_exprs.emplace_back(expression_ptr(sum_expr));
        outer->append_child(make_node_group(r, group_exprs));
        auto validated =
            services::dispatcher::validate_schema(test_validation_context(r), outer.get(), params->parameters());
        REQUIRE_FALSE(validated.has_error());
        node_ptr out = components::planner::optimizer::promote_cross_joins(r, outer);
        REQUIRE(out == outer);
        return outer->children()[0];
    }
}} // namespace ::one_sided

// Any operand that reads one side only is a join key, as in PostgreSQL; its columns keep their merged paths.
TEST_CASE("optimizer::promote_cross_join::function_of_one_side_is_a_join_key") {
    auto resource = core::pmr::otterbrix_resource();
    auto from =
        one_sided::promote(&resource,
                           make_compare_expression(&resource,
                                                   compare_type::eq,
                                                   param_storage{key(&resource, "bk")},
                                                   param_storage{one_sided::abs_of(&resource, key(&resource, "ak"))}));
    REQUIRE(from->type() == node_type::join_t);
    auto* join = static_cast<node_join_t*>(from.get());
    CHECK(join->type() == join_type::inner);
    REQUIRE(join->expressions().size() == 1);
    auto* on = static_cast<compare_expression_t*>(join->expressions()[0].get());
    REQUIRE(is_key(on->left()));
    REQUIRE(as_key(on->left()).path().size() == 1);
    // bk counts after a's two columns.
    CHECK(as_key(on->left()).path()[0] == 2);
    REQUIRE(is_expr(on->right()));
    REQUIRE(as_expr(on->right())->group() == expression_group::function);
    const auto& args = static_cast<function_expression_t*>(as_expr(on->right()).get())->args();
    REQUIRE(args.size() == 1);
    REQUIRE(is_key(args[0]));
    REQUIRE(as_key(args[0]).path().size() == 1);
    CHECK(as_key(args[0]).path()[0] == 0);
}

// An operand reading both sides cannot be evaluated on either input alone.
TEST_CASE("optimizer::promote_cross_join::operand_over_both_sides_is_not_a_join_key") {
    auto resource = core::pmr::otterbrix_resource();
    auto sum = make_scalar_expression(&resource, scalar_type::add);
    sum->append_param(key(&resource, "ak"));
    sum->append_param(key(&resource, "bk"));
    auto from = one_sided::promote(&resource,
                                   make_compare_expression(&resource,
                                                           compare_type::eq,
                                                           param_storage{expression_ptr(sum)},
                                                           param_storage{key(&resource, "ap")}));
    REQUIRE(from->type() == node_type::join_t);
    CHECK(static_cast<node_join_t*>(from.get())->type() == join_type::cross);
}

namespace { namespace cast_key {
    // ON cast(k) = k2 over [a, k] x [b, k2]; the WHERE is in merged coordinates.
    node_ptr filtered_join(std::pmr::memory_resource* r, node_ptr& join, const expression_ptr& where) {
        join = join_over(r,
                         join_type::inner,
                         make_compare_expression(r, compare_type::eq, widened_k(r), pruned_key(r, "k2", 3)));
        auto outer = make_node_aggregate(r, qualified_name_t{pdb(), prel()});
        outer->append_child(join);
        outer->append_child(make_node_match(r, qualified_name_t{pdb(), prel()}, where));
        return outer;
    }

    compare_expression_t* pushed_filter(const node_ptr& join, size_t side) {
        const auto& child = join->children()[side];
        REQUIRE(child->type() == node_type::aggregate_t);
        REQUIRE(child->children().size() == 2);
        REQUIRE(child->children()[1]->type() == node_type::match_t);
        return static_cast<compare_expression_t*>(child->children()[1]->expressions()[0].get());
    }
}} // namespace ::cast_key

TEST_CASE("optimizer::pushdown_filter::transitive_equi_propagation_onto_cast_key") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto p5 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                    components::vector::parameter_kind::literal);
    node_ptr join;
    auto outer = cast_key::filtered_join(
        &resource,
        join,
        make_compare_expression(&resource, compare_type::eq, pruned_key(&resource, "k2", 3), p5));

    node_ptr out = components::planner::optimizer::pushdown_filter(&resource, outer);
    REQUIRE(out == join);

    auto* left = cast_key::pushed_filter(join, 0);
    CHECK(left->type() == compare_type::eq);
    const auto& k = cast_key::key_under_cast(left->left());
    REQUIRE(k.path().size() == 1);
    CHECK(k.path()[0] == 1);
    REQUIRE(is_parameter(left->right()));
    CHECK(as_parameter(left->right()) == p5);

    auto* right = cast_key::pushed_filter(join, 1);
    REQUIRE(is_key(right->left()));
    CHECK(as_key(right->left()).as_string() == "k2");
    CHECK(as_key(right->left()).path()[0] == 1);
}

TEST_CASE("optimizer::pushdown_filter::transitive_equi_propagation_from_cast_key") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto p5 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                    components::vector::parameter_kind::literal);
    node_ptr join;
    auto outer = cast_key::filtered_join(
        &resource,
        join,
        make_compare_expression(&resource,
                                compare_type::gt,
                                param_storage{cast_key::widened(&resource, pruned_key(&resource, "k", 1))},
                                p5));

    node_ptr out = components::planner::optimizer::pushdown_filter(&resource, outer);
    REQUIRE(out == join);

    auto* left = cast_key::pushed_filter(join, 0);
    CHECK(left->type() == compare_type::gt);
    CHECK(cast_key::key_under_cast(left->left()).path()[0] == 1);

    auto* right = cast_key::pushed_filter(join, 1);
    CHECK(right->type() == compare_type::gt);
    REQUIRE(is_key(right->left()));
    CHECK(as_key(right->left()).as_string() == "k2");
    REQUIRE(as_key(right->left()).path().size() == 1);
    CHECK(as_key(right->left()).path()[0] == 1);
    REQUIRE(is_parameter(right->right()));
    CHECK(as_parameter(right->right()) == p5);
}

// k = 5 on the narrow side holds exactly when CAST(k AS BIGINT) = CAST(5 AS BIGINT), so k2 gets that filter.
TEST_CASE("optimizer::pushdown_filter::bare_key_propagates_through_widening_cast_key") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto p5 = params->add_parameter(components::vector::make_scalar(&resource, int32_t(5)),
                                    components::vector::parameter_kind::literal);
    for (auto op : {compare_type::eq, compare_type::lt}) {
        node_ptr join;
        auto outer = cast_key::filtered_join(&resource,
                                             join,
                                             make_compare_expression(&resource, op, pruned_key(&resource, "k", 1), p5));

        node_ptr out = components::planner::optimizer::pushdown_filter(&resource, outer);
        REQUIRE(out == join);
        auto* left = cast_key::pushed_filter(join, 0);
        CHECK(left->type() == op);
        REQUIRE(is_key(left->left()));

        auto* right = cast_key::pushed_filter(join, 1);
        CHECK(right->type() == op);
        REQUIRE(is_key(right->left()));
        CHECK(as_key(right->left()).as_string() == "k2");
        REQUIRE(as_key(right->left()).path().size() == 1);
        CHECK(as_key(right->left()).path()[0] == 1);
        REQUIRE(is_expr(right->right()));
        REQUIRE(as_expr(right->right())->group() == expression_group::cast);
        const auto* widened = static_cast<const cast_expression_t*>(as_expr(right->right()).get());
        CHECK(widened->result_type().type() == components::types::logical_type::BIGINT);
        CHECK(widened->is_inserted());
        REQUIRE(is_parameter(widened->child()));
        CHECK(as_parameter(widened->child()) == p5);
    }
}

// A narrowing cast is not injective, so a filter on the column under it says nothing about the other side.
TEST_CASE("optimizer::pushdown_filter::bare_key_does_not_propagate_through_narrowing_cast_key") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto p5 = params->add_parameter(components::vector::make_scalar(&resource, int64_t(5)),
                                    components::vector::parameter_kind::literal);
    auto join = make_node_join(&resource, join_type::inner);
    join->append_child(join_scan(&resource, {"a", "k"}));
    join->append_child(join_scan(&resource, {"b", "k2"}));
    join->append_expression(make_compare_expression(
        &resource,
        compare_type::eq,
        param_storage{expression_ptr(make_cast_expression(&resource,
                                                          param_storage{pruned_key(&resource, "k", 1)},
                                                          cast_key::int_type(),
                                                          test_cast(bigint_type(), cast_key::int_type()),
                                                          components::casts::cast_kind::cast))},
        pruned_key(&resource, "k2", 3)));
    auto outer = make_node_aggregate(&resource, qualified_name_t{pdb(), prel()});
    outer->append_child(join);
    outer->append_child(
        make_node_match(&resource,
                        qualified_name_t{pdb(), prel()},
                        make_compare_expression(&resource, compare_type::eq, pruned_key(&resource, "k", 1), p5)));
    const node_ptr right = join->children()[1];

    node_ptr out = components::planner::optimizer::pushdown_filter(&resource, outer);
    REQUIRE(out == join);
    CHECK(cast_key::pushed_filter(join, 0)->type() == compare_type::eq);
    CHECK(join->children()[1] == right);
}

// MIN pushed onto the side whose join key is cast(k): the partial groups by k, and the cast follows it.
TEST_CASE("optimizer::eager_aggregation::cast_join_key_is_pushed") {
    auto resource = core::pmr::otterbrix_resource();
    auto* r = &resource;
    auto a = make_node_aggregate(r, qualified_name_t{core::schema_t{"db"}, core::relname_t{"a"}});
    a->set_table_oid(components::catalog::oid_t{100});
    {
        std::pmr::vector<components::types::complex_logical_type> types(r);
        types.emplace_back(components::types::logical_type::BIGINT, "g");
        types.emplace_back(components::types::logical_type::BIGINT, "x");
        types.emplace_back(components::types::logical_type::INTEGER, "k");
        a->set_output_types(std::move(types));
    }
    auto b = eag::leaf(r, "b", components::catalog::oid_t{200}, {"k"});
    auto join = make_node_join(r, join_type::inner);
    join->append_child(a);
    join->append_child(b);
    const param_storage cast_k{cast_key::widened(r, eag::col(r, "k", 2))};
    join->append_expression(make_compare_expression(r, compare_type::eq, cast_k, param_storage{eag::col(r, "k", 3)}));
    components::planner::optimizer::rewrite_hash_joins(r, join, nullptr);
    REQUIRE(static_cast<node_join_t*>(join.get())->algo() == node_join_t::join_algo::hash);

    auto aexpr = make_aggregate_expression(r, "min", key(r, "m"), eag::col(r, "x", 1));
    aexpr->set_mergeable(true);
    aexpr->set_result_type(components::types::complex_logical_type{components::types::logical_type::BIGINT});
    std::vector<expression_ptr> gxs;
    gxs.emplace_back(make_scalar_expression(r, scalar_type::group_field, eag::col(r, "g", 0)));
    gxs.emplace_back(expression_ptr(aexpr));
    auto outer = make_node_aggregate(r, qualified_name_t{});
    outer->append_child(join);
    outer->append_child(make_node_group(r, gxs));

    components::planner::optimizer::eager_aggregation(r, outer);

    auto* partial = eag::pushed_partial(outer);
    REQUIRE(partial != nullptr);
    REQUIRE(partial->expressions().size() == 5);
    auto* second = static_cast<scalar_expression_t*>(partial->expressions()[1].get());
    CHECK(second->type() == scalar_type::group_field);
    REQUIRE(second->key().path().size() == 1);
    CHECK(second->key().path()[0] == 2);

    auto* on = static_cast<compare_expression_t*>(join->expressions()[0].get());
    const auto& k = cast_key::key_under_cast(on->left());
    REQUIRE(k.path().size() == 1);
    CHECK(k.path()[0] == 1);
    CHECK(partial->output_types()[1].type() == components::types::logical_type::INTEGER);
}

// A match takes its mode as UTINYINT (match_mode_of); constant folding leaves any other mode to the graph builder,
// which refuses it, instead of reading a string's bytes as mode bits.
TEST_CASE("optimizer::quantified_match_with_a_non_utinyint_mode_is_not_folded") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto probe = params->add_parameter(components::vector::make_scalar(&resource, std::string_view{"abc"}),
                                       components::vector::parameter_kind::literal);
    std::vector<components::vector::vector_t> elements;
    elements.push_back(components::vector::make_scalar(&resource, std::string_view{"abc"}));
    const components::types::complex_logical_type text{components::types::logical_type::TEXT};
    auto set = params->add_parameter(components::vector::make_list(&resource, text, elements),
                                     components::vector::parameter_kind::literal);
    auto mode = params->add_parameter(components::vector::make_scalar(&resource, std::string_view{"l"}),
                                      components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::any, probe, set);
    comp->set_inner_op(compare_type::regex);
    comp->set_regex_flags(mode);
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    REQUIRE(static_cast<compare_expression_t*>(comp.get())->type() == compare_type::any);
}

TEST_CASE("optimizer::quantified_match_with_a_utinyint_mode_is_folded") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto probe = params->add_parameter(components::vector::make_scalar(&resource, std::string_view{"abc"}),
                                       components::vector::parameter_kind::literal);
    std::vector<components::vector::vector_t> elements;
    elements.push_back(components::vector::make_scalar(&resource, std::string_view{"a_c"}));
    const components::types::complex_logical_type text{components::types::logical_type::TEXT};
    auto set = params->add_parameter(components::vector::make_list(&resource, text, elements),
                                     components::vector::parameter_kind::literal);
    auto mode = params->add_parameter(components::vector::make_scalar(&resource, uint8_t{1}),
                                      components::vector::parameter_kind::literal);

    auto comp = make_compare_expression(&resource, compare_type::any, probe, set);
    comp->set_inner_op(compare_type::regex);
    comp->set_regex_flags(mode);
    auto node = make_match_with_expr(&resource, comp);
    components::planner::optimize(&resource, node, params.get(), test_execution_context(), no_indexes());

    REQUIRE(static_cast<compare_expression_t*>(comp.get())->type() == compare_type::all_true);
}

namespace {
    core::parameter_id_t bigint_literal(components::logical_plan::parameter_node_t* params, int64_t value) {
        return params->add_parameter(components::vector::make_scalar(params->parameters().resource(), value),
                                     components::vector::parameter_kind::literal);
    }

    void fold(std::pmr::memory_resource* resource,
              const node_ptr& node,
              components::logical_plan::parameter_node_t* params) {
        components::planner::optimizer::fold_constants(resource, node, params, test_execution_context());
    }

    compare_type condition_type(const param_storage& condition) {
        REQUIRE(is_expr(condition));
        REQUIRE(as_expr(condition)->group() == expression_group::compare);
        return static_cast<const compare_expression_t*>(as_expr(condition).get())->type();
    }
} // namespace

TEST_CASE("optimizer::fold_constants::projected_computation") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto sum = make_scalar_expression(&resource, scalar_type::add, key(&resource, "five"));
    sum->set_result_type(components::types::complex_logical_type(components::types::logical_type::BIGINT));
    sum->append_param(bigint_literal(params.get(), 2));
    sum->append_param(bigint_literal(params.get(), 3));
    auto group = make_node_group(&resource, std::vector<expression_ptr>{expression_ptr(sum)});

    fold(&resource, group, params.get());

    const auto& folded = group->expressions().front();
    REQUIRE(folded->group() == expression_group::scalar);
    const auto* constant = static_cast<const scalar_expression_t*>(folded.get());
    REQUIRE(constant->type() == scalar_type::constant);
    REQUIRE(constant->key().as_string() == "five");
    REQUIRE(constant->params().size() == 1);
    REQUIRE(params->parameter(as_parameter(constant->params().front())).get_value<int64_t>(0) == 5);
}

TEST_CASE("optimizer::fold_constants::case_arms") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    const auto one = bigint_literal(params.get(), 1);
    const auto first = bigint_literal(params.get(), 10);
    const auto second = bigint_literal(params.get(), 20);
    const auto third = bigint_literal(params.get(), 30);
    const auto fallback = bigint_literal(params.get(), 40);

    auto runtime = make_compare_expression(&resource, compare_type::gt, key(&resource, "x"), one);
    auto mixed = make_scalar_expression(&resource, scalar_type::case_expr, key(&resource, "mixed"));
    mixed->append_param(expression_ptr(runtime));
    mixed->append_param(first);
    mixed->append_param(expression_ptr(make_compare_expression(&resource, compare_type::all_false)));
    mixed->append_param(second);
    mixed->append_param(expression_ptr(make_compare_expression(&resource, compare_type::eq, one, one)));
    mixed->append_param(third);
    mixed->append_param(fallback);

    auto only_else = make_scalar_expression(&resource, scalar_type::case_expr, key(&resource, "only_else"));
    only_else->append_param(expression_ptr(make_compare_expression(&resource, compare_type::all_unknown)));
    only_else->append_param(first);
    only_else->append_param(fallback);

    auto never = make_scalar_expression(&resource, scalar_type::case_expr, key(&resource, "never"));
    never->append_param(expression_ptr(make_compare_expression(&resource, compare_type::all_false)));
    never->append_param(first);
    never->append_param(expression_ptr(make_compare_expression(&resource, compare_type::all_unknown)));
    never->append_param(second);

    auto group = make_node_group(
        &resource,
        std::vector<expression_ptr>{expression_ptr(mixed), expression_ptr(only_else), expression_ptr(never)});

    fold(&resource, group, params.get());

    const auto& mixed_params = mixed->params();
    REQUIRE(mixed_params.size() == 3);
    REQUIRE(condition_type(mixed_params[0]) == compare_type::gt);
    REQUIRE(as_parameter(mixed_params[1]) == first);
    REQUIRE(as_parameter(mixed_params[2]) == third);

    const auto& only_else_params = only_else->params();
    REQUIRE(only_else_params.size() == 2);
    REQUIRE(condition_type(only_else_params[0]) == compare_type::all_true);
    REQUIRE(as_parameter(only_else_params[1]) == fallback);

    const auto& never_params = never->params();
    REQUIRE(never_params.size() == 2);
    REQUIRE(condition_type(never_params[0]) == compare_type::all_false);
    REQUIRE(as_parameter(never_params[1]) == first);
}

TEST_CASE("optimizer::fold_constants::having_condition") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto runtime =
        make_compare_expression(&resource, compare_type::gt, key(&resource, "x"), bigint_literal(params.get(), 1));
    auto both = make_compare_union_expression(&resource, compare_type::union_and);
    both->append_child(runtime);
    both->append_child(make_compare_expression(&resource, compare_type::all_true));
    auto having = make_node_having(&resource, both);

    fold(&resource, having, params.get());

    REQUIRE(having->expressions().front().get() == runtime.get());
}

TEST_CASE("optimizer::fold_constants::update_values") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    auto sum = make_scalar_expression(&resource, scalar_type::add, key(&resource, "x"));
    sum->set_result_type(components::types::complex_logical_type(components::types::logical_type::BIGINT));
    sum->append_param(bigint_literal(params.get(), 2));
    sum->append_param(bigint_literal(params.get(), 3));
    const auto fallback = bigint_literal(params.get(), 7);
    auto choice = make_scalar_expression(&resource, scalar_type::case_expr, key(&resource, "y"));
    choice->append_param(expression_ptr(make_compare_expression(&resource, compare_type::all_false)));
    choice->append_param(bigint_literal(params.get(), 1));
    choice->append_param(fallback);
    std::pmr::vector<expression_ptr> updates(&resource);
    updates.emplace_back(sum);
    updates.emplace_back(choice);
    auto match = make_node_match(&resource,
                                 qualified_name_t{core::schema_t{database_name}, core::relname_t{collection_name}},
                                 make_compare_expression(&resource, compare_type::all_true));
    auto update = make_node_update(&resource, match, make_node_limit(&resource, limit_t::all()), updates);

    fold(&resource, update, params.get());

    const auto& folded = update->updates().front();
    REQUIRE(folded->group() == expression_group::scalar);
    const auto* constant = static_cast<const scalar_expression_t*>(folded.get());
    REQUIRE(constant->type() == scalar_type::constant);
    REQUIRE(constant->key().as_string() == "x");
    REQUIRE(params->parameter(as_parameter(constant->params().front())).get_value<int64_t>(0) == 5);

    const auto& choice_params = choice->params();
    REQUIRE(choice_params.size() == 2);
    REQUIRE(condition_type(choice_params[0]) == compare_type::all_true);
    REQUIRE(as_parameter(choice_params[1]) == fallback);
}

TEST_CASE("optimizer::hash_join::composite_bare_keys_are_hashed_computed_stays_nested") {
    auto resource = core::pmr::otterbrix_resource();
    for (auto type : {join_type::inner, join_type::left}) {
        auto bare_both = make_compare_union_expression(&resource, compare_type::union_and);
        bare_both->append_child(make_compare_expression(&resource,
                                                        compare_type::eq,
                                                        pruned_key(&resource, "a", 0),
                                                        pruned_key(&resource, "b", 2)));
        bare_both->append_child(make_compare_expression(&resource,
                                                        compare_type::eq,
                                                        pruned_key(&resource, "k", 1),
                                                        pruned_key(&resource, "k2", 3)));
        auto join = cast_key::join_over(&resource, type, bare_both);
        components::planner::optimizer::rewrite_hash_joins(&resource, join, nullptr);
        CHECK(static_cast<node_join_t*>(join.get())->algo() == node_join_t::join_algo::hash);

        auto with_computed = make_compare_union_expression(&resource, compare_type::union_and);
        with_computed->append_child(make_compare_expression(&resource,
                                                            compare_type::eq,
                                                            pruned_key(&resource, "a", 0),
                                                            pruned_key(&resource, "b", 2)));
        with_computed->append_child(make_compare_expression(&resource,
                                                            compare_type::eq,
                                                            cast_key::widened_k(&resource),
                                                            pruned_key(&resource, "k2", 3)));
        auto computed_join = cast_key::join_over(&resource, type, with_computed);
        components::planner::optimizer::rewrite_hash_joins(&resource, computed_join, nullptr);
        CHECK(static_cast<node_join_t*>(computed_join.get())->algo() == node_join_t::join_algo::nested);
    }
}

TEST_CASE("optimizer::hash_join::semi_anti_with_safe_residual_is_hashed_expression_stays_nested") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    const auto one = bigint_literal(params.get(), 1);
    for (auto type : {join_type::semi, join_type::anti}) {
        auto safe_on = make_compare_union_expression(&resource, compare_type::union_and);
        safe_on->append_child(make_compare_expression(&resource,
                                                      compare_type::eq,
                                                      pruned_key(&resource, "k", 1),
                                                      pruned_key(&resource, "k2", 3)));
        safe_on->append_child(make_compare_expression(&resource,
                                                      compare_type::ne,
                                                      pruned_key(&resource, "a", 0),
                                                      pruned_key(&resource, "b", 2)));
        auto join = cast_key::join_over(&resource, type, safe_on);
        components::planner::optimizer::rewrite_hash_joins(&resource, join, nullptr);
        CHECK(static_cast<node_join_t*>(join.get())->algo() == node_join_t::join_algo::hash);

        auto sum = make_scalar_expression(&resource, scalar_type::add, key(&resource, "sum"));
        sum->set_result_type(components::types::complex_logical_type(components::types::logical_type::BIGINT));
        sum->append_param(pruned_key(&resource, "a", 0));
        sum->append_param(one);
        auto expr_on = make_compare_union_expression(&resource, compare_type::union_and);
        expr_on->append_child(make_compare_expression(&resource,
                                                      compare_type::eq,
                                                      pruned_key(&resource, "k", 1),
                                                      pruned_key(&resource, "k2", 3)));
        expr_on->append_child(
            make_compare_expression(&resource, compare_type::ne, expression_ptr(sum), pruned_key(&resource, "b", 2)));
        auto expr_join = cast_key::join_over(&resource, type, expr_on);
        components::planner::optimizer::rewrite_hash_joins(&resource, expr_join, nullptr);
        CHECK(static_cast<node_join_t*>(expr_join.get())->algo() == node_join_t::join_algo::nested);
    }
}

TEST_CASE("optimizer::promote_cross_join::common_equality_factored_from_or") {
    auto resource = core::pmr::otterbrix_resource();
    auto params = make_parameter_node(&resource);
    const auto lit1 = bigint_literal(params.get(), 1);
    const auto lit2 = bigint_literal(params.get(), 2);

    auto make_cross_plan = [&](const expression_ptr& filter) {
        auto cross = cast_key::join_over(&resource,
                                         join_type::cross,
                                         make_compare_expression(&resource, compare_type::all_true));
        auto root = make_node_aggregate(&resource, qualified_name_t{});
        root->append_child(cross);
        root->append_child(make_node_match(&resource, qualified_name_t{}, filter));
        return root;
    };

    // (a = b AND k = 1) OR (a = b AND k2 = 2) -> promotes cross join to inner on (a = b).
    auto b1 = make_compare_union_expression(&resource, compare_type::union_and);
    b1->append_child(make_compare_expression(&resource,
                                             compare_type::eq,
                                             pruned_key(&resource, "a", 0),
                                             pruned_key(&resource, "b", 2)));
    b1->append_child(make_compare_expression(&resource, compare_type::eq, pruned_key(&resource, "k", 1), lit1));

    auto b2 = make_compare_union_expression(&resource, compare_type::union_and);
    b2->append_child(make_compare_expression(&resource,
                                             compare_type::eq,
                                             pruned_key(&resource, "a", 0),
                                             pruned_key(&resource, "b", 2)));
    b2->append_child(make_compare_expression(&resource, compare_type::eq, pruned_key(&resource, "k2", 3), lit2));

    auto shared_or = make_compare_union_expression(&resource, compare_type::union_or);
    shared_or->append_child(b1);
    shared_or->append_child(b2);

    auto promoted = components::planner::optimizer::promote_cross_joins(&resource, make_cross_plan(shared_or));
    auto* join = static_cast<node_join_t*>(promoted->children().front().get());
    CHECK(join->type() == join_type::inner);

    // Branch without the shared equality keeps the cross join.
    auto unshared_or = make_compare_union_expression(&resource, compare_type::union_or);
    unshared_or->append_child(b1);
    unshared_or->append_child(
        make_compare_expression(&resource, compare_type::eq, pruned_key(&resource, "k2", 3), lit2));

    auto kept = components::planner::optimizer::promote_cross_joins(&resource, make_cross_plan(unshared_or));
    auto* still_cross = static_cast<node_join_t*>(kept->children().front().get());
    CHECK(still_cross->type() == join_type::cross);
}
