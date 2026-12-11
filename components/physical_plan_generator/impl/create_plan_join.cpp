#include "create_plan_join.hpp"

#include <cassert>
#include <cstdint>
#include <cstdlib>

#include <components/expressions/clone_expression.hpp>
#include <components/expressions/compare_expression.hpp>
#include <components/expressions/scalar_expression.hpp>
#include <components/logical_plan/effective_table_oid.hpp>
#include <components/logical_plan/node_join.hpp>
#include <components/physical_plan/operators/operator_hash_join.hpp>
#include <components/physical_plan/operators/operator_join.hpp>
#include <components/physical_plan/operators/operator_lateral_join.hpp>
#include <components/physical_plan_generator/create_plan.hpp>
#include <components/planner/optimizer/rules/conjunct_utils.hpp>

#include <utility>

namespace services::planner::impl {
    namespace {
        // has_join marks an unbounded join sub-tree (never tie-broken); has_filter is evidence for the tie-break below.
        // A WHERE (or GROUP BY) a storage took stands as the node_remote_t its table's block reads: it filters as well.
        struct subplan_shape_t {
            bool has_join{false};
            bool has_filter{false};
        };

        void probe_subplan_shape(const components::logical_plan::node_ptr& n,
                                 subplan_shape_t& out,
                                 bool under_block = false) {
            if (!n) {
                return;
            }
            using components::logical_plan::node_type;
            if (n->type() == node_type::join_t) {
                out.has_join = true;
            } else if (n->type() == node_type::match_t || (under_block && n->type() == node_type::remote_t)) {
                out.has_filter = true;
            }
            for (const auto& child : n->children()) {
                probe_subplan_shape(child, out, n->type() == node_type::aggregate_t);
            }
        }

        components::expressions::expression_ptr key_expression(std::pmr::memory_resource* resource,
                                                               const components::expressions::param_storage& operand) {
            using namespace components::expressions;
            if (is_key(operand)) {
                return make_scalar_expression(resource, scalar_type::get_field, as_key(operand));
            }
            return as_expr(operand);
        }

        // hash join reads sides separately
        components::expressions::param_storage on_right_input(std::pmr::memory_resource* resource,
                                                              const components::expressions::param_storage& operand,
                                                              size_t left_width) {
            components::expressions::param_storage local = operand;
            if (components::expressions::is_key(operand)) {
                local = components::expressions::key_t{components::expressions::as_key(operand), resource};
            } else if (components::expressions::is_expr(operand)) {
                local = components::expressions::clone_expression(resource, components::expressions::as_expr(operand));
            }
            struct shift_t {
                size_t left_width;
                void column(components::expressions::key_t& key) { key.path().front() -= left_width; }
                void call(const components::expressions::function_expression_t&) {}
            } shift{left_width};
            components::planner::optimizer::walk_columns(local, shift);
            return local;
        }

        // Returns 0 (left), 1 (right), or SIZE_MAX if the operand is not a single-side key.
        size_t hash_operand_side(components::expressions::param_storage& operand, size_t left_width) {
            return components::planner::optimizer::operand_input(
                operand,
                [left_width](const components::expressions::key_t& key) {
                    if (key.path().size() != 1) {
                        return SIZE_MAX;
                    }
                    return key.path().front() < left_width ? size_t{0} : size_t{1};
                },
                SIZE_MAX);
        }
    } // namespace

    plan_result_t create_plan_join(const context_storage_t& context,
                                   const components::compute::function_registry_t& function_registry,
                                   const components::logical_plan::node_ptr& node,
                                   const components::logical_plan::storage_parameters* params) {
        const auto* join_node = static_cast<const components::logical_plan::node_join_t*>(node.get());
        auto* resource = context.resource;
        auto log = context.log.clone();

        using join_type = components::logical_plan::join_type;
        using join_algo = components::logical_plan::node_join_t::join_algo;

        auto lower_input = [&](const components::logical_plan::node_ptr& input) -> plan_result_t {
            assert(input && "a join has both inputs");
            return create_plan(context, function_registry, input, components::logical_plan::limit_t::all(), params);
        };

        if (join_node->is_lateral()) {
            std::pmr::vector<components::logical_plan::node_join_t::correlation_t> correlations(resource);
            correlations.reserve(join_node->correlations().size());
            for (const auto& correlation : join_node->correlations()) {
                correlations.emplace_back(correlation.first,
                                          components::expressions::key_t{correlation.second, resource});
            }
            components::expressions::expression_ptr on_expression =
                node->expressions().empty() ? nullptr : node->expressions()[0];
            std::pmr::vector<components::types::complex_logical_type> outer_schema(node->resource());
            std::pmr::vector<components::types::complex_logical_type> inner_schema(node->resource());
            outer_schema.assign(node->children().front()->output_types().begin(),
                                node->children().front()->output_types().end());
            inner_schema.assign(node->children().back()->output_types().begin(),
                                node->children().back()->output_types().end());
            auto lateral =
                boost::intrusive_ptr(new components::operators::operator_lateral_join_t(resource,
                                                                                        log.clone(),
                                                                                        join_node->type(),
                                                                                        std::move(correlations),
                                                                                        std::move(on_expression),
                                                                                        std::move(outer_schema),
                                                                                        std::move(inner_schema)));
            VALUE_OR_RETURN(auto outer, lower_input(node->children().front()));
            VALUE_OR_RETURN(auto inner, lower_input(node->children().back()));
            lateral->set_lateral_terms(std::move(outer), std::move(inner));
            return lateral;
        }

        // rewrite_hash_joins already stamped algo()==hash for the detected equi-key (sole source of truth).
        if (join_node->algo() == join_algo::hash) {
            // Moves the smaller table onto the build side for INNER joins with known live counts on
            // both effective (filter-unwrapped) sides; outer joins never swap, and a wrong estimate
            // only ever picks a slower, still-correct plan.
            bool swap_build_side = false;
            if (join_node->type() == join_type::inner) {
                const auto left_eff = components::logical_plan::effective_table_oid(node->children().front());
                const auto right_eff = components::logical_plan::effective_table_oid(node->children().back());
                if (left_eff != components::catalog::INVALID_OID && right_eff != components::catalog::INVALID_OID &&
                    left_eff != right_eff) {
                    const auto left_it = context.row_counts.find(left_eff);
                    const auto right_it = context.row_counts.find(right_eff);
                    if (left_it != context.row_counts.end() && right_it != context.row_counts.end()) {
                        if (left_it->second < right_it->second) {
                            swap_build_side = true;
                        } else if (left_it->second == right_it->second) {
                            // A filtered side is provably <= an unfiltered other at an exact tie; break onto it.
                            subplan_shape_t left_shape;
                            subplan_shape_t right_shape;
                            probe_subplan_shape(node->children().front(), left_shape);
                            probe_subplan_shape(node->children().back(), right_shape);
                            if (!left_shape.has_join && !right_shape.has_join && left_shape.has_filter &&
                                !right_shape.has_filter) {
                                swap_build_side = true;
                            }
                        }
                    }
                }
            }

            // Every straddling eq becomes a hash key; remaining conjuncts form the per-candidate residual.
            const bool one_key_only = join_node->type() == join_type::semi || join_node->type() == join_type::anti;
            const size_t left_width = node->children().front()->output_types().size();
            auto on_conjuncts = components::planner::optimizer::split_conjuncts(resource, node->expressions().front());
            std::pmr::vector<components::expressions::expression_ptr> key_conjuncts(resource);
            std::pmr::vector<components::expressions::expression_ptr> residual_conjuncts(resource);
            for (auto& conjunct : on_conjuncts) {
                bool keyed = false;
                if (conjunct && conjunct->group() == components::expressions::expression_group::compare) {
                    auto* cmp = static_cast<components::expressions::compare_expression_t*>(conjunct.get());
                    const size_t l = hash_operand_side(cmp->left(), left_width);
                    const size_t r = hash_operand_side(cmp->right(), left_width);
                    if (cmp->type() == components::expressions::compare_type::eq && l != SIZE_MAX && r != SIZE_MAX &&
                        l != r) {
                        if (l == 1) {
                            std::swap(cmp->left(), cmp->right());
                        }
                        if (!one_key_only || key_conjuncts.empty()) {
                            key_conjuncts.push_back(conjunct);
                            keyed = true;
                        }
                    }
                }
                if (!keyed) {
                    residual_conjuncts.push_back(conjunct);
                }
            }
            assert(!key_conjuncts.empty() && "a hash join always has its equi-key conjunct");
            // rewrite_hash_joins put the left side's operand first in each key; after a swap the probe
            // is the logical-right table, so the right operand is the probe key.
            std::pmr::vector<components::expressions::expression_ptr> probe_keys(resource);
            std::pmr::vector<components::expressions::expression_ptr> build_keys(resource);
            probe_keys.reserve(key_conjuncts.size());
            build_keys.reserve(key_conjuncts.size());
            for (const auto& key : key_conjuncts) {
                const auto* on = static_cast<const components::expressions::compare_expression_t*>(key.get());
                const auto right_operand = on_right_input(resource, on->right(), left_width);
                probe_keys.push_back(key_expression(resource, swap_build_side ? right_operand : on->left()));
                build_keys.push_back(key_expression(resource, swap_build_side ? on->left() : right_operand));
            }
            auto residual = components::planner::optimizer::rebuild_conjunction(resource, residual_conjuncts);
            components::operators::operator_ptr hash_join =
                boost::intrusive_ptr(new components::operators::operator_hash_join_t(resource,
                                                                                     log.clone(),
                                                                                     join_node->type(),
                                                                                     std::move(probe_keys),
                                                                                     std::move(build_keys),
                                                                                     swap_build_side,
                                                                                     join_node->single_match(),
                                                                                     std::move(residual)));
            if (node->children().back()->has_output_types()) {
                static_cast<components::operators::operator_hash_join_t*>(hash_join.get())
                    ->set_build_types(std::pmr::vector<components::types::complex_logical_type>{
                        node->children().back()->output_types().begin(),
                        node->children().back()->output_types().end(),
                        resource});
            }
            // Cross never carries an equi-key.
            switch (join_node->type()) {
                case join_type::left:
                case join_type::right:
                case join_type::inner:
                case join_type::full:
                case join_type::semi:
                case join_type::anti:
                    break;
                case join_type::cross:
                case join_type::invalid:
                    assert(false && "a hash join is never cross or invalid");
                    std::abort();
            }
            const auto& probe_child = swap_build_side ? node->children().back() : node->children().front();
            const auto& build_child = swap_build_side ? node->children().front() : node->children().back();
            VALUE_OR_RETURN(auto hash_left, lower_input(probe_child));
            VALUE_OR_RETURN(auto hash_right, lower_input(build_child));
            hash_join->set_children(std::move(hash_left), std::move(hash_right));
            return hash_join;
        }

        const auto& expression = node->expressions()[0];

        // Equi-join selection happens in rewrite_hash_joins; anything left as plain join_t lands here.
        components::operators::operator_ptr join =
            boost::intrusive_ptr(new components::operators::operator_join_t(resource,
                                                                            std::move(log),
                                                                            join_node->type(),
                                                                            expression,
                                                                            join_node->single_match()));

        switch (join_node->type()) {
            case join_type::left:
            case join_type::right:
            case join_type::cross:
            case join_type::inner:
            case join_type::full:
            case join_type::semi:
            case join_type::anti:
                break;
            case join_type::invalid:
                assert(false && "an invalid join never reaches plan generation");
                std::abort();
        }
        VALUE_OR_RETURN(auto left, lower_input(node->children().front()));
        VALUE_OR_RETURN(auto right, lower_input(node->children().back()));
        join->set_children(std::move(left), std::move(right));
        return join;
    }
} // namespace services::planner::impl
