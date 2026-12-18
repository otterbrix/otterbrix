#include "hash_join.hpp"

#include "conjunct_utils.hpp"

#include <cstdint>

#include <components/expressions/compare_expression.hpp>
#include <components/logical_plan/node_aggregate.hpp>
#include <components/logical_plan/node_join.hpp>
#include <components/logical_plan/node_match.hpp>
#include <components/vector/operations/apply_quantified.hpp>
#include <core/regex/like_to_regex.hpp>
#include <core/regex/regex.hpp>
#include <core/tracy/tracy.hpp>

namespace components::planner::optimizer {
    namespace {
        namespace ce = components::expressions;
        namespace lp = components::logical_plan;

        constexpr size_t left_input = 0;
        constexpr size_t right_input = 1;
        constexpr size_t no_input = SIZE_MAX;

        // A multi-element path is a nested-struct field access; those keys stay on the nested-loop join.
        size_t operand_side(ce::param_storage& operand, size_t left_width) {
            return operand_input(
                operand,
                [left_width](const ce::key_t& key) {
                    if (key.path().size() != 1) {
                        return no_input;
                    }
                    return key.path().front() < left_width ? left_input : right_input;
                },
                no_input);
        }

        // A single eq whose operands each read one side, one per side; the left side's operand is moved first.
        bool is_hash_condition(const ce::expression_ptr& expr, size_t left_width) {
            if (!expr || expr->group() != ce::expression_group::compare) {
                return false;
            }
            auto* cmp = static_cast<ce::compare_expression_t*>(expr.get());
            if (cmp->type() != ce::compare_type::eq) {
                return false;
            }
            const size_t l = operand_side(cmp->left(), left_width);
            const size_t r = operand_side(cmp->right(), left_width);
            if (l == no_input || r == no_input || l == r) {
                return false;
            }
            if (l == right_input) {
                ce::param_storage left = std::move(cmp->left());
                cmp->left() = std::move(cmp->right());
                cmp->right() = std::move(left);
            }
            return true;
        }

        // CROSS has no equi-condition; INVALID is rejected during planning. A LATERAL join reads its inner per outer
        // row, so it is never hashed.
        bool is_equi_joinable(const lp::node_join_t& join) {
            using jt = lp::join_type;
            const auto t = join.type();
            return !join.is_lateral() && (t == jt::inner || t == jt::left || t == jt::right || t == jt::full ||
                                          t == jt::semi || t == jt::anti);
        }

        // True when every column in `expr` lies within the merged [left, right] layout.
        bool reads_only_merged(const ce::expression_ptr& expr, size_t width) {
            struct merged_slots {
                size_t width;
                bool ok{true};
                void column(ce::key_t& key) {
                    if (key.path().empty() || key.path().front() >= width) {
                        ok = false;
                    }
                }
                void call(const ce::function_expression_t&) {}
            };
            merged_slots visitor{width};
            walk_columns(expr, visitor);
            return visitor.ok;
        }

        // Only total column/literal comparisons and boolean combinators are safe to evaluate over a whole build chunk.
        bool is_safe_residual(const ce::expression_ptr& expr) {
            using ct = ce::compare_type;
            if (!expr || expr->group() != ce::expression_group::compare) {
                return false;
            }
            const auto* cmp = static_cast<const ce::compare_expression_t*>(expr.get());
            switch (cmp->type()) {
                case ct::union_and:
                case ct::union_or:
                case ct::union_not:
                    for (const auto& child : cmp->children()) {
                        if (!is_safe_residual(child)) {
                            return false;
                        }
                    }
                    return true;
                case ct::eq:
                case ct::ne:
                case ct::gt:
                case ct::lt:
                case ct::gte:
                case ct::lte:
                    return !ce::is_expr(cmp->left()) && !ce::is_expr(cmp->right());
                case ct::is_null:
                case ct::is_not_null:
                    return !ce::is_expr(cmp->left());
                case ct::all_true:
                case ct::all_false:
                case ct::all_unknown:
                    return true;
                default:
                    return false;
            }
        }

        // Semi/anti ON = eq-key AND safe residual: first straddling eq is the hash key, rest is residual.
        void mark_semi_anti_hash(std::pmr::memory_resource* resource, lp::node_join_t* join, size_t left_width) {
            const size_t right_width = join->children().back()->output_types().size();
            if (right_width == 0) {
                return;
            }
            auto conjuncts = split_conjuncts(resource, join->expressions().front());
            if (conjuncts.size() < 2) {
                return;
            }
            ce::expression_ptr key = nullptr;
            for (auto& c : conjuncts) {
                if (!key && is_hash_condition(c, left_width)) {
                    key = c;
                    continue;
                }
                if (!reads_only_merged(c, left_width + right_width) || !is_safe_residual(c)) {
                    return;
                }
            }
            if (key) {
                join->set_algo(lp::node_join_t::join_algo::hash);
            }
        }

        // Total right-only filter (column OP literal, or static LIKE/NOT LIKE glob) safe to push to the build side.
        bool is_right_only_filter(const ce::expression_ptr& expr,
                                  size_t left_width,
                                  const vector::storage_parameters* parameters) {
            if (!expr) {
                return false;
            }
            const auto literal_param = [&](const ce::param_storage& p) -> bool {
                return parameters && ce::is_parameter(p) &&
                       parameters->kind(ce::as_parameter(p)) == vector::parameter_kind::literal;
            };
            if (expr->group() == ce::expression_group::compare) {
                auto* cmp = static_cast<ce::compare_expression_t*>(expr.get());
                switch (cmp->type()) {
                    case ce::compare_type::eq:
                    case ce::compare_type::ne:
                    case ce::compare_type::gt:
                    case ce::compare_type::lt:
                    case ce::compare_type::gte:
                    case ce::compare_type::lte:
                        break;
                    default:
                        return false; // regex / union / any / all are not total
                }
                const bool left_col = ce::is_key(cmp->left()) && operand_side(cmp->left(), left_width) == right_input;
                const bool right_col =
                    ce::is_key(cmp->right()) && operand_side(cmp->right(), left_width) == right_input;
                return (left_col && literal_param(cmp->right())) || (literal_param(cmp->left()) && right_col);
            }
            if (expr->group() == ce::expression_group::function) {
                auto* call = static_cast<ce::function_expression_t*>(expr.get());
                if (call->function_uid() != compute::like_match_uid) {
                    return false;
                }
                auto& args = call->args();
                if (args.size() != 3) {
                    return false;
                }
                if (!ce::is_key(args[0]) || operand_side(args[0], left_width) != right_input) {
                    return false;
                }
                if (!literal_param(args[1]) || !literal_param(args[2])) {
                    return false;
                }
                // Accept only static LIKE/NOT LIKE globs whose compiled regex succeeds (never raw regex).
                const auto pattern_id = ce::as_parameter(args[1]);
                const auto mode_id = ce::as_parameter(args[2]);
                if (parameters->is_null(pattern_id) || parameters->is_null(mode_id)) {
                    return false;
                }
                // The mode is exactly a UTINYINT literal, the pattern a TEXT / STRING_LITERAL literal.
                const auto mode_type = parameters->type(mode_id).type();
                const auto pattern_type = parameters->type(pattern_id).type();
                if (mode_type != components::types::logical_type::UTINYINT) {
                    return false;
                }
                if (pattern_type != components::types::logical_type::TEXT &&
                    pattern_type != components::types::logical_type::STRING_LITERAL) {
                    return false;
                }
                const auto flags = vector::operations::match_flags_of(parameters->at(mode_id).get_value<uint8_t>(0));
                if (!flags.glob) {
                    return false;
                }
                const auto pattern = parameters->at(pattern_id).get_value<std::string_view>(0);
                const std::pmr::string source = core::like_to_regex(parameters->resource(), pattern);
                auto compiled =
                    core::regex_t::compile(parameters->resource(), source, vector::operations::regex_options_of(flags));
                return !compiled.has_error();
            }
            return false;
        }

        // Rebase a conjunct's columns from the merged layout to the right (build) input's local layout.
        struct relocalize_to_build {
            size_t left_width;
            void column(ce::key_t& key) {
                if (!key.path().empty()) {
                    key.path().front() -= left_width;
                }
            }
            void call(const ce::function_expression_t&) {}
        };

        // Push a right-only ON conjunct onto the build side of a LEFT join.
        bool push_right_filter_to_build(std::pmr::memory_resource* resource,
                                        lp::node_join_t* join,
                                        const ce::expression_ptr& conjunct) {
            const size_t left_width = join->children().front()->output_types().size();
            relocalize_to_build visitor{left_width};
            walk_columns(conjunct, visitor);
            auto side = join->children().back();
            if (side->type() == lp::node_type::aggregate_t && side->table_oid() != components::catalog::INVALID_OID &&
                side->children().empty()) {
                auto match = lp::make_node_match(resource, qualified_name_t{}, conjunct);
                match->set_table_oid(side->table_oid());
                match->set_table_metadata(side->table_metadata());
                side->append_child(match);
                return true;
            }
            auto wrapper = lp::make_node_aggregate(resource, qualified_name_t{});
            if (side->has_output_types()) {
                wrapper->set_output_types(
                    std::pmr::vector<components::types::complex_logical_type>{side->output_types().begin(),
                                                                              side->output_types().end(),
                                                                              resource});
            }
            wrapper->append_child(side);
            wrapper->append_child(lp::make_node_match(resource, qualified_name_t{}, conjunct));
            join->children().back() = wrapper;
            return true;
        }

        // Mark LEFT/INNER joins whose ON is a conjunction of 2+ bare straddling equalities as composite hash joins.
        bool mark_multi_key_hash(std::pmr::memory_resource* resource, lp::node_join_t* join, size_t left_width) {
            if (!join->children().back()->has_output_types()) {
                return false;
            }
            auto conjuncts = split_conjuncts(resource, join->expressions().front());
            if (conjuncts.size() < 2) {
                return false;
            }
            for (const auto& c : conjuncts) {
                if (!is_hash_condition(c, left_width)) {
                    return false;
                }
                const auto* cmp = static_cast<const ce::compare_expression_t*>(c.get());
                if (!ce::is_key(cmp->left()) || !ce::is_key(cmp->right())) {
                    return false;
                }
            }
            join->set_algo(lp::node_join_t::join_algo::hash);
            return true;
        }

        // LEFT join with ON = eq-key AND right-only filters: push filters to build side and hash on the eq key.
        void try_rewrite_left_join(std::pmr::memory_resource* resource,
                                   lp::node_join_t* join,
                                   size_t left_width,
                                   const vector::storage_parameters* parameters) {
            if (!join->children().back()->has_output_types() || join->children().back()->output_types().empty()) {
                return;
            }
            auto conjuncts = split_conjuncts(resource, join->expressions().front());
            if (conjuncts.size() < 2) {
                return;
            }
            ce::expression_ptr key = nullptr;
            std::pmr::vector<ce::expression_ptr> pushes{resource};
            for (auto& c : conjuncts) {
                if (!key && is_hash_condition(c, left_width)) {
                    key = c;
                } else if (is_right_only_filter(c, left_width, parameters)) {
                    pushes.push_back(c);
                } else {
                    return; // a non-key, non-right-only conjunct -> keep nested loop
                }
            }
            if (!key || pushes.empty()) {
                return;
            }
            for (auto& p : pushes) {
                push_right_filter_to_build(resource, join, p);
            }
            // The pushed predicates are now build filters; the ON keeps only the eq key.
            join->expressions().front() = key;
            join->set_algo(lp::node_join_t::join_algo::hash);
        }

        lp::node_ptr try_rewrite_join(std::pmr::memory_resource* resource,
                                      const lp::node_ptr& node,
                                      const vector::storage_parameters* parameters) {
            if (node->type() != lp::node_type::join_t) {
                return node;
            }
            auto* join = static_cast<lp::node_join_t*>(node.get());
            if (!is_equi_joinable(*join) || node->expressions().empty() ||
                !node->children().front()->has_output_types()) {
                return node;
            }
            const size_t left_width = node->children().front()->output_types().size();
            if (is_hash_condition(node->expressions().front(), left_width)) {
                join->set_algo(lp::node_join_t::join_algo::hash);
            } else if ((join->type() == lp::join_type::semi || join->type() == lp::join_type::anti) &&
                       node->children().back()->has_output_types()) {
                mark_semi_anti_hash(resource, join, left_width);
            } else if (join->type() == lp::join_type::inner && node->children().back()->has_output_types()) {
                mark_multi_key_hash(resource, join, left_width);
            } else if (join->type() == lp::join_type::left && node->children().back()->has_output_types()) {
                if (!mark_multi_key_hash(resource, join, left_width)) {
                    try_rewrite_left_join(resource, join, left_width, parameters);
                }
            }
            return node;
        }

        lp::node_ptr walk(std::pmr::memory_resource* resource,
                          const lp::node_ptr& node,
                          const vector::storage_parameters* parameters) {
            if (!node) {
                return node;
            }
            for (auto& child : node->children()) {
                child = walk(resource, child, parameters);
            }
            return try_rewrite_join(resource, node, parameters);
        }
    } // namespace

    logical_plan::node_ptr rewrite_hash_joins(std::pmr::memory_resource* resource,
                                              logical_plan::node_ptr root,
                                              const vector::storage_parameters* parameters) {
        OTB_ZONE_N("optimizer::rewrite_hash_joins");
        return walk(resource, root, parameters);
    }
} // namespace components::planner::optimizer
