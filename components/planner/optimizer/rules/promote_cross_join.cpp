#include "promote_cross_join.hpp"

#include "conjunct_utils.hpp"

#include <algorithm>
#include <cassert>
#include <memory_resource>

#include <components/expressions/aggregate_expression.hpp>
#include <components/expressions/cast_expression.hpp>
#include <components/expressions/compare_expression.hpp>
#include <components/expressions/function_expression.hpp>
#include <components/expressions/scalar_expression.hpp>
#include <components/expressions/sort_expression.hpp>
#include <components/logical_plan/node_aggregate.hpp>
#include <components/logical_plan/node_group.hpp>
#include <components/logical_plan/node_join.hpp>
#include <components/logical_plan/node_match.hpp>
#include <components/logical_plan/node_select.hpp>
#include <components/logical_plan/node_sort.hpp>
#include <core/tracy/tracy.hpp>

namespace components::planner::optimizer {
    namespace {
        using namespace components::expressions;
        using namespace components::logical_plan;

        // A conjunct qualifies as a promotable join key iff it is an eq whose two operands each read one
        // input (operand_input) and the two straddle the join boundary: one in the
        // left range [0, left_width), the other in the right range
        // [left_width, left_width + right_width): we classify by the merged-relative path index. Correctness of
        // the range test rests on the validator rejecting ambiguous duplicate names
        // (validate_logical_plan.cpp), so a name resolves to exactly one merged column.
        constexpr size_t no_input = SIZE_MAX;

        // 0 for the left input, 1 for the right one.
        size_t boundary_input(param_storage& operand, size_t left_width, size_t right_width) {
            return operand_input(
                operand,
                [&](const key_t& k) {
                    const size_t root = k.path()[0];
                    return root < left_width ? 0 : root < left_width + right_width ? 1 : no_input;
                },
                no_input);
        }

        bool is_boundary_equi(const expression_ptr& expr, size_t left_width, size_t right_width) {
            if (!expr || expr->group() != expression_group::compare) {
                return false;
            }
            auto* cmp = static_cast<compare_expression_t*>(expr.get());
            if (cmp->type() != compare_type::eq) {
                return false;
            }
            const size_t l = boundary_input(cmp->left(), left_width, right_width);
            const size_t r = boundary_input(cmp->right(), left_width, right_width);
            return l != no_input && r != no_input && l != r;
        }

        // Factor a boundary equality common to every branch of a top-level OR: (E AND A) OR (E AND B) => E AND (A OR B).
        bool same_key_equality(const expression_ptr& lhs, const expression_ptr& rhs) {
            if (!lhs || !rhs || lhs->group() != expression_group::compare ||
                rhs->group() != expression_group::compare) {
                return false;
            }
            const auto* left = static_cast<const compare_expression_t*>(lhs.get());
            const auto* right = static_cast<const compare_expression_t*>(rhs.get());
            if (left->type() != compare_type::eq || right->type() != compare_type::eq || !is_key(left->left()) ||
                !is_key(left->right()) || !is_key(right->left()) || !is_key(right->right())) {
                return false;
            }
            const auto& ll = as_key(left->left());
            const auto& lr = as_key(left->right());
            const auto& rl = as_key(right->left());
            const auto& rr = as_key(right->right());
            return (ll == rl && lr == rr) || (ll == rr && lr == rl);
        }

        void append_factored_conjuncts(std::pmr::memory_resource* resource,
                                       const expression_ptr& expr,
                                       size_t left_width,
                                       size_t right_width,
                                       std::pmr::vector<expression_ptr>& out) {
            if (!expr || expr->group() != expression_group::compare) {
                out.push_back(expr);
                return;
            }
            auto* cmp = static_cast<compare_expression_t*>(expr.get());
            if (cmp->type() != compare_type::union_or || cmp->children().size() < 2) {
                out.push_back(expr);
                return;
            }
            std::pmr::vector<std::pmr::vector<expression_ptr>> branches{resource};
            for (const auto& branch : cmp->children()) {
                branches.push_back(split_conjuncts(resource, branch));
            }
            std::pmr::vector<expression_ptr> shared{resource};
            for (const auto& candidate : branches.front()) {
                if (!is_boundary_equi(candidate, left_width, right_width)) {
                    continue;
                }
                bool in_all = true;
                for (size_t i = 1; i < branches.size() && in_all; ++i) {
                    in_all = std::any_of(branches[i].begin(), branches[i].end(), [&candidate](const expression_ptr& c) {
                        return same_key_equality(candidate, c);
                    });
                }
                const bool seen =
                    in_all && std::any_of(shared.begin(), shared.end(), [&candidate](const expression_ptr& s) {
                        return same_key_equality(s, candidate);
                    });
                if (in_all && !seen) {
                    shared.push_back(candidate);
                }
            }
            if (shared.empty()) {
                out.push_back(expr);
                return;
            }
            std::pmr::vector<expression_ptr> residual{resource};
            bool a_branch_is_true = false;
            for (auto& branch : branches) {
                std::pmr::vector<expression_ptr> rest{resource};
                for (auto& c : branch) {
                    const bool raised = std::any_of(shared.begin(), shared.end(), [&c](const expression_ptr& s) {
                        return same_key_equality(s, c);
                    });
                    if (!raised) {
                        rest.push_back(c);
                    }
                }
                if (rest.empty()) {
                    // E OR (E AND A) is E: the emptied branch is TRUE, so the whole disjunction is too.
                    a_branch_is_true = true;
                    break;
                }
                residual.push_back(rebuild_conjunction(resource, rest));
            }
            for (auto& e : shared) {
                out.push_back(e);
            }
            if (!a_branch_is_true) {
                if (residual.size() == 1) {
                    out.push_back(residual.front());
                } else {
                    auto disjunction = make_compare_union_expression(resource, compare_type::union_or);
                    for (auto& r : residual) {
                        disjunction->append_child(r);
                    }
                    out.push_back(disjunction);
                }
            }
        }

        // Promote every CROSS join in a (left-deep / bushy) join subtree to an INNER
        // join, claiming one straddling equi conjunct per join. `conjuncts` are in the
        // OUTER-merged coordinate space (paths stamped by the validator against the
        // whole join's merged schema). For any single join, the left child spans the
        // merged prefix [0, left_width) and the right child [left_width, left_width+right_width)
        // contiguously — exactly how the join's ON counts its inputs. That
        // holds recursively (a nested join's own merged schema is exactly this join's
        // left-child prefix), so each nested join classifies its two keys against ITS OWN
        // children widths — not the outer schema.
        //
        // Widths are read from the ORIGINAL stamped children BEFORE promoting them: a
        // promoted inner join is a fresh node with no output_types(), but it shares the
        // cross join's schema, so the captured widths stay valid.
        //
        // Returns the (possibly new) subtree root. A leaf / non-join subtree, an
        // unstamped or non-cross join, or a join with no straddling equi is returned
        // unchanged (kept as-is), never throwing — optimizer rules have no error channel.
        // Each claimed conjunct is flagged so a later join cannot re-claim
        // it and so the caller can keep the unclaimed ones as the residual match.
        node_ptr promote_join_subtree(std::pmr::memory_resource* resource,
                                      node_ptr node,
                                      const std::pmr::vector<expression_ptr>& conjuncts,
                                      std::pmr::vector<char>& claimed,
                                      bool& any_claimed) {
            if (!node || node->type() != node_type::join_t) {
                return node; // leaf scan / non-join subtree
            }
            auto* join = static_cast<node_join_t*>(node.get());
            if (join->children().size() < 2) {
                return node;
            }

            // Capture this join's boundary from the intact stamped children first.
            const bool classifiable = join->type() == join_type::cross && join->children()[0]->has_output_types() &&
                                      join->children()[1]->has_output_types();
            const size_t left_width = classifiable ? join->children()[0]->output_types().size() : 0;
            const size_t right_width = classifiable ? join->children()[1]->output_types().size() : 0;

            // Recurse into children first — nested cross joins live in child[0] (left-deep).
            auto new_left = promote_join_subtree(resource, join->children()[0], conjuncts, claimed, any_claimed);
            auto new_right = promote_join_subtree(resource, join->children()[1], conjuncts, claimed, any_claimed);

            auto splice_children = [&]() {
                if (new_left != join->children()[0]) {
                    join->children()[0] = new_left;
                }
                if (new_right != join->children()[1]) {
                    join->children()[1] = new_right;
                }
            };

            if (!classifiable || left_width == 0 || right_width == 0) {
                splice_children(); // carry promoted children, but leave THIS join as-is
                return node;
            }

            std::pmr::vector<size_t> boundary{resource};
            size_t bare_count = 0;
            for (size_t i = 0; i < conjuncts.size(); ++i) {
                if (!claimed[i] && is_boundary_equi(conjuncts[i], left_width, right_width)) {
                    boundary.push_back(i);
                    const auto* cmp = static_cast<const compare_expression_t*>(conjuncts[i].get());
                    if (is_key(cmp->left()) && is_key(cmp->right())) {
                        ++bare_count;
                    }
                }
            }
            if (boundary.empty()) {
                splice_children(); // no key for this join -> keep it cross
                return node;
            }
            // Claim all bare boundary equalities into a composite ON; otherwise claim one equality.
            const bool composite = bare_count >= 2;
            expression_ptr on;
            if (composite) {
                std::pmr::vector<expression_ptr> keys{resource};
                for (const size_t i : boundary) {
                    const auto* cmp = static_cast<const compare_expression_t*>(conjuncts[i].get());
                    if (is_key(cmp->left()) && is_key(cmp->right())) {
                        claimed[i] = 1;
                        keys.push_back(conjuncts[i]);
                    }
                }
                on = rebuild_conjunction(resource, keys);
            } else {
                size_t picked_index = boundary.front();
                for (const size_t i : boundary) {
                    const auto* cmp = static_cast<const compare_expression_t*>(conjuncts[i].get());
                    if (is_key(cmp->left()) && is_key(cmp->right())) {
                        picked_index = i;
                        break;
                    }
                }
                claimed[picked_index] = 1;
                on = conjuncts[picked_index];
            }
            any_claimed = true;

            // The conjunct already counts THIS join's left child at [0, left_width)
            // and its right child after it
            auto picked = on;

            // Immutable join_type -> a fresh inner join. oid flows from the moved scan
            // children. Hash selection stays in rewrite_hash_joins (runs
            // after). Use the PROMOTED children so a nested inner join is carried up.
            auto inner = make_node_join(resource, join_type::inner);
            inner->append_child(new_left);
            inner->append_child(new_right);
            inner->append_expression(picked);
            // Stamp the promoted join's own output schema = left ++ right output_types in
            // logical [left, right] order. The validator stamps a cross join, but a fresh
            // make_node_join is unstamped; every consumer then reads a reliable left_width
            // from children()[i]->output_types() — a PARENT promoted join (nested left-deep)
            // and pushdown_filter, which re-localizes a pushed right-side conjunct by that
            // left_width. The promoted children preserve their pre-promotion widths, so this
            // equals the width of the cross join it replaces. Built on `resource`.
            std::pmr::vector<components::types::complex_logical_type> merged{resource};
            merged.reserve(new_left->output_types().size() + new_right->output_types().size());
            for (const auto& t : new_left->output_types()) {
                merged.push_back(t);
            }
            for (const auto& t : new_right->output_types()) {
                merged.push_back(t);
            }
            inner->set_output_types(std::move(merged));
            return inner;
        }

        // === Star / snowflake pre-normalizer =====================================
        //
        // A fact-LAST comma-join star (`FROM dim0, dim1, .., fact`) lowers to a
        // left-deep CROSS chain whose inner joins hold only DIMENSIONS -> no straddling
        // equi -> the canonical promotion leaves them CROSS -> a dimension cartesian.
        // normalize_star_shape is a pure PRE-NORMALIZER over the ONE canonical path: it
        // Reshapes a CROSS tree into a center-first adjacency chain and remaps consumers; never promotes directly.
        //
        // All read-only work (detect, verify) precedes ALL mutation, so any bail leaves
        // the tree pristine and the canonical path runs exactly as today.

        // Read-only mirror of promote_join_subtree's claiming, on a scratch `claimed`
        // array: returns true iff EVERY cross-join boundary in the subtree claims a
        // straddling equi. That is a chain / fact-threaded shape the canonical path
        // already promotes fully; reordering it would MIS-select the fact
        // (short-circuit -> caller returns the tree unchanged).
        bool simulate_all_boundaries_claim(const node_ptr& node,
                                           const std::pmr::vector<expression_ptr>& conjuncts,
                                           std::pmr::vector<char>& claimed) {
            if (!node || node->type() != node_type::join_t) {
                return true; // leaf: no boundary here
            }
            auto* join = static_cast<node_join_t*>(node.get());
            if (join->children().size() < 2) {
                return true;
            }
            const bool classifiable = join->type() == join_type::cross && join->children()[0]->has_output_types() &&
                                      join->children()[1]->has_output_types();
            const size_t left_width = classifiable ? join->children()[0]->output_types().size() : 0;
            const size_t right_width = classifiable ? join->children()[1]->output_types().size() : 0;

            const bool left_all = simulate_all_boundaries_claim(join->children()[0], conjuncts, claimed);
            const bool right_all = simulate_all_boundaries_claim(join->children()[1], conjuncts, claimed);

            if (!classifiable || left_width == 0 || right_width == 0) {
                // Not a promotable cross boundary (already inner / unstamped): pass the
                // children's verdict through unchanged.
                return left_all && right_all;
            }

            for (size_t i = 0; i < conjuncts.size(); ++i) {
                if (!claimed[i] && is_boundary_equi(conjuncts[i], left_width, right_width)) {
                    claimed[i] = 1;
                    return left_all && right_all; // this boundary claims
                }
            }
            return false; // this cross boundary does NOT claim
        }

        // Collect the left-deep spine leaves in FROM (merged) order. A leaf must be a base
        // table-scan: a childless node carrying output_types (a childless aggregate_t for
        // SSB, or a node_data raw scan in tests). An aggregate_t WITH a child (sub-select /
        // CTE) is NOT a base scan -> bail. Deliberately NOT gated on node_type == data_t:
        // SSB's leaves are aggregate_t, so that gate would reject the very case this fixes.
        // Only a pure left-deep CROSS spine with placeholder all_true ON is reshaped.
        bool collect_spine_leaves(const node_ptr& node, std::pmr::vector<node_ptr>& leaves) {
            if (!node) {
                return false;
            }
            if (node->type() == node_type::join_t) {
                auto* join = static_cast<node_join_t*>(node.get());
                if (join->children().size() != 2 || join->type() != join_type::cross || join->is_lateral()) {
                    return false;
                }
                // The comma-join placeholder ON is a single all_true compare (transform_select.cpp);
                // any other ON would be dropped by the rebuild, so bail to the canonical path instead.
                for (const auto& e : join->expressions()) {
                    if (!e || e->group() != expression_group::compare ||
                        static_cast<compare_expression_t*>(e.get())->type() != compare_type::all_true) {
                        return false;
                    }
                }
                if (!collect_spine_leaves(join->children()[0], leaves)) {
                    return false;
                }
                if (join->children()[1]->type() == node_type::join_t) {
                    return false; // right child is a join -> not a left-deep spine
                }
                return collect_spine_leaves(join->children()[1], leaves);
            }
            if (!node->children().empty()) {
                return false; // sub-select / CTE / non-scan in a leaf position
            }
            if (!node->has_output_types()) {
                return false;
            }
            leaves.push_back(node);
            return true;
        }

        // The walker (per-form OWN-key dispatch). One pass over the
        // aggregate's non-source children, either VERIFY (apply=false: only classify every
        // merged locus, flag `ok=false` on any that is out of range / unresolvable) or
        // APPLY (apply=true: remap each merged locus IN PLACE via P). Every param_storage
        // is read through is_key/as_key/is_expr/as_expr (never raw std::get); every key is
        // remapped in place `k.path()[0] = perm[old]` (never set_path).
        struct key_remapper {
            const std::pmr::vector<size_t>* perm; // size n; perm[old] = new
            size_t n;
            bool has_group;
            bool apply;
            bool ok;

            // Remap the merged column index held in the ROOT of a key path (path()[0]);
            // a nested struct/subfield suffix rides along unchanged.
            void remap_key(key_t& k) {
                if (k.path().empty()) {
                    return; // no merged locus
                }
                const size_t idx = k.path()[0];
                if (idx == SIZE_MAX) {
                    return; // post-aggregate sentinel: not a merged locus
                }
                if (idx >= n) {
                    ok = false; // not classifiable against the merged schema -> verify fails
                    return;
                }
                if (apply) {
                    k.path()[0] = (*perm)[idx];
                }
            }

            void column(key_t& k) { remap_key(k); }
            void call(const function_expression_t&) {}

            void walk_expression(const expression_ptr& expr) { ok = walk_columns(expr, *this) && ok; }

            void walk_params(std::pmr::vector<param_storage>& params) { ok = walk_columns(params, *this) && ok; }

            void walk_match(const node_ptr& match) {
                for (auto& expr : match->expressions()) {
                    walk_expression(expr);
                }
            }

            // A post-aggregate scalar (own path()[0] == SIZE_MAX) reads the group's output, not the
            // merged row. A group coalesce key is unresolved by group Pass 1 -> bail.
            void walk_group(const node_ptr& group) {
                for (auto& expr : group->expressions()) {
                    if (expr && expr->group() == expression_group::scalar) {
                        auto* s = static_cast<scalar_expression_t*>(expr.get());
                        if (s->type() == scalar_type::coalesce) {
                            ok = false;
                            continue;
                        }
                        const bool reads_column =
                            s->type() == scalar_type::get_field || s->type() == scalar_type::group_field;
                        if (!reads_column && !s->key().path().empty() && s->key().path()[0] == SIZE_MAX) {
                            continue;
                        }
                    }
                    walk_expression(expr);
                }
            }

            // A computed ORDER BY scalar's own key encodes ASC/DESC, so only its operands are read.
            void walk_sort_nogroup(const node_ptr& sort) {
                for (auto& expr : sort->expressions()) {
                    if (expr && expr->group() == expression_group::scalar) {
                        walk_params(static_cast<scalar_expression_t*>(expr.get())->params());
                    } else {
                        walk_expression(expr);
                    }
                }
            }

            void walk_select_nogroup(const node_ptr& select) {
                for (auto& expr : select->expressions()) {
                    walk_expression(expr);
                }
            }

            // Dispatch one aggregate child. match_t is walked in both group modes; group_t
            // only with a group; sort_t / select_t only without a group; limit_t and any
            // other sibling carry no merged loci.
            void walk_sibling(const node_ptr& sib) {
                if (!sib) {
                    return;
                }
                switch (sib->type()) {
                    case node_type::match_t:
                        walk_match(sib);
                        break;
                    case node_type::group_t:
                        if (has_group) {
                            walk_group(sib);
                        }
                        break;
                    case node_type::sort_t:
                        if (!has_group) {
                            walk_sort_nogroup(sib);
                        }
                        break;
                    case node_type::select_t:
                        if (!has_group) {
                            walk_select_nogroup(sib);
                        }
                        break;
                    default:
                        break;
                }
            }
        };

        // Reshape a fact-LAST star `source` into a fact-FIRST cross chain and P-remap
        // every frozen consumer (the match, plus the aggregate's other children in
        // `siblings`). Returns the reshaped source, or `source` unchanged on any bail
        // (short-circuit, non-star, leaking projection, or a Phase-A verify failure) so
        // the caller's canonical promotion path runs on a pristine tree.
        // Undirected equality graph over the spine leaves: used to verify that join equalities
        // form a single connected tree and to order leaves by adjacency expansion.
        struct leaf_join_graph_t {
            size_t count;
            std::pmr::vector<char> linked; // upper-triangular adjacency: linked[lo * count + hi]
            std::pmr::vector<size_t> degree;

            leaf_join_graph_t(std::pmr::memory_resource* resource, size_t leaf_count)
                : count(leaf_count)
                , linked(leaf_count * leaf_count, 0, resource)
                , degree(leaf_count, 0, resource) {}

            bool are_linked(size_t a, size_t b) const noexcept {
                const size_t lo = a < b ? a : b;
                const size_t hi = a < b ? b : a;
                return linked[lo * count + hi] != 0;
            }

            void add_edge(size_t a, size_t b) noexcept {
                if (a == b || a >= count || b >= count) {
                    return;
                }
                const size_t lo = a < b ? a : b;
                const size_t hi = a < b ? b : a;
                const size_t idx = lo * count + hi;
                if (!linked[idx]) {
                    linked[idx] = 1;
                    ++degree[lo];
                    ++degree[hi];
                }
            }

            // A reshapable shape is a connected tree (|E| == |V| - 1 and every leaf reachable).
            bool is_connected_tree(std::pmr::memory_resource* resource) const {
                size_t edge_sum = 0;
                for (size_t l = 0; l < count; ++l) {
                    edge_sum += degree[l];
                }
                if (edge_sum / 2 != count - 1) {
                    return false;
                }
                std::pmr::vector<char> visited(count, 0, resource);
                std::pmr::vector<size_t> stack{resource};
                stack.push_back(0);
                visited[0] = 1;
                size_t reached = 0;
                while (!stack.empty()) {
                    const size_t l = stack.back();
                    stack.pop_back();
                    ++reached;
                    for (size_t m = 0; m < count; ++m) {
                        if (m != l && !visited[m] && are_linked(l, m)) {
                            visited[m] = 1;
                            stack.push_back(m);
                        }
                    }
                }
                return reached == count;
            }

            // Pick the max-degree leaf (tie: FROM order); anchor on leaf 0 when descending under LEFT.
            size_t pick_center(bool anchor_first) const noexcept {
                if (anchor_first) {
                    return 0;
                }
                size_t center = 0;
                for (size_t l = 1; l < count; ++l) {
                    if (degree[l] > degree[center]) {
                        center = l;
                    }
                }
                return center;
            }

            // Expand from `center` so every added leaf is adjacent to the already-joined set
            // (preserving a straddling equi at every boundary; ties broken by FROM order).
            std::pmr::vector<size_t> expand_order(std::pmr::memory_resource* resource, size_t center) const {
                std::pmr::vector<size_t> order{resource};
                order.reserve(count);
                std::pmr::vector<char> added(count, 0, resource);
                order.push_back(center);
                added[center] = 1;
                while (order.size() < count) {
                    size_t pick = count;
                    for (size_t l = 0; l < count; ++l) {
                        if (added[l]) {
                            continue;
                        }
                        for (size_t m = 0; m < count; ++m) {
                            if (added[m] && are_linked(l, m)) {
                                pick = l;
                                break;
                            }
                        }
                        if (pick != count) {
                            break;
                        }
                    }
                    if (pick == count) {
                        order.clear();
                        return order;
                    }
                    order.push_back(pick);
                    added[pick] = 1;
                }
                return order;
            }
        };

        node_ptr normalize_star_shape(std::pmr::memory_resource* resource,
                                      node_ptr source,
                                      const node_ptr& match_child,
                                      std::pmr::vector<node_ptr>& siblings) {
            using components::types::complex_logical_type;

            if (!source || source->type() != node_type::join_t) {
                return source;
            }
            if (!match_child || match_child->expressions().empty()) {
                return source;
            }
            auto conjuncts = split_conjuncts(resource, match_child->expressions()[0]);
            if (conjuncts.empty()) {
                return source;
            }

            // When the top node is a LEFT join over a passthrough aggregate wrapping a CROSS spine
            // (e.g. from a decorrelated subquery), descend into the left spine and keep the right tail fixed.
            node_join_t* top_join = nullptr;
            node_ptr spine = source;
            node_aggregate_t* left_agg = nullptr;
            size_t right_width = 0;
            if (static_cast<node_join_t*>(source.get())->type() == join_type::left) {
                auto* lj = static_cast<node_join_t*>(source.get());
                if (!lj->is_lateral() && source->children().size() == 2) {
                    auto* left = source->children().front().get();
                    auto* right = source->children().back().get();
                    // Require a passthrough left wrapper (no distinct/alias/projection) and a stamped right aggregate.
                    bool left_passthrough = left->type() == node_type::aggregate_t && left->children().size() == 1 &&
                                            left->children()[0]->type() == node_type::join_t;
                    if (left_passthrough) {
                        auto* la = static_cast<node_aggregate_t*>(left);
                        left_passthrough = !la->is_distinct() && la->distinct_on_keys().empty() &&
                                           la->result_alias().empty() && la->projected_cols().empty() &&
                                           left->has_output_types() &&
                                           left->output_types().size() == left->children()[0]->output_types().size();
                    }
                    const bool right_independent = right->type() == node_type::aggregate_t &&
                                                   !right->children().empty() && right->has_output_types();
                    if (left_passthrough && right_independent) {
                        top_join = lj;
                        left_agg = static_cast<node_aggregate_t*>(left);
                        spine = left->children()[0];
                        right_width = right->output_types().size();
                    }
                }
            }

            // (1a) short-circuit: if the canonical path already claims every cross
            // boundary, this is a chain / fact-threaded shape -> leave it untouched.
            {
                std::pmr::vector<char> scratch{resource};
                scratch.resize(conjuncts.size(), 0);
                if (simulate_all_boundaries_claim(spine, conjuncts, scratch)) {
                    return source;
                }
            }

            // (1b) Spine leaves + widths/offsets from output_types() (FROM/merged order).
            std::pmr::vector<node_ptr> leaves{resource};
            if (!collect_spine_leaves(spine, leaves)) {
                return source; // non-scan leaf / sub-select
            }
            if (leaves.size() < 3) {
                return source; // fewer than fact + 2 dims is not a star
            }
            std::pmr::vector<size_t> width{resource};
            std::pmr::vector<size_t> offset_old{resource};
            width.reserve(leaves.size());
            offset_old.reserve(leaves.size());
            size_t n = 0;
            for (const auto& lf : leaves) {
                offset_old.push_back(n);
                const size_t w = lf->output_types().size();
                if (w == 0) {
                    return source; // unstamped leaf
                }
                width.push_back(w);
                n += w;
            }

            // An explicit, non-star projection is required: a SELECT * leaks the merged order
            // upward (validate_logical_plan star_expand path). A GROUP node counts as one — a
            // grouped query emits one row per group over exactly its own expression list, which
            // IS the projection, and it therefore carries no node_select at all.
            {
                bool has_projection = false;
                for (size_t i = 1; i < siblings.size(); ++i) {
                    if (!siblings[i] ||
                        (siblings[i]->type() != node_type::select_t && siblings[i]->type() != node_type::group_t)) {
                        continue;
                    }
                    has_projection = true;
                    for (const auto& expr : siblings[i]->expressions()) {
                        if (expr && expr->group() == expression_group::scalar &&
                            static_cast<scalar_expression_t*>(expr.get())->type() == scalar_type::star_expand) {
                            return source;
                        }
                    }
                }
                if (!has_projection) {
                    return source; // SELECT * (no projection node) -> leaks merged order
                }
            }

            // leaf_of(merged_idx) -> owning leaf, or leaves.size() if out of range.
            auto leaf_of = [&](size_t idx) -> size_t {
                for (size_t l = 0; l < leaves.size(); ++l) {
                    if (idx >= offset_old[l] && idx < offset_old[l] + width[l]) {
                        return l;
                    }
                }
                return leaves.size();
            };

            leaf_join_graph_t graph(resource, leaves.size());
            for (const auto& c : conjuncts) {
                if (!c || c->group() != expression_group::compare) {
                    continue;
                }
                auto* cmp = static_cast<compare_expression_t*>(c.get());
                if (cmp->type() != compare_type::eq) {
                    continue;
                }
                const auto leaf_of_column = [&](const key_t& k) { return leaf_of(k.path()[0]); };
                const size_t li = operand_input(cmp->left(), leaf_of_column, leaves.size());
                const size_t lj = operand_input(cmp->right(), leaf_of_column, leaves.size());
                graph.add_edge(li, lj);
            }
            if (!graph.is_connected_tree(resource)) {
                return source;
            }
            const size_t center = graph.pick_center(/*anchor_first=*/top_join != nullptr);
            auto new_order = graph.expand_order(resource, center);
            if (new_order.empty()) {
                return source;
            }
            std::pmr::vector<size_t> offset_new{resource};
            offset_new.resize(leaves.size(), 0);
            {
                size_t acc = 0;
                for (size_t pos = 0; pos < new_order.size(); ++pos) {
                    const size_t l = new_order[pos];
                    offset_new[l] = acc;
                    acc += width[l];
                }
            }
            std::pmr::vector<size_t> perm{resource}; // perm[old_merged] = new_merged
            const size_t spine_width = n;
            perm.resize(n + right_width, 0);
            for (size_t l = 0; l < leaves.size(); ++l) {
                for (size_t local = 0; local < width[l]; ++local) {
                    perm[offset_old[l] + local] = offset_new[l] + local;
                }
            }
            // The right boundary (the decorrelated subquery) columns stay in place (identity).
            for (size_t i = spine_width; i < spine_width + right_width; ++i) {
                perm[i] = i;
            }
            n += right_width;

            bool has_group = false;
            for (size_t i = 1; i < siblings.size(); ++i) {
                if (siblings[i] && siblings[i]->type() == node_type::group_t) {
                    has_group = true;
                    break;
                }
            }

            // (3) Phase-A verify (READ-ONLY): every merged locus classifiable (< n) and no
            // unsupported form. On any failure the tree stays pristine for the canonical path.
            {
                key_remapper verify{&perm, n, has_group, /*apply=*/false, /*ok=*/true};
                for (size_t i = 1; i < siblings.size(); ++i) {
                    verify.walk_sibling(siblings[i]);
                }
                if (top_join) {
                    for (const auto& e : top_join->expressions()) {
                        verify.walk_expression(e);
                    }
                }
                if (!verify.ok) {
                    return source;
                }
            }

            // (4) Commit. Rebuild the CROSS chain fact-first over the ORIGINAL leaf scans
            // (oids flow); stamp each new cross join's output_types = left ++ right
            // BOTTOM-UP so a parent reads its freshly-stamped child's width.
            node_ptr new_source = leaves[new_order[0]];
            for (size_t pos = 1; pos < new_order.size(); ++pos) {
                const node_ptr& dim = leaves[new_order[pos]];
                auto cross = make_node_join(resource, join_type::cross);
                cross->append_child(new_source);
                cross->append_child(dim);
                cross->append_expression(make_compare_expression(resource, compare_type::all_true));
                std::pmr::vector<complex_logical_type> merged{resource};
                merged.reserve(new_source->output_types().size() + dim->output_types().size());
                for (const auto& t : new_source->output_types()) {
                    merged.push_back(t);
                }
                for (const auto& t : dim->output_types()) {
                    merged.push_back(t);
                }
                cross->set_output_types(std::move(merged));
                new_source = cross;
            }

            // Phase-B apply: remap every merged locus in the match + siblings via P. The
            // match keys move merged->new; the canonical promote_join_subtree then re-stamps
            // each claimed equi new->child-local (two in-place mutations of a single-owned key).
            key_remapper commit{&perm, n, has_group, /*apply=*/true, /*ok=*/true};
            for (size_t i = 1; i < siblings.size(); ++i) {
                commit.walk_sibling(siblings[i]);
            }

            if (top_join) {
                // Permute existing wrapper/top-join schemas in place to preserve aliases and types.
                const auto permute_types = [&](const std::pmr::vector<complex_logical_type>& old_types) {
                    std::pmr::vector<complex_logical_type> new_types{resource};
                    new_types.resize(old_types.size());
                    for (size_t i = 0; i < old_types.size(); ++i) {
                        new_types[perm[i]] = old_types[i];
                    }
                    return new_types;
                };
                left_agg->children()[0] = new_source;
                if (left_agg->has_output_types()) {
                    left_agg->set_output_types(permute_types(left_agg->output_types()));
                }
                for (auto& e : top_join->expressions()) {
                    commit.walk_expression(e);
                }
                if (top_join->has_output_types()) {
                    top_join->set_output_types(permute_types(top_join->output_types()));
                }
                return source;
            }

            return new_source;
        }

        node_ptr promote_impl(std::pmr::memory_resource* resource, node_ptr node) {
            if (!node) {
                return node;
            }

            for (size_t i = 0; i < node->children().size(); ++i) {
                auto optimized = promote_impl(resource, node->children()[i]);
                if (optimized != node->children()[i]) {
                    node->children()[i] = optimized;
                }
            }

            if (node->type() != node_type::aggregate_t) {
                return node;
            }
            auto* agg = static_cast<node_aggregate_t*>(node.get());
            // child[0] = data source, child[1..] = pipeline operations.
            if (agg->children().size() < 2) {
                return node;
            }

            node_ptr match_child = nullptr;
            for (size_t i = 1; i < agg->children().size(); ++i) {
                if (agg->children()[i]->type() == node_type::match_t) {
                    match_child = agg->children()[i];
                    break;
                }
            }
            if (!match_child || match_child->expressions().empty()) {
                return node;
            }

            auto source = agg->children()[0];
            if (source->type() != node_type::join_t) {
                return node;
            }

            // Split the WHERE into top-level conjuncts (OUTER-merged coordinates) and
            // promote every cross join in the source subtree — each nested join claims
            // the single conjunct that straddles ITS boundary. The current 2-table case
            // is the depth-1 instance of this (one join, one claimed conjunct).
            auto conjuncts = split_conjuncts(resource, match_child->expressions()[0]);
            if (conjuncts.empty()) {
                return node;
            }

            // Star pre-normalizer: reshape a fact-LAST star into a fact-FIRST
            // cross chain and P-remap frozen consumers so the ONE canonical promotion path
            // below claims every boundary. This mutates `match_child`'s keys (and the other
            // siblings') in place merged->new; since `conjuncts` holds those same shared
            // expressions they are now in NEW coordinates for promote_join_subtree. A
            // non-star / already-claimable shape returns `source` unchanged (no-op).
            source = normalize_star_shape(resource, source, match_child, agg->children());

            // Factor a common boundary equality out of top-level OR so promote_join_subtree can claim it.
            {
                const bool has_disjunction =
                    std::any_of(conjuncts.begin(), conjuncts.end(), [](const expression_ptr& c) {
                        return c && c->group() == expression_group::compare &&
                               static_cast<compare_expression_t*>(c.get())->type() == compare_type::union_or;
                    });
                const auto& left_child = source->children().front();
                const auto& right_child = source->children().back();
                if (has_disjunction && left_child && right_child && left_child->has_output_types() &&
                    right_child->has_output_types()) {
                    std::pmr::vector<expression_ptr> factored{resource};
                    for (const auto& c : conjuncts) {
                        append_factored_conjuncts(resource,
                                                  c,
                                                  left_child->output_types().size(),
                                                  right_child->output_types().size(),
                                                  factored);
                    }
                    conjuncts = std::move(factored);
                }
            }

            std::pmr::vector<char> claimed{resource};
            claimed.resize(conjuncts.size(), 0);
            bool any_claimed = false;
            auto promoted = promote_join_subtree(resource, source, conjuncts, claimed, any_claimed);
            if (!any_claimed) {
                return node; // no qualifying equi anywhere -> leave the subtree untouched
            }

            // Residual = every unclaimed conjunct (incl. extra eqs of a composite key and
            // non-join filters). Never bail — the residual match keeps applying them.
            std::pmr::vector<expression_ptr> residual{resource};
            for (size_t i = 0; i < conjuncts.size(); ++i) {
                if (!claimed[i]) {
                    residual.push_back(conjuncts[i]);
                }
            }
            auto residual_expr = rebuild_conjunction(resource, residual);
            if (residual_expr) {
                match_child->expressions()[0] = residual_expr;
            } else {
                // Nothing left to filter -> drop the residual match. The join sits at
                // index 0, the match at index >= 1, so erasing it does not shift index 0.
                auto& children = agg->children();
                for (size_t i = 0; i < children.size(); ++i) {
                    if (children[i] == match_child) {
                        children.erase(children.begin() + static_cast<std::ptrdiff_t>(i));
                        break;
                    }
                }
            }

            agg->children()[0] = promoted;
            return node;
        }
    } // namespace

    logical_plan::node_ptr promote_cross_joins(std::pmr::memory_resource* resource, logical_plan::node_ptr node) {
        OTB_ZONE_N("optimizer::promote_cross_joins");
        return promote_impl(resource, std::move(node));
    }
} // namespace components::planner::optimizer
