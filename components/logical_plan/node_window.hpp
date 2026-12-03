#pragma once

#include "node.hpp"

#include <components/expressions/sort_expression.hpp>

namespace components::logical_plan {

    // row_number() over PARTITION BY ... ORDER BY ...: a blocking node whose one child is the
    // base query. It appends one BIGINT column (result_alias()) to the child's rows.
    class node_window_t final : public node_t {
    public:
        explicit node_window_t(std::pmr::memory_resource* resource);

        const std::pmr::vector<expression_ptr>& partition_by() const noexcept { return partition_by_; }
        std::pmr::vector<expression_ptr>& partition_by() noexcept { return partition_by_; }
        void append_partition(expression_ptr expression) {
            expressions_.push_back(expression);
            partition_by_.push_back(std::move(expression));
        }

        const std::pmr::vector<expression_ptr>& order_by() const noexcept { return order_by_; }
        std::pmr::vector<expression_ptr>& order_by() noexcept { return order_by_; }
        void append_order(expression_ptr expression) {
            expressions_.push_back(expression);
            order_by_.push_back(std::move(expression));
        }

    private:
        std::pmr::vector<expression_ptr> partition_by_;
        std::pmr::vector<expression_ptr> order_by_;

        hash_t hash_impl() const override;
        std::string to_string_impl() const override;
    };

    using node_window_ptr = boost::intrusive_ptr<node_window_t>;

    node_window_ptr make_node_window(std::pmr::memory_resource* resource);

} // namespace components::logical_plan
