#pragma once

#include "node.hpp"
#include <components/compute/function.hpp>
#include <components/expressions/function_expression.hpp>

namespace components::logical_plan {

    // A table function in FROM. Its call resolves like any other call: validation converts the arguments in the
    // call's own expression tree.
    class node_function_t final : public node_t {
    public:
        explicit node_function_t(std::pmr::memory_resource* resource, function_qualified_name_t&& name);
        explicit node_function_t(std::pmr::memory_resource* resource,
                                 function_qualified_name_t&& name,
                                 std::pmr::vector<expressions::param_storage>&& args);

        const std::string& name() const noexcept;
        const function_qualified_name_t& full_name() const noexcept;
        // The column the call answers in FROM: named by the alias's column list, else by the alias, else by the function
        const std::string& column_name() const noexcept;
        void set_column_name(std::string column_name) { column_name_ = std::move(column_name); }
        const std::pmr::vector<expressions::param_storage>& args() const noexcept;
        compute::function_uid function_uid() const;
        void set_scope(const compute::function_scope_t& scope) noexcept;
        const compute::function_scope_t& scope() const noexcept;
        const expressions::function_expression_ptr& call() const noexcept { return call_; }

    private:
        hash_t hash_impl() const override;
        std::string to_string_impl() const override;

        std::string column_name_;
        expressions::function_expression_ptr call_;
    };

    using node_function_ptr = boost::intrusive_ptr<node_function_t>;

    node_function_ptr make_node_function(std::pmr::memory_resource* resource, function_qualified_name_t&& name);
    node_function_ptr make_node_function(std::pmr::memory_resource* resource,
                                         function_qualified_name_t&& name,
                                         std::pmr::vector<expressions::param_storage>&& args);
} // namespace components::logical_plan
