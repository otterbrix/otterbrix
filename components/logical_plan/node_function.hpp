#pragma once

#include "node.hpp"
#include <components/casts/cast_function.hpp>
#include <components/compute/function.hpp>

namespace components::logical_plan {
    // What an argument of a call is converted by; `cast` is empty when it already fits
    struct argument_cast_t {
        casts::cast_t cast;
        types::complex_logical_type target;
    };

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
        void add_function_uid(compute::function_uid uid);
        compute::function_uid function_uid() const;
        void set_argument_casts(std::pmr::vector<argument_cast_t> argument_casts);
        // One per argument, set by the validation
        const std::pmr::vector<argument_cast_t>& argument_casts() const noexcept { return argument_casts_; }
        void set_scope(const compute::function_scope_t& scope) noexcept { scope_ = scope; }
        const compute::function_scope_t& scope() const noexcept { return scope_; }

    private:
        hash_t hash_impl() const override;
        std::string to_string_impl() const override;

        function_qualified_name_t name_;
        std::string column_name_;
        std::pmr::vector<expressions::param_storage> args_;
        std::pmr::vector<argument_cast_t> argument_casts_;
        compute::function_uid function_uid_{compute::invalid_function_uid};
        compute::function_scope_t scope_;
    };

    using node_function_ptr = boost::intrusive_ptr<node_function_t>;

    node_function_ptr make_node_function(std::pmr::memory_resource* resource, function_qualified_name_t&& name);
    node_function_ptr make_node_function(std::pmr::memory_resource* resource,
                                         function_qualified_name_t&& name,
                                         std::pmr::vector<expressions::param_storage>&& args);
} // namespace components::logical_plan
