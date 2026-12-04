#include "node_function.hpp"

#include <sstream>

namespace components::logical_plan {
    node_function_t::node_function_t(std::pmr::memory_resource* resource, function_qualified_name_t&& name)
        : node_t(resource, node_type::function_t)
        , call_(expressions::make_function_expression(resource, std::move(name))) {}

    node_function_t::node_function_t(std::pmr::memory_resource* resource,
                                     function_qualified_name_t&& name,
                                     std::pmr::vector<expressions::param_storage>&& args)
        : node_t(resource, node_type::function_t)
        , call_(expressions::make_function_expression(resource, std::move(name), std::move(args))) {}

    const std::string& node_function_t::name() const noexcept { return call_->name(); }

    const function_qualified_name_t& node_function_t::full_name() const noexcept { return call_->full_name(); }

    const std::string& node_function_t::column_name() const noexcept {
        if (!column_name_.empty()) {
            return column_name_;
        }
        return result_alias().empty() ? name() : result_alias();
    }

    const std::pmr::vector<expressions::param_storage>& node_function_t::args() const noexcept { return call_->args(); }

    compute::function_uid node_function_t::function_uid() const { return call_->function_uid(); }

    void node_function_t::set_scope(const compute::function_scope_t& scope) noexcept { call_->set_scope(scope); }

    const compute::function_scope_t& node_function_t::scope() const noexcept { return call_->scope(); }

    hash_t node_function_t::hash_impl() const { return 0; }

    std::string node_function_t::to_string_impl() const {
        std::stringstream stream;
        stream << "$function: {";
        stream << "name: {\"" << full_name().to_string() << "\"}, ";
        stream << "args: {";
        bool is_first = true;
        for (const auto& arg : args()) {
            if (is_first) {
                is_first = false;
            } else {
                stream << ", ";
            }
            stream << arg;
        }
        stream << "}}";
        return stream.str();
    }

    node_function_ptr make_node_function(std::pmr::memory_resource* resource, function_qualified_name_t&& name) {
        return {new node_function_t(resource, std::move(name))};
    }

    node_function_ptr make_node_function(std::pmr::memory_resource* resource,
                                         function_qualified_name_t&& name,
                                         std::pmr::vector<expressions::param_storage>&& args) {
        return {new node_function_t(resource, std::move(name), std::move(args))};
    }
} // namespace components::logical_plan
