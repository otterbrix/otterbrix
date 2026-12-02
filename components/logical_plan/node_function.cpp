#include "node_function.hpp"

#include <sstream>

namespace components::logical_plan {
    node_function_t::node_function_t(std::pmr::memory_resource* resource, function_qualified_name_t&& name)
        : node_t(resource, node_type::function_t)
        , name_(std::move(name))
        , argument_casts_(resource) {}

    node_function_t::node_function_t(std::pmr::memory_resource* resource,
                                     function_qualified_name_t&& name,
                                     std::pmr::vector<expressions::param_storage>&& args)
        : node_t(resource, node_type::function_t)
        , name_(std::move(name))
        , args_(std::move(args))
        , argument_casts_(resource) {}

    const std::string& node_function_t::name() const noexcept { return name_.function.t; }

    const function_qualified_name_t& node_function_t::full_name() const noexcept { return name_; }

    const std::string& node_function_t::column_name() const noexcept {
        if (!column_name_.empty()) {
            return column_name_;
        }
        return result_alias().empty() ? name() : result_alias();
    }

    const std::pmr::vector<expressions::param_storage>& node_function_t::args() const noexcept { return args_; }

    void node_function_t::add_function_uid(compute::function_uid uid) { function_uid_ = uid; }

    compute::function_uid node_function_t::function_uid() const { return function_uid_; }

    void node_function_t::set_argument_casts(std::pmr::vector<argument_cast_t> argument_casts) {
        argument_casts_ = std::move(argument_casts);
    }

    hash_t node_function_t::hash_impl() const { return 0; }

    std::string node_function_t::to_string_impl() const {
        std::stringstream stream;
        stream << "$function: {";
        stream << "name: {\"" << name_.to_string() << "\"}, ";
        stream << "args: {";
        bool is_first = true;
        for (const auto& arg : args_) {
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
