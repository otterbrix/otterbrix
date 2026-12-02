#include "node_window.hpp"

#include <sstream>

namespace components::logical_plan {

    node_window_t::node_window_t(std::pmr::memory_resource* resource)
        : node_t(resource, node_type::window_t)
        , partition_by_(resource)
        , order_by_(resource) {}

    hash_t node_window_t::hash_impl() const { return 0; }

    std::string node_window_t::to_string_impl() const {
        std::stringstream stream;
        stream << "$window: {partition: [";
        bool first = true;
        for (const auto& expression : partition_by_) {
            if (!first) {
                stream << ", ";
            }
            first = false;
            stream << expression->to_string();
        }
        stream << "], order: [";
        first = true;
        for (const auto& expression : order_by_) {
            if (!first) {
                stream << ", ";
            }
            first = false;
            stream << expression->to_string();
        }
        stream << "], as: " << result_alias_ << "}";
        return stream.str();
    }

    node_window_ptr make_node_window(std::pmr::memory_resource* resource) {
        return {new node_window_t{resource}};
    }

} // namespace components::logical_plan
