#include "context.hpp"

#include <cassert>

namespace services::dispatcher::validation {

    std::size_t reg_name_arguments_t::group_of(components::types::logical_type reg) {
        using components::types::logical_type;
        switch (reg) {
            case logical_type::REGCLASS:
                return 0;
            case logical_type::REGTYPE:
                return 1;
            case logical_type::REGNAMESPACE:
                return 2;
            case logical_type::REGROLE:
                return 3;
            case logical_type::REGPROC:
                return 4;
            default:
                assert(false && "group_of takes a reg* type");
                return 0;
        }
    }

} // namespace services::dispatcher::validation
