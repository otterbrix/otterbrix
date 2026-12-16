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
            case logical_type::REGPROCEDURE:
                return 4;
            default:
                assert(false && "group_of takes a reg* type");
                return 0;
        }
    }

    std::size_t reg_name_arguments_t::lists_of(components::types::logical_type reg,
                                               core::parameter_id_t (&lists)[max_lists]) const {
        using components::types::logical_type;
        std::size_t count = 0;
        for (const auto id : groups[group_of(reg)]) {
            lists[count++] = id;
        }
        if (reg == logical_type::REGPROCEDURE) {
            for (const auto id : proc_arguments) {
                lists[count++] = id;
            }
            for (const auto id : groups[group_of(logical_type::REGTYPE)]) {
                lists[count++] = id;
            }
        }
        return count;
    }

} // namespace services::dispatcher::validation
