#pragma once

#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/proc_arguments.hpp>
#include <components/catalog/proc_signature.hpp>
#include <components/catalog/system_table_schemas.hpp>
#include <components/compute/function.hpp>
#include <components/context/context.hpp>
#include <core/result_wrapper.hpp>
#include <services/disk/disk_contract.hpp>

#include <cstddef>
#include <cstdint>
#include <memory_resource>
#include <string>
#include <vector>

namespace components::operators {

    // One per kernel signature of the function; a function without one still gets a row, with an empty signature.
    inline std::pmr::vector<catalog::proc_signature_t> proc_signatures(std::pmr::memory_resource* resource,
                                                                       const components::compute::function& function) {
        std::pmr::vector<catalog::proc_signature_t> out{resource};
        for (const auto& signature : function.get_signatures()) {
            out.push_back(catalog::proc_signature_of(function, signature));
        }
        if (out.empty()) {
            out.emplace_back();
        }
        return out;
    }
} // namespace components::operators
