#pragma once

#include <components/catalog/results/ddl_result.hpp>

#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/proc_signature.hpp>

#include <cstdint>
#include <memory_resource>
#include <string>
#include <vector>

namespace services::disk {

    // Field order: strings → signature → vector → uint64 → oid_t → bool.
    struct resolve_function_result_t {
        std::string name;
        components::catalog::proc_signature_t signature;
        // One row of the signature's argument lists (expand_proc_arguments).
        std::vector<components::catalog::oid_t> proargtypes;
        std::uint64_t prouid{0};
        components::catalog::oid_t oid{components::catalog::INVALID_OID};
        components::catalog::oid_t namespace_oid{components::catalog::INVALID_OID};
        components::catalog::oid_t provariadic{components::catalog::INVALID_OID};
        bool found{false};

        resolve_function_result_t() = default;
        explicit resolve_function_result_t(std::pmr::memory_resource* /*resource*/) {}
    };
    // Layout guard: libstdc++ (string==32) → 152; libc++ (string==24) → 128.
    static_assert(sizeof(resolve_function_result_t) <= 152, "resolve_function_result_t layout regression");

} // namespace services::disk
