#pragma once

#include "catalog_oids.hpp"
#include "proc_signature.hpp"

#include <components/compute/function.hpp>
#include <components/compute/kernel_signature.hpp>
#include <core/result_wrapper.hpp>

#include <memory_resource>

namespace components::catalog {

    // One pg_proc row's argument types (PostgreSQL 18 proargtypes, provariadic).
    struct proc_arguments_t {
        explicit proc_arguments_t(std::pmr::memory_resource* resource)
            : proargtypes(resource) {}

        std::pmr::vector<oid_t> proargtypes;
        // The element type of the VARIADIC parameter, INVALID_OID when there is none.
        oid_t provariadic{INVALID_OID};

        bool operator==(const proc_arguments_t& other) const {
            return proargtypes == other.proargtypes && provariadic == other.provariadic;
        }
    };

    // The argument lists a kernel signature takes, one per pg_proc row, as PostgreSQL lists overloads:
    //   - a variable with admissible types is each of them; positions naming one variable take one type together;
    //   - an unconstrained variable is a polymorphic pseudo-type: anyelement / anyarray when more than one position
    //     names it (a second such variable anycompatible / anycompatiblearray), "any" / anyarray when one does;
    //   - an argument of any type is "any", one of any enum anyenum;
    //   - a variadic last parameter is the array of its element type ("any" stays "any").
    // Refused for a type pg_type has no row for.
    [[nodiscard]] core::result_wrapper_t<std::pmr::vector<proc_arguments_t>>
    expand_proc_arguments(std::pmr::memory_resource* resource, const compute::kernel_signature_t& signature);

    // The parameters of a kernel signature of `function` a call writes: all but the trailing ones the executor binds.
    [[nodiscard]] compute::kernel_signature_t written_signature(const compute::function& function,
                                                                const compute::kernel_signature_t& signature);

    // The pg_proc identity of a kernel signature of `function`: the count of the parameters a call writes, the matchers
    // of all, the result.
    [[nodiscard]] proc_signature_t proc_signature_of(const compute::function& function,
                                                     const compute::kernel_signature_t& signature);

    // A kernel signature and one of its argument lists: what one pg_proc row of a function holds.
    struct proc_row_t {
        explicit proc_row_t(std::pmr::memory_resource* resource)
            : arguments(resource) {}

        proc_signature_t signature;
        proc_arguments_t arguments;
    };

    // The pg_proc rows of a function: every kernel signature's argument lists, in kernel order. An argument list an
    // earlier kernel already has is the earlier kernel's, as dispatch takes the first kernel that matches. A function
    // without a signature has one row, with none.
    [[nodiscard]] core::result_wrapper_t<std::pmr::vector<proc_row_t>> proc_rows(std::pmr::memory_resource* resource,
                                                                                 const compute::function& function);

    // One pg_proc row as it is written: a built-in's has no prouid (prouid -1).
    struct pg_proc_row_t {
        oid_t oid{INVALID_OID};
        std::string_view name;
        oid_t namespace_oid{INVALID_OID};
        std::int64_t prouid{-1};
        const proc_row_t* row{nullptr};
    };

    // A built-in function's rows.
    struct builtin_proc_t {
        explicit builtin_proc_t(std::pmr::memory_resource* resource)
            : rows(resource) {}

        std::string name;
        std::pmr::vector<proc_row_t> rows;
    };

    // Every built-in function, in registration order.
    [[nodiscard]] core::result_wrapper_t<std::pmr::vector<builtin_proc_t>>
    builtin_procs(std::pmr::memory_resource* resource);

} // namespace components::catalog
