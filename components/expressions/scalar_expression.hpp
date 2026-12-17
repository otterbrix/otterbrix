#pragma once

#include "expression.hpp"
#include "key.hpp"
#include <components/casts/cast_function.hpp>
#include <memory_resource>

namespace components::expressions {

    class scalar_expression_t;
    using scalar_expression_ptr = boost::intrusive_ptr<scalar_expression_t>;

    class scalar_expression_t : public expression_i {
    public:
        scalar_expression_t(const scalar_expression_t&) = delete;
        scalar_expression_t(scalar_expression_t&&) noexcept = default;

        scalar_expression_t(std::pmr::memory_resource* resource, scalar_type type, const key_t& key);

        scalar_type type() const;
        std::pmr::vector<param_storage>& params();
        const std::pmr::vector<param_storage>& params() const;

        void append_param(const param_storage& param);

    private:
        scalar_type type_;
        std::pmr::vector<param_storage> params_;

        hash_t hash_impl() const final;
        std::string to_string_impl() const final;
        bool equal_impl(const expression_i* rhs) const final;
    };

    scalar_expression_ptr
    make_scalar_expression(std::pmr::memory_resource* resource, scalar_type type, const key_t& key);
    scalar_expression_ptr make_scalar_expression(std::pmr::memory_resource* resource, scalar_type type);
    scalar_expression_ptr
    make_scalar_expression(std::pmr::memory_resource* resource, scalar_type type, const key_t& name, const key_t& key);

    // The FILTER of an aggregate call's arguments (its trailing aggregate_filter), or nullptr when it has none.
    const scalar_expression_t* aggregate_filter_of(const std::pmr::vector<param_storage>& args);
    // The arguments the function itself takes: all but the FILTER.
    size_t function_argument_count(const std::pmr::vector<param_storage>& args);

    scalar_type get_scalar_type(const std::string& key);
    bool is_scalar_type(const std::string& key);

} // namespace components::expressions