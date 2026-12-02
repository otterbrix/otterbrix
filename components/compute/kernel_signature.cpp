#include "kernel_signature.hpp"

#include <algorithm>
#include <cassert>

namespace components::compute {

    namespace {

        bool is_null_argument(const types::complex_logical_type& type) noexcept {
            return type.type() == types::logical_type::NA;
        }

        // Plain function, not a closure: same_type_resolver() passes its address + index
        // directly, so there's nothing to erase.
        core::result_wrapper_t<fixed_t> resolve_same_type_at(size_t input_index,
                                                             std::pmr::memory_resource* resource,
                                                             const std::pmr::vector<fixed_t>& in) {
            if (in.size() <= input_index) {
                return core::error_t(core::error_code_t::internal_error,
                                     std::pmr::string{"less inputs than expected", resource});
            }
            return in[input_index];
        }

        bool same_parameter(const parameter_type& lhs, const parameter_type& rhs) {
            if (lhs.is_variable() != rhs.is_variable() || lhs.is_array_of() != rhs.is_array_of() ||
                lhs.converts() != rhs.converts()) {
                return false;
            }
            if (lhs.is_array_of()) {
                return lhs.id() == rhs.id();
            }
            if (lhs.is_variable()) {
                return lhs.id() == rhs.id() && lhs.admissible() == rhs.admissible();
            }
            return lhs.type() == rhs.type();
        }

    } // namespace

    parameter_type parameter_type::exact(types::complex_logical_type type) {
        parameter_type result;
        result.type_ = std::move(type);
        return result;
    }

    parameter_type parameter_type::converted(types::complex_logical_type type) {
        parameter_type result = exact(std::move(type));
        result.converts_ = true;
        return result;
    }

    parameter_type parameter_type::variable(variable_id id, std::pmr::vector<types::complex_logical_type> admissible) {
        // Through the constructor, not by assigning over the default member — see the ctor's
        // note in kernel_signature.hpp (admissible_ defaults to null_memory_resource()).
        return parameter_type{id, std::move(admissible)};
    }

    parameter_type parameter_type::variable(variable_id id) {
        parameter_type result;
        result.is_variable_ = true;
        result.id_ = id;
        return result;
    }

    parameter_type parameter_type::array_of(variable_id id) {
        parameter_type result;
        result.is_array_of_ = true;
        result.id_ = id;
        return result;
    }

    parameter_type::parameter_type(const parameter_type& other, const allocator_type& allocator)
        : is_variable_(other.is_variable_)
        , is_array_of_(other.is_array_of_)
        , converts_(other.converts_)
        , id_(other.id_)
        , type_(other.type_)
        , admissible_(other.admissible_, allocator) {}

    parameter_type::parameter_type(parameter_type&& other, const allocator_type& allocator)
        : is_variable_(other.is_variable_)
        , is_array_of_(other.is_array_of_)
        , converts_(other.converts_)
        , id_(other.id_)
        , type_(std::move(other.type_))
        , admissible_(std::move(other.admissible_), allocator) {}

    bool parameter_type::admits(const types::complex_logical_type& candidate) const {
        // An entry with no extension stands for its whole family
        auto admitted_by = [&candidate](const types::complex_logical_type& entry) {
            return entry.extension() == nullptr ? entry.type() == candidate.type() : entry == candidate;
        };
        if (is_array_of_) {
            return candidate.type() == types::logical_type::LIST || candidate.type() == types::logical_type::ARRAY;
        }
        if (!is_variable_) {
            return type_.type() == types::logical_type::ANY || admitted_by(type_);
        }
        if (admissible_.empty()) {
            return true;
        }
        return std::any_of(admissible_.begin(), admissible_.end(), admitted_by);
    }

    core::result_wrapper_t<fixed_t> type_resolver_fn::operator()(std::pmr::memory_resource* resource,
                                                                 const std::pmr::vector<fixed_t>& input_types) const {
        if (empty()) {
            // Empty resolver is a caller mistake — refuse rather than guess.
            return core::error_t(core::error_code_t::internal_error,
                                 std::pmr::string{"output type resolver is empty", resource});
        }
        if (indexed_ != nullptr) {
            return indexed_(input_index_, resource, input_types);
        }
        return stateless_(resource, input_types);
    }

    output_type output_type::fixed(fixed_t type) {
        output_type out;
        out.kind_ = kind_t::fixed_value;
        out.fixed_value_ = std::move(type);
        return out;
    }

    output_type output_type::same_type_at(size_t input_index) {
        output_type out;
        out.kind_ = kind_t::same_type_at_index;
        out.input_index_ = input_index;
        return out;
    }

    output_type output_type::computed(type_resolver_fn resolver) {
        output_type out;
        out.kind_ = kind_t::custom;
        out.resolver_ = resolver;
        return out;
    }

    core::result_wrapper_t<fixed_t> output_type::resolve(std::pmr::memory_resource* resource,
                                                         const std::pmr::vector<fixed_t>& input_types) const {
        switch (kind_) {
            case kind_t::fixed_value:
                return fixed_value_;
            case kind_t::same_type_at_index:
                return resolve_same_type_at(input_index_, resource, input_types);
            case kind_t::custom:
                break;
        }
        return resolver_(resource, input_types);
    }

    kernel_signature_t::kernel_signature_t(function_type_t function_type,
                                           std::pmr::vector<parameter_type> input_types,
                                           std::pmr::vector<struct output_type> output_types,
                                           bool variadic)
        : function_type(function_type)
        , input_types(std::move(input_types))
        , output_types(std::move(output_types))
        , variadic(variadic) {
        assert((!variadic || !this->input_types.empty()) && "a variadic signature repeats its last parameter");
    }

    kernel_signature_t::kernel_signature_t(const kernel_signature_t& other, const allocator_type& allocator)
        : function_type(other.function_type)
        , input_types(other.input_types, allocator)
        , output_types(other.output_types, allocator)
        , variadic(other.variadic) {}

    kernel_signature_t::kernel_signature_t(kernel_signature_t&& other, const allocator_type& allocator)
        : function_type(other.function_type)
        , input_types(std::move(other.input_types), allocator)
        , output_types(std::move(other.output_types), allocator)
        , variadic(other.variadic) {}

    bool kernel_signature_t::accepts_count(size_t arguments) const noexcept {
        return variadic ? arguments >= input_types.size() : arguments == input_types.size();
    }

    const parameter_type& kernel_signature_t::parameter_at(size_t index) const {
        return variadic ? input_types[std::min(index, input_types.size() - 1)] : input_types[index];
    }

    bool kernel_signature_t::matches_inputs(const std::pmr::vector<types::complex_logical_type>& types) const {
        if (!accepts_count(types.size())) {
            return false;
        }
        const auto element_at = [&](size_t index) -> const types::complex_logical_type& {
            return parameter_at(index).is_array_of() ? types[index].child_type() : types[index];
        };
        for (size_t i = 0; i < types.size(); ++i) {
            if (is_null_argument(types[i])) {
                continue;
            }
            const auto& parameter = parameter_at(i);
            if (!parameter.admits(types[i])) {
                return false;
            }
            if (!parameter.binds_variable()) {
                continue;
            }
            // One variable, one type: every other position naming it must agree.
            for (size_t other = i + 1; other < types.size(); ++other) {
                if (parameter_at(other).binds_variable() && parameter_at(other).id() == parameter.id() &&
                    !is_null_argument(types[other]) && element_at(other) != element_at(i)) {
                    return false;
                }
            }
        }
        return true;
    }

    type_resolver_fn same_type_resolver(size_t input_index) {
        // Index travels as data beside a plain function pointer, not a lambda capture — nothing to erase.
        return type_resolver_fn{&resolve_same_type_at, input_index};
    }

    bool check_signature_conflicts(const kernel_signature_t& lhs, const kernel_signature_t& rhs) {
        if (lhs.variadic != rhs.variadic || lhs.input_types.size() != rhs.input_types.size()) {
            return true;
        }
        for (size_t i = 0; i < lhs.input_types.size(); i++) {
            if (!same_parameter(lhs.input_types[i], rhs.input_types[i])) {
                return true;
            }
        }
        return false;
    }

    bool check_signature_conflicts(const std::vector<kernel_signature_t>& lhs,
                                   const std::vector<kernel_signature_t>& rhs) {
        for (const auto& left : lhs) {
            for (const auto& right : rhs) {
                if (!check_signature_conflicts(left, right)) {
                    return false;
                }
            }
        }
        return true;
    }

} // namespace components::compute