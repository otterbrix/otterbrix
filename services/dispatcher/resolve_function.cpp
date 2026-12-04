#include "resolve_function.hpp"

#include <components/catalog/system_table_schemas.hpp>
#include <components/sql/transformer/utils.hpp>
#include <core/tracy/tracy.hpp>

#include <algorithm>
#include <optional>
#include <utility>

namespace services::dispatcher {
    using components::casts::allowed_in;
    using components::casts::cast_cost;
    using components::casts::cast_registry_t;
    using components::casts::cast_type;
    using components::compute::function_registry_t;
    using components::compute::kernel_signature_t;
    using components::compute::parameter_type;
    using components::types::complex_logical_type;
    using components::types::logical_type;

    namespace {
        bool is_null_argument(const complex_logical_type& type) noexcept { return type.type() == logical_type::NA; }

        struct total_cost_t {
            uint64_t precision_loss{0};
            uint64_t footprint{0};
            uint64_t matched_arguments{0};
            bool variadic{false};

            void add(cast_cost cost) {
                precision_loss += cost.precision_loss;
                footprint += cost.footprint;
            }

            bool operator<(const total_cost_t& other) const {
                if (precision_loss != other.precision_loss) {
                    return precision_loss < other.precision_loss;
                }
                if (footprint != other.footprint) {
                    return footprint < other.footprint;
                }
                if (matched_arguments != other.matched_arguments) {
                    return matched_arguments > other.matched_arguments;
                }
                return !variadic && other.variadic;
            }
            bool operator==(const total_cost_t& other) const {
                return precision_loss == other.precision_loss && footprint == other.footprint &&
                       matched_arguments == other.matched_arguments && variadic == other.variadic;
            }
        };

        struct candidate_t {
            explicit candidate_t(std::pmr::memory_resource* resource)
                : arguments(resource) {}

            std::pmr::vector<resolved_argument_t> arguments;
            complex_logical_type result;
            total_cost_t cost;
        };

        bool is_list_or_array(const complex_logical_type& type) noexcept {
            return type.type() == logical_type::LIST || type.type() == logical_type::ARRAY;
        }

        std::optional<complex_logical_type> unify_variable(const cast_registry_t& cast_registry,
                                                           const kernel_signature_t& signature,
                                                           const std::pmr::vector<complex_logical_type>& arguments,
                                                           parameter_type::variable_id id) {
            std::optional<complex_logical_type> unified;
            bool saw_literal = false;
            for (size_t i = 0; i < arguments.size(); ++i) {
                const auto& parameter = signature.parameter_at(i);
                if (!parameter.binds_variable() || parameter.id() != id || is_null_argument(arguments[i])) {
                    continue;
                }
                if (parameter.is_array_of() && !is_list_or_array(arguments[i])) {
                    return std::nullopt;
                }
                // An array's elements bind the variable; an empty ARRAY[] has no element type to give.
                const auto& element = parameter.is_array_of() ? arguments[i].child_type() : arguments[i];
                if (is_null_argument(element)) {
                    continue;
                }
                // An untyped literal takes the type the other arguments settle on.
                if (element.type() == logical_type::STRING_LITERAL) {
                    saw_literal = true;
                    continue;
                }
                if (!unified.has_value() || *unified == element) {
                    unified = element;
                    continue;
                }
                auto common = cast_registry.find_best_common_type(*unified, element);
                if (!common.has_value()) {
                    return std::nullopt;
                }
                unified = common->type;
            }
            if (!unified.has_value()) {
                return complex_logical_type{saw_literal ? logical_type::TEXT : logical_type::NA};
            }
            return unified;
        }

        bool is_family_entry(const complex_logical_type& type) noexcept {
            if (type.extension() != nullptr) {
                return false;
            }
            switch (type.type()) {
                case logical_type::DECIMAL:
                case logical_type::ENUM:
                case logical_type::STRUCT:
                case logical_type::LIST:
                case logical_type::MAP:
                case logical_type::ARRAY:
                    return true;
                default:
                    return false;
            }
        }

        std::optional<complex_logical_type> materialize_family(const complex_logical_type& family,
                                                               const complex_logical_type& argument) {
            if (family.type() == argument.type()) {
                return argument;
            }
            return std::nullopt;
        }

        std::optional<complex_logical_type> constrain_to_domain(const cast_registry_t& cast_registry,
                                                                const parameter_type& parameter,
                                                                const complex_logical_type& unified) {
            if (parameter.admissible().empty() || is_null_argument(unified) || parameter.admits(unified)) {
                return unified;
            }
            std::optional<complex_logical_type> best;
            std::optional<cast_cost> best_cost;
            for (const auto& entry : parameter.admissible()) {
                auto materialized = is_family_entry(entry) ? materialize_family(entry, unified) : entry;
                if (!materialized.has_value()) {
                    continue;
                }
                const complex_logical_type& candidate = *materialized;
                auto info = cast_registry.lookup(unified, candidate);
                if (!info.has_value() || !allowed_in(info->level, cast_type::implicit)) {
                    continue;
                }
                if (!best_cost.has_value() || info->cost < *best_cost) {
                    best = candidate;
                    best_cost = info->cost;
                }
            }
            return best;
        }

        std::optional<candidate_t> try_signature(std::pmr::memory_resource* resource,
                                                 const cast_registry_t& cast_registry,
                                                 const kernel_signature_t& signature,
                                                 const std::pmr::vector<complex_logical_type>& arguments) {
            if (!signature.accepts_count(arguments.size()) || signature.output_types.empty()) {
                return std::nullopt;
            }

            candidate_t candidate{resource};
            candidate.cost.variadic = signature.variadic;
            candidate.arguments.reserve(arguments.size());
            std::pmr::vector<complex_logical_type> targets(resource);
            targets.reserve(arguments.size());
            std::pmr::vector<std::pair<parameter_type::variable_id, complex_logical_type>> variables(resource);

            for (size_t i = 0; i < arguments.size(); ++i) {
                const auto& parameter = signature.parameter_at(i);
                const auto allowed = parameter.converts() ? cast_type::assignment : cast_type::implicit;
                complex_logical_type target;
                if (!parameter.binds_variable()) {
                    if (parameter.type().type() == logical_type::ANY) {
                        // An untyped literal is text, as PostgreSQL resolves an unknown given to "any".
                        target = arguments[i].type() == logical_type::STRING_LITERAL
                                     ? complex_logical_type{logical_type::TEXT}
                                     : arguments[i];
                    } else if (is_family_entry(parameter.type())) {
                        auto materialized = materialize_family(parameter.type(), arguments[i]);
                        if (!materialized.has_value()) {
                            return std::nullopt;
                        }
                        target = *materialized;
                    } else {
                        target = parameter.type();
                    }
                } else {
                    auto known = std::find_if(variables.begin(), variables.end(), [&](const auto& entry) {
                        return entry.first == parameter.id();
                    });
                    if (known != variables.end()) {
                        target = known->second;
                    } else {
                        auto unified = unify_variable(cast_registry, signature, arguments, parameter.id());
                        if (!unified.has_value()) {
                            return std::nullopt;
                        }
                        auto constrained = constrain_to_domain(cast_registry, parameter, *unified);
                        if (!constrained.has_value()) {
                            return std::nullopt;
                        }
                        target = *constrained;
                        variables.emplace_back(parameter.id(), target);
                    }
                    if (parameter.is_array_of()) {
                        target = complex_logical_type::create_list(target);
                    }
                }

                resolved_argument_t argument;
                argument.target = target;
                if (!is_null_argument(arguments[i]) && arguments[i] == target) {
                    ++candidate.cost.matched_arguments;
                } else if (!is_null_argument(arguments[i])) {
                    auto info = cast_registry.lookup(arguments[i], target);
                    if (!info.has_value() || !allowed_in(info->level, allowed)) {
                        return std::nullopt;
                    }
                    auto cast = cast_registry.resolve(arguments[i], target, allowed);
                    if (!cast.has_value()) {
                        return std::nullopt;
                    }
                    argument.cast = std::move(*cast);
                    if (arguments[i].type() != logical_type::STRING_LITERAL) {
                        candidate.cost.add(info->cost);
                    }
                }
                targets.emplace_back(target);
                candidate.arguments.emplace_back(std::move(argument));
            }

            // The function decides its own return type
            auto result = signature.output_types.front().resolve(resource, targets);
            if (result.has_error()) {
                return std::nullopt;
            }
            candidate.result = std::move(result.value());
            return candidate;
        }

        bool is_string_category(const complex_logical_type& type) noexcept { return type.type() == logical_type::TEXT; }

        // PostgreSQL 18 func_select_candidate (parse_func.c): at each unknown position (an untyped NULL or literal) the
        // string category wins a conflict, and the candidates of another category there drop out. Answers the one
        // left, if one is.
        std::optional<size_t> prefer_string_at_unknown(const std::pmr::vector<complex_logical_type>& arguments,
                                                       const std::pmr::vector<resolved_function_t>& tied) {
            std::pmr::vector<bool> kept(tied.size(), true, tied.get_allocator().resource());
            for (size_t position = 0; position < arguments.size(); ++position) {
                if (!is_null_argument(arguments[position]) &&
                    arguments[position].type() != logical_type::STRING_LITERAL) {
                    continue;
                }
                const bool any_string = std::any_of(tied.begin(), tied.end(), [position](const auto& candidate) {
                    return is_string_category(candidate.arguments[position].target);
                });
                if (!any_string) {
                    continue;
                }
                for (size_t index = 0; index < tied.size(); ++index) {
                    kept[index] = kept[index] && is_string_category(tied[index].arguments[position].target);
                }
            }
            if (std::count(kept.begin(), kept.end(), true) != 1) {
                return std::nullopt;
            }
            return static_cast<size_t>(std::find(kept.begin(), kept.end(), true) - kept.begin());
        }

        std::string describe_arguments(const std::pmr::vector<complex_logical_type>& arguments) {
            std::string out;
            for (size_t i = 0; i < arguments.size(); ++i) {
                if (i > 0) {
                    out += ", ";
                }
                out += std::string(components::catalog::logical_type_to_pg_name(arguments[i].type()));
            }
            return out;
        }
    } // namespace

    core::result_wrapper_t<resolved_function_t>
    resolve_function(std::pmr::memory_resource* resource,
                     const cast_registry_t& cast_registry,
                     const function_registry_t& function_registry,
                     const function_qualified_name_t& name,
                     const std::pmr::vector<complex_logical_type>& arguments,
                     components::compute::function_types_mask allowed_function_types,
                     const components::compute::function_scope_t& scope,
                     std::span<const components::compute::function_pin_t> pins) {
        OTB_ZONE_N("dispatcher::resolve_function");
        const std::string written = name.to_string();

        bool name_exists = false;
        std::optional<components::compute::function_type_t> rejected_kind;
        std::pmr::vector<resolved_function_t> tied(resource);
        std::optional<total_cost_t> best_cost;

        for (const auto uid : function_registry.find_functions(name.function.t)) {
            // A view read reaches the functions its CREATE bound, wherever the reader stands.
            const bool pinned_by_call =
                std::any_of(pins.begin(), pins.end(), [uid](const auto& pin) { return pin.uid == uid; });
            if (!pinned_by_call && !function_registry.reaches(scope, uid)) {
                continue;
            }
            if (components::compute::is_internal(uid) && !pinned_by_call) {
                continue;
            }
            const auto pinned = [&pins, uid](size_t index) {
                return pins.empty() || std::any_of(pins.begin(), pins.end(), [uid, index](const auto& pin) {
                           return pin.uid == uid && pin.signature == index;
                       });
            };
            name_exists = name_exists || pins.empty() || pinned_by_call;
            auto* function = function_registry.get_function(uid);
            if (!function) {
                continue;
            }
            const auto signatures = function->get_signatures();
            for (size_t index = 0; index < signatures.size(); ++index) {
                const auto& signature = signatures[index];
                if (!pinned(index)) {
                    continue;
                }
                if (!components::compute::check_mask(allowed_function_types, signature.function_type)) {
                    if (!rejected_kind.has_value()) {
                        rejected_kind = signature.function_type;
                    }
                    continue;
                }
                auto candidate = try_signature(resource, cast_registry, signature, arguments);
                if (!candidate.has_value()) {
                    continue;
                }
                if (best_cost.has_value() && *best_cost < candidate->cost) {
                    continue;
                }
                resolved_function_t resolved{resource};
                resolved.pin = components::compute::function_pin_t{uid, index};
                resolved.arguments = std::move(candidate->arguments);
                resolved.result = std::move(candidate->result);
                resolved.function_type = signature.function_type;
                resolved.mergeable = function->is_mergeable();
                resolved.volatility = function->volatility();
                if (!best_cost.has_value() || candidate->cost < *best_cost) {
                    tied.clear();
                    best_cost = candidate->cost;
                }
                tied.push_back(std::move(resolved));
            }
        }

        if (!name_exists) {
            return core::error_t(core::error_code_t::unrecognized_function,
                                 std::pmr::string{"unrecognized function '" + written + "'", resource});
        }
        if (tied.empty() && rejected_kind.has_value()) {
            core::error_code_t code = core::error_code_t::wrong_object_type;
            if (*rejected_kind == components::compute::function_type_t::aggregate) {
                code = core::error_code_t::grouping_error;
            } else if (*rejected_kind == components::compute::function_type_t::expand) {
                code = core::error_code_t::unimplemented_yet;
            }
            return core::error_t(
                code,
                std::pmr::string{"function '" + written + "' is not allowed in this part of the statement", resource});
        }
        if (tied.empty()) {
            return core::error_t(
                core::error_code_t::unrecognized_function,
                std::pmr::string{"function '" + written + "' does not accept (" + describe_arguments(arguments) + ")",
                                 resource});
        }
        if (tied.size() == 1) {
            return std::move(tied.front());
        }
        if (auto chosen = prefer_string_at_unknown(arguments, tied); chosen.has_value()) {
            return std::move(tied[*chosen]);
        }
        return core::error_t(core::error_code_t::ambiguous_function,
                             std::pmr::string{"call to function '" + written + "' with (" +
                                                  describe_arguments(arguments) +
                                                  ") is ambiguous between equally costly overloads",
                                              resource});
    }
} // namespace services::dispatcher