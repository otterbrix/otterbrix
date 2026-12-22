#include "proc_arguments.hpp"

#include "system_table_schemas.hpp"
#include "type_display.hpp"

#include <algorithm>
#include <string>

namespace components::catalog {

    namespace {

        using compute::parameter_type;
        using types::complex_logical_type;
        using types::logical_type;

        // The pg_type row of a parameter's type: an array is its element's array type, as pg_attribute records it. A
        // signature's ENUM names no enum of its own: it is any enum (PostgreSQL's anyenum).
        oid_t concrete_type_oid(const complex_logical_type& type) {
            if (type.type() == logical_type::ENUM) {
                return well_known_oid::anyenum_pseudo_type;
            }
            return pg_attribute_type_of(type, INVALID_OID).atttypid;
        }

        oid_t array_of(oid_t element) {
            switch (static_cast<unsigned>(element)) {
                case static_cast<unsigned>(well_known_oid::any_pseudo_type):
                    return well_known_oid::any_pseudo_type;
                case static_cast<unsigned>(well_known_oid::anyelement_pseudo_type):
                case static_cast<unsigned>(well_known_oid::anyenum_pseudo_type):
                case static_cast<unsigned>(well_known_oid::anyarray_pseudo_type):
                    return well_known_oid::anyarray_pseudo_type;
                case static_cast<unsigned>(well_known_oid::anycompatible_pseudo_type):
                case static_cast<unsigned>(well_known_oid::anycompatiblearray_pseudo_type):
                    return well_known_oid::anycompatiblearray_pseudo_type;
                default:
                    break;
            }
            const auto type = oid_to_builtin_type(element);
            if (type != logical_type::UNKNOWN) {
                return builtin_array_type_oid(type);
            }
            // Already an array type: PostgreSQL has one array type per element, whatever the dimensions.
            return element;
        }

        // A variable of the signature: its admissible types, and how many positions name it.
        struct variable_t {
            parameter_type::variable_id id{0};
            const std::pmr::vector<complex_logical_type>* admissible{nullptr};
            std::size_t positions{0};
            // An unconstrained variable's pseudo-type for a plain position, and for an array position.
            oid_t plain{INVALID_OID};
            oid_t array{INVALID_OID};
        };

        core::error_t unmapped(std::pmr::memory_resource* resource, const complex_logical_type& type) {
            return core::error_t{core::error_code_t::unimplemented_yet,
                                 std::pmr::string{"type " + describe_type(type) + " has no pg_type row", resource}};
        }

    } // namespace

    core::result_wrapper_t<std::pmr::vector<proc_arguments_t>>
    expand_proc_arguments(std::pmr::memory_resource* resource, const compute::kernel_signature_t& signature) {
        const auto& parameters = signature.input_types;
        std::pmr::vector<variable_t> variables{resource};
        const auto variable_of = [&variables](parameter_type::variable_id id) -> variable_t* {
            for (auto& variable : variables) {
                if (variable.id == id) {
                    return &variable;
                }
            }
            return nullptr;
        };
        for (const auto& parameter : parameters) {
            if (!parameter.binds_variable()) {
                continue;
            }
            auto* variable = variable_of(parameter.id());
            if (variable == nullptr) {
                variables.push_back(variable_t{parameter.id()});
                variable = &variables.back();
            }
            ++variable->positions;
            if (parameter.is_variable() && !parameter.admissible().empty()) {
                variable->admissible = &parameter.admissible();
            }
        }
        std::size_t families = 0;
        for (auto& variable : variables) {
            if (variable.admissible != nullptr) {
                continue;
            }
            if (variable.positions == 1) {
                variable.plain = well_known_oid::any_pseudo_type;
                variable.array = well_known_oid::anyarray_pseudo_type;
                continue;
            }
            if (families == 0) {
                variable.plain = well_known_oid::anyelement_pseudo_type;
                variable.array = well_known_oid::anyarray_pseudo_type;
            } else if (families == 1) {
                variable.plain = well_known_oid::anycompatible_pseudo_type;
                variable.array = well_known_oid::anycompatiblearray_pseudo_type;
            } else {
                return core::error_t{core::error_code_t::unimplemented_yet,
                                     std::pmr::string{"more than two polymorphic families in one signature", resource}};
            }
            ++families;
        }

        // Every combination of the constrained variables' types, the first variable varying slowest.
        std::pmr::vector<std::size_t> choice(variables.size(), 0, resource);
        std::pmr::vector<proc_arguments_t> out{resource};
        while (true) {
            proc_arguments_t row{resource};
            for (std::size_t at = 0; at < parameters.size(); ++at) {
                const auto& parameter = parameters[at];
                oid_t oid = INVALID_OID;
                if (parameter.binds_variable()) {
                    const auto index = static_cast<std::size_t>(variable_of(parameter.id()) - variables.data());
                    const auto& variable = variables[index];
                    if (variable.admissible == nullptr) {
                        oid = parameter.is_array_of() ? variable.array : variable.plain;
                    } else {
                        const auto& chosen = (*variable.admissible)[choice[index]];
                        oid = concrete_type_oid(chosen);
                        if (oid == INVALID_OID) {
                            return unmapped(resource, chosen);
                        }
                        if (parameter.is_array_of()) {
                            oid = array_of(oid);
                        }
                    }
                } else if (parameter.type().type() == logical_type::ANY) {
                    oid = well_known_oid::any_pseudo_type;
                } else {
                    oid = concrete_type_oid(parameter.type());
                    if (oid == INVALID_OID) {
                        return unmapped(resource, parameter.type());
                    }
                }
                if (signature.variadic && at + 1 == parameters.size()) {
                    row.provariadic = oid;
                    oid = array_of(oid);
                }
                row.proargtypes.push_back(oid);
            }
            out.push_back(std::move(row));
            std::size_t next = variables.size();
            while (next > 0) {
                --next;
                const auto& variable = variables[next];
                if (variable.admissible != nullptr && ++choice[next] < variable.admissible->size()) {
                    break;
                }
                choice[next] = 0;
                if (next == 0) {
                    return out;
                }
            }
            if (variables.empty()) {
                return out;
            }
        }
    }

    compute::kernel_signature_t written_signature(const compute::function& function,
                                                  const compute::kernel_signature_t& signature) {
        auto written = signature;
        const auto bound = std::min<std::size_t>(function.bound_arguments(), written.input_types.size());
        written.input_types.erase(written.input_types.end() - static_cast<std::ptrdiff_t>(bound),
                                  written.input_types.end());
        return written;
    }

    proc_signature_t proc_signature_of(const compute::function& function,
                                       const compute::kernel_signature_t& signature) {
        proc_signature_t identity;
        identity.pronargs =
            static_cast<std::int32_t>(signature.input_types.size() -
                                      std::min<std::size_t>(function.bound_arguments(), signature.input_types.size()));
        identity.proargmatchers = encode_proargmatchers(signature.input_types);
        identity.prorettype = encode_prorettype(signature.output_types);
        return identity;
    }

    core::result_wrapper_t<std::pmr::vector<proc_row_t>> proc_rows(std::pmr::memory_resource* resource,
                                                                   const compute::function& function) {
        std::pmr::vector<proc_row_t> out{resource};
        for (const auto& signature : function.get_signatures()) {
            const auto identity = proc_signature_of(function, signature);
            VALUE_OR_RETURN(auto lists, expand_proc_arguments(resource, written_signature(function, signature)));
            for (auto& arguments : lists) {
                if (std::any_of(out.begin(), out.end(), [&arguments](const proc_row_t& earlier) {
                        return earlier.arguments.proargtypes == arguments.proargtypes;
                    })) {
                    continue;
                }
                proc_row_t row{resource};
                row.signature = identity;
                row.arguments = std::move(arguments);
                out.push_back(std::move(row));
            }
        }
        if (out.empty()) {
            out.emplace_back(resource);
        }
        return out;
    }

    core::result_wrapper_t<std::pmr::vector<builtin_proc_t>> builtin_procs(std::pmr::memory_resource* resource) {
        compute::function_registry_t registry(resource);
        compute::register_default_functions(registry);
        RETURN_IF_ERROR(registry.builtin_registration_error());
        std::pmr::vector<builtin_proc_t> out{resource};
        for (std::size_t uid = 0; uid < compute::DEFAULT_FUNCTIONS.size(); ++uid) {
            const auto* function = registry.get_function(static_cast<compute::function_uid>(uid));
            if (function == nullptr) {
                return core::error_t{core::error_code_t::internal_error,
                                     std::pmr::string{"a built-in function is not registered", resource}};
            }
            builtin_proc_t proc{resource};
            proc.name = std::string{function->name()};
            VALUE_OR_RETURN(auto rows, proc_rows(resource, *function));
            // One name, one argument list: a second function of the name does not take an earlier one's.
            for (auto& row : rows) {
                const bool taken = std::any_of(out.begin(), out.end(), [&](const builtin_proc_t& earlier) {
                    return earlier.name == proc.name &&
                           std::any_of(earlier.rows.begin(), earlier.rows.end(), [&row](const proc_row_t& other) {
                               return other.arguments.proargtypes == row.arguments.proargtypes;
                           });
                });
                if (!taken) {
                    proc.rows.push_back(std::move(row));
                }
            }
            out.push_back(std::move(proc));
        }
        return out;
    }

} // namespace components::catalog
