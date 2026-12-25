#include "resolve_expression.hpp"

#include <services/dispatcher/resolve_arithmetic.hpp>
#include <services/dispatcher/resolve_function.hpp>

#include <components/catalog/type_display.hpp>
#include <components/expressions/aggregate_expression.hpp>
#include <components/expressions/cast_expression.hpp>
#include <components/expressions/compare_expression.hpp>
#include <components/expressions/expression_equivalence.hpp>
#include <components/expressions/function_expression.hpp>
#include <components/expressions/scalar_expression.hpp>
#include <components/expressions/sort_expression.hpp>
#include <components/types/operations_helper.hpp>
#include <components/vector/operations/apply_quantified.hpp>

#include <algorithm>
#include <optional>
#include <source_location>
#include <span>
#include <string>
#include <string_view>
#include <utility>

namespace services::dispatcher::validation {
    using namespace components::types;
    using namespace components::expressions;
    using components::logical_plan::storage_parameters;

    namespace {
        int blend_family(components::types::logical_type type) {
            using components::types::logical_type;
            switch (type) {
                case logical_type::TEXT:
                case logical_type::STRING_LITERAL:
                case logical_type::BLOB:
                    return 1;
                case logical_type::TINYINT:
                case logical_type::UTINYINT:
                case logical_type::SMALLINT:
                case logical_type::USMALLINT:
                case logical_type::INTEGER:
                case logical_type::UINTEGER:
                case logical_type::BIGINT:
                case logical_type::UBIGINT:
                case logical_type::HUGEINT:
                case logical_type::UHUGEINT:
                case logical_type::FLOAT:
                case logical_type::DOUBLE:
                case logical_type::DECIMAL:
                    return 2;
                case logical_type::DATE:
                case logical_type::TIME:
                case logical_type::TIME_TZ:
                case logical_type::TIMESTAMP:
                case logical_type::TIMESTAMP_TZ:
                case logical_type::INTERVAL:
                    return 3;
                case logical_type::BOOLEAN:
                    return 5;
                default:
                    return 4;
            }
        }

        const complex_logical_type invalid_type{logical_type::INVALID};
        const complex_logical_type boolean_type{logical_type::BOOLEAN};
        const complex_logical_type text_type{logical_type::TEXT};

        // The input or output function of a reg* type.
        std::string_view reg_function_of(logical_type reg, bool input) {
            namespace compute = components::compute;
            switch (reg) {
                case logical_type::REGCLASS:
                    return input ? compute::regclassin_name : compute::regclassout_name;
                case logical_type::REGTYPE:
                    return input ? compute::regtypein_name : compute::regtypeout_name;
                case logical_type::REGROLE:
                    return input ? compute::regrolein_name : compute::regroleout_name;
                case logical_type::REGPROC:
                    return input ? compute::regprocin_name : compute::regprocout_name;
                case logical_type::REGPROCEDURE:
                    return input ? compute::regprocedurein_name : compute::regprocedureout_name;
                default:
                    return input ? compute::regnamespacein_name : compute::regnamespaceout_name;
            }
        }

        template<typename... Args>
        std::pmr::string message(std::pmr::memory_resource* resource, const Args&... args) {
            std::pmr::string composed{resource};
            (composed.append(args), ...);
            return composed;
        }

        void splice_cast(std::pmr::memory_resource* resource,
                         param_storage& slot,
                         const complex_logical_type& target,
                         const components::casts::cast_t& cast) {
            if (!cast) {
                return;
            }
            slot = param_storage{expression_ptr{make_cast_expression(resource,
                                                                     slot,
                                                                     target,
                                                                     cast,
                                                                     components::casts::cast_kind::cast,
                                                                     /*inserted=*/true)}};
        }

        class resolver_t {
        public:
            resolver_t(const expression_context_t& context, bool* saw_reduction)
                : context_(context)
                , saw_reduction_(saw_reduction) {}

            core::error_t take_error() const { return error_; }

            // Resolves the 'slot' (expr/parameter/key) and returns its type
            // May add a cast
            complex_logical_type slot(param_storage& operand, bool inside_aggregate) {
                if (error_.contains_error()) {
                    return invalid_type;
                }
                if (is_parameter(operand)) {
                    last_cardinality_ = cardinality_t::constant;
                    return parameter_type(as_parameter(operand));
                }
                if (std::holds_alternative<components::expressions::key_t>(operand)) {
                    return column(components::expressions::as_key(operand), inside_aggregate);
                }
                auto& nested = components::expressions::as_expr(operand);
                if (!nested) {
                    last_cardinality_ = cardinality_t::constant;
                    return invalid_type;
                }
                if (auto error = resolve(nested, inside_aggregate); error.contains_error()) {
                    return invalid_type;
                }
                return nested->result_type();
            }

            core::error_t resolve(expression_ptr& expression, bool inside_aggregate) {
                if (error_.contains_error()) {
                    return error_;
                }
                if (!expression) {
                    return core::error_t::no_error();
                }
                switch (expression->group()) {
                    case expression_group::compare:
                        resolve_compare(static_cast<compare_expression_t*>(expression.get()), inside_aggregate);
                        break;
                    case expression_group::scalar:
                        resolve_scalar(static_cast<scalar_expression_t*>(expression.get()), inside_aggregate);
                        break;
                    case expression_group::function:
                        resolve_function_call(expression, inside_aggregate);
                        break;
                    case expression_group::cast:
                        resolve_cast(expression, inside_aggregate);
                        break;
                    case expression_group::aggregate:
                        resolve_aggregate(static_cast<aggregate_expression_t*>(expression.get()), inside_aggregate);
                        break;
                    case expression_group::sort:
                        last_cardinality_ = cardinality_t::row;
                        break;
                    case expression_group::invalid:
                        fail(core::error_code_t::protocol_violation, "invalid expression");
                        break;
                }
                if (error_.contains_error()) {
                    return error_;
                }
                bind_to_precomputed_column(expression, inside_aggregate);
                expression->set_cardinality(last_cardinality_);
                return core::error_t::no_error();
            }

        private:
            complex_logical_type parameter_type(core::parameter_id_t id) {
                if (context_.parameter_types != nullptr && context_.parameter_types->holds(id)) {
                    return context_.parameter_types->type_of(id);
                }
                return context_.parameters.type(id);
            }

            // The slot of the $n without a type that `operand` is, alone or as a constant.
            std::optional<core::parameter_id_t> untyped_parameter(const param_storage& operand) const {
                if (context_.parameter_types == nullptr) {
                    return std::nullopt;
                }
                std::optional<core::parameter_id_t> slot;
                if (is_parameter(operand)) {
                    slot = as_parameter(operand);
                } else if (components::expressions::is_expr(operand) && as_expr(operand) &&
                           as_expr(operand)->group() == expression_group::scalar) {
                    const auto* scalar = static_cast<const scalar_expression_t*>(as_expr(operand).get());
                    if (scalar->type() == scalar_type::constant && !scalar->params().empty() &&
                        is_parameter(scalar->params().front())) {
                        slot = as_parameter(scalar->params().front());
                    }
                }
                if (slot && context_.parameter_types->is_untyped(*slot)) {
                    return slot;
                }
                return std::nullopt;
            }

            // A coercion of an untyped $n gives it the target type instead of a cast (PostgreSQL 18
            // variable_coerce_param_hook). True when `operand` was such a $n.
            bool type_parameter(param_storage& operand, const complex_logical_type& target) {
                const auto wanted = target.type();
                if (wanted == logical_type::NA || wanted == logical_type::ANY || wanted == logical_type::INVALID ||
                    wanted == logical_type::UNKNOWN) {
                    return false;
                }
                const auto slot = untyped_parameter(operand);
                if (!slot) {
                    return false;
                }
                if (auto refused = context_.parameter_types->give(*slot, target); refused.contains_error()) {
                    error_ = std::move(refused);
                    return true;
                }
                if (!is_parameter(operand)) {
                    as_expr(operand)->set_result_type(target);
                }
                return true;
            }

            void
            conform(param_storage& operand, const complex_logical_type& target, const components::casts::cast_t& cast) {
                if (type_parameter(operand, target)) {
                    return;
                }
                splice_cast(context_.resource, operand, target, cast);
            }

            // An untyped literal or $n among values of one reg* type is read as that type, by its input function.
            void read_untyped_as_reg(std::span<param_storage* const> operands, std::span<complex_logical_type> types) {
                auto reg = logical_type::INVALID;
                for (const auto& type : types) {
                    if (!components::types::is_reg_type(type.type())) {
                        continue;
                    }
                    if (reg != logical_type::INVALID && reg != type.type()) {
                        return;
                    }
                    reg = type.type();
                }
                if (reg == logical_type::INVALID) {
                    return;
                }
                for (size_t index = 0; index < operands.size(); index++) {
                    auto& operand = *operands[index];
                    if (const auto parameter = untyped_parameter(operand); parameter) {
                        if (auto refused = context_.parameter_types->give(*parameter, text_type);
                            refused.contains_error()) {
                            error_ = std::move(refused);
                            return;
                        }
                        types[index] = text_type;
                    } else if (types[index].type() != logical_type::STRING_LITERAL) {
                        continue;
                    }
                    const auto cardinality =
                        is_expr(operand) ? as_expr(operand)->cardinality() : cardinality_t::constant;
                    const param_storage value = operand;
                    expression_ptr call;
                    call_reg_function(call, value, types[index], cardinality, reg, true, false);
                    if (error_.contains_error()) {
                        return;
                    }
                    operand = call;
                    types[index] = call->result_type();
                }
            }

            // Adopt a bare DECIMAL key's type for fitting integer literals so the key stays cast-free for indexes.
            void decimal_key_meets_whole_literal(param_storage& left,
                                                 complex_logical_type& left_type,
                                                 param_storage& right,
                                                 complex_logical_type& right_type) {
                using components::expressions::key_t;
                const bool left_key = components::expressions::is_key(left) &&
                                      left_type.type() == components::types::logical_type::DECIMAL;
                const bool right_key = components::expressions::is_key(right) &&
                                       right_type.type() == components::types::logical_type::DECIMAL;
                if (left_key == right_key) {
                    return;
                }
                param_storage& literal = left_key ? right : left;
                complex_logical_type& literal_type = left_key ? right_type : left_type;
                const complex_logical_type& key_type = left_key ? left_type : right_type;
                const auto* key_decimal = key_type.extension_as<components::types::decimal_logical_type_extension>();
                if (key_decimal == nullptr || !components::expressions::is_parameter(literal) ||
                    context_.parameters.kind(components::expressions::as_parameter(literal)) !=
                        components::vector::parameter_kind::literal ||
                    context_.parameters.is_null(components::expressions::as_parameter(literal))) {
                    return;
                }
                // Only logical integers take the whole-number shortcut; fractional literals use common type.
                if (!components::types::is_integer(literal_type.type())) {
                    return;
                }
                const auto& value = context_.parameters.at(components::expressions::as_parameter(literal));
                components::types::int128_t whole = 0;
                switch (value.type().to_physical_type()) {
                    case components::types::physical_type::INT8:
                        whole = value.get_value<int8_t>(0);
                        break;
                    case components::types::physical_type::INT16:
                        whole = value.get_value<int16_t>(0);
                        break;
                    case components::types::physical_type::INT32:
                        whole = value.get_value<int32_t>(0);
                        break;
                    case components::types::physical_type::INT64:
                        whole = value.get_value<int64_t>(0);
                        break;
                    default:
                        return;
                }
                const components::types::int128_t bound =
                    components::types::POWERS_OF_TEN[key_decimal->width() - key_decimal->scale()];
                if (whole >= bound || whole <= -bound) {
                    return;
                }
                auto cast =
                    context_.cast_registry.resolve(literal_type, key_type, components::casts::cast_type::implicit);
                if (!cast.has_value()) {
                    return;
                }
                splice_cast(context_.resource, literal, key_type, *cast);
                literal_type = key_type;
            }

            [[nodiscard]] complex_logical_type unify_operands(std::span<param_storage* const> operands,
                                                              std::span<complex_logical_type> types,
                                                              std::string_view what) {
                read_untyped_as_reg(operands, types);
                if (error_.contains_error()) {
                    return invalid_type;
                }
                auto common = context_.cast_registry.find_best_common_type(types);
                if (!common.has_value()) {
                    error_ = core::error_t(core::error_code_t::datatype_mismatch,
                                           message(context_.resource, "no type is common to every ", what));
                    return invalid_type;
                }
                for (size_t index = 0; index < operands.size(); index++) {
                    conform(*operands[index], common->type, common->casts[index]);
                }
                if (error_.contains_error()) {
                    return invalid_type;
                }
                return common->type;
            }

            complex_logical_type
            fail(core::error_code_t code,
                 std::pmr::string text,
                 [[maybe_unused]] std::source_location location = std::source_location::current()) {
#if not defined(NDEBUG)
                error_ = core::error_t(code, std::move(text), location);
#else
                error_ = core::error_t(code, std::move(text));
#endif
                return invalid_type;
            }

            complex_logical_type
            fail(core::error_code_t code,
                 const char* text,
                 [[maybe_unused]] std::source_location location = std::source_location::current()) {
#if not defined(NDEBUG)
                error_ = core::error_t(code, std::pmr::string{text, context_.resource}, location);
#else
                error_ = core::error_t(code, std::pmr::string{text, context_.resource});
#endif
                return invalid_type;
            }

            complex_logical_type column(components::expressions::key_t& key, bool inside_aggregate) {
                auto resolved =
                    validate_key(context_.resource, key, &context_.schema, context_.schema_right, context_.column_uses);
                if (resolved.has_error() && resolved.error().type == core::error_code_t::undefined_column &&
                    context_.outer_scope != nullptr) {
                    // LATERAL lookup checks inner FROM first and falls back to outer scope only on a miss.
                    auto outer = validate_key(context_.resource,
                                              key,
                                              context_.outer_scope->schema,
                                              nullptr,
                                              context_.column_uses);
                    if (outer.has_error()) {
                        if (outer.error().type == core::error_code_t::ambiguous_column) {
                            error_ = core::error_on(context_.resource, outer.error());
                            return invalid_type;
                        }
                    } else {
                        context_.outer_scope->hit = true;
                        key.path().front() += context_.schema.size();
                        last_cardinality_ = cardinality_of_column(key, inside_aggregate);
                        return outer.value().front().type;
                    }
                }
                if (resolved.has_error()) {
                    // error_on, not a plain copy: error_t's copy constructor leaves the message on
                    // the default resource, and this resolver's own refusals (fail() above) are
                    // built on context_.resource. One arena for every error the pass reports.
                    error_ = core::error_on(context_.resource, resolved.error());
                    return invalid_type;
                }
                last_cardinality_ = cardinality_of_column(key, inside_aggregate);
                return resolved.value().front().type;
            }

            // Each result column should have the same number of rows + some additional rules
            cardinality_t cardinality_of_column(const components::expressions::key_t& key,
                                                bool inside_aggregate) const {
                if (inside_aggregate) {
                    return cardinality_t::group;
                }
                if (context_.precomputed == nullptr) {
                    return cardinality_t::row;
                }
                const auto& path = key.path();
                if (path.empty()) {
                    return cardinality_t::row;
                }
                for (const auto& candidate : *context_.precomputed) {
                    // A computed column is matched as a whole expression, not by the columns it
                    // reads: `a` is a bare row value under `GROUP BY a + b`.
                    if (candidate.expression) {
                        continue;
                    }
                    const auto& key_path = candidate.reference.path();
                    if (key_path.size() == path.size() && std::equal(key_path.begin(), key_path.end(), path.begin())) {
                        return candidate.cardinality;
                    }
                }
                return cardinality_t::row;
            }

            // same expressions do not require aliases to be referenced
            void bind_to_precomputed_column(expression_ptr& expression, bool inside_aggregate) {
                if (context_.precomputed == nullptr || inside_aggregate) {
                    return;
                }
                for (const auto& candidate : *context_.precomputed) {
                    if (!candidate.expression) {
                        continue;
                    }
                    if (!components::expressions::same_computation(expression,
                                                                   candidate.expression,
                                                                   context_.parameters)) {
                        continue;
                    }
                    auto reference =
                        components::expressions::make_scalar_expression(context_.resource,
                                                                        components::expressions::scalar_type::get_field,
                                                                        expression->key(),
                                                                        candidate.reference);
                    reference->set_result_type(expression->result_type());
                    reference->set_result_alias(expression->result_alias());
                    expression = reference;
                    last_cardinality_ = candidate.cardinality;
                    return;
                }
            }

            cardinality_t combine(cardinality_t left, cardinality_t right) const {
                if (left == cardinality_t::constant || left == cardinality_t::unknown) {
                    return right;
                }
                if (right == cardinality_t::constant || right == cardinality_t::unknown) {
                    return left;
                }
                return left == right ? left : cardinality_t::row;
            }

            // resolve_function picked `pin` out of this very registry.
            components::compute::function_ptr resolved_copy(const components::compute::function_pin_t& pin) const {
                return context_.function_registry.get_function(pin.uid)->get_copy(context_.resource);
            }

            // A match comparison runs like_match(subject, pattern, mode): the graph builder hands it the
            // comparison's UTINYINT mode parameter.
            // TODO: should resolve like any other call -- there is nothing special about regex.
            void resolve_regex_uid(compare_expression_t* comparison,
                                   const complex_logical_type& subject,
                                   const complex_logical_type& pattern) {
                std::pmr::vector<complex_logical_type> arguments(context_.resource);
                arguments.push_back(subject);
                arguments.push_back(pattern);
                arguments.emplace_back(logical_type::UTINYINT);
                const components::compute::function_pin_t pin{components::compute::like_match_uid, 0};
                auto resolved = resolve_function(
                    context_.resource,
                    context_.cast_registry,
                    context_.function_registry,
                    function_qualified_name_t{core::function_name_t{std::string{components::compute::like_match_name}}},
                    arguments,
                    context_.allowed_functions,
                    components::compute::function_scope_t{},
                    std::span<const components::compute::function_pin_t>{&pin, 1});
                if (resolved.has_error()) {
                    error_ = core::error_on(context_.resource, resolved.error());
                    return;
                }
                comparison->add_function_uid(resolved.value().pin.uid);
                comparison->set_function(resolved_copy(resolved.value().pin));
            }

            static const char* operator_symbol(compare_type op) {
                switch (op) {
                    case compare_type::eq:
                        return "=";
                    case compare_type::ne:
                        return "<>";
                    case compare_type::lt:
                        return "<";
                    case compare_type::lte:
                        return "<=";
                    case compare_type::gt:
                        return ">";
                    case compare_type::gte:
                        return ">=";
                    case compare_type::regex:
                        return "~~";
                    default:
                        return "?";
                }
            }

            // `probe <op> ANY|ALL (set)`: the set is a LIST or an ARRAY
            void resolve_quantified(compare_expression_t* comparison, bool inside_aggregate) {
                auto probe = slot(comparison->left(), inside_aggregate);
                if (error_.contains_error()) {
                    return;
                }
                auto combined = last_cardinality_;
                const auto set = slot(comparison->right(), inside_aggregate);
                if (error_.contains_error()) {
                    return;
                }
                combined = combine(combined, last_cardinality_);
                const bool match = comparison->inner_op() == compare_type::regex;
                if (!match &&
                    !components::vector::operations::is_quantifiable(to_operator_code(comparison->inner_op()))) {
                    fail(core::error_code_t::wrong_object_type,
                         message(context_.resource,
                                 to_string(comparison->inner_op()),
                                 " cannot be quantified with ",
                                 to_string(comparison->type())));
                    return;
                }
                comparison->set_result_type(boolean_type);
                last_cardinality_ = combined;
                if (set.type() == logical_type::NA) {
                    return;
                }
                if (set.type() != logical_type::LIST && set.type() != logical_type::ARRAY) {
                    fail(core::error_code_t::wrong_object_type,
                         message(context_.resource,
                                 "op ANY/ALL (array) requires array on right side, not ",
                                 components::catalog::format_type_be(set, false)));
                    return;
                }
                const auto& element = set.child_type();
                auto no_operator = [&](const complex_logical_type& left, const complex_logical_type& right) {
                    fail(core::error_code_t::unrecognized_function,
                         message(context_.resource,
                                 "operator does not exist: ",
                                 components::catalog::format_type_be(left, false),
                                 " ",
                                 operator_symbol(comparison->inner_op()),
                                 " ",
                                 components::catalog::format_type_be(right, false)));
                };
                // Text is the only type both checks below accept, so an untyped literal probe is text here.
                if (probe.type() == logical_type::STRING_LITERAL && (match || element.type() == logical_type::NA)) {
                    const complex_logical_type text{logical_type::TEXT};
                    if (!require_type(comparison->left(), probe, text, "left side of ANY/ALL")) {
                        return;
                    }
                    probe = text;
                }
                if (element.type() == logical_type::NA) {
                    // PostgreSQL resolves an untyped NULL column of a sub-select as text
                    if (probe.type() != logical_type::TEXT) {
                        no_operator(probe, complex_logical_type{logical_type::TEXT});
                    }
                    return;
                }
                if (match) {
                    if ((probe.type() != logical_type::TEXT && probe.type() != logical_type::NA) ||
                        element.type() != logical_type::TEXT) {
                        no_operator(probe, element);
                    }
                    return;
                }
                if (element == probe) {
                    return;
                }
                auto common = context_.cast_registry.find_best_common_type(probe, element);
                if (!common.has_value()) {
                    no_operator(probe, element);
                    return;
                }
                conform(comparison->left(), common->type, common->left_cast);
                if (error_.contains_error()) {
                    return;
                }
                if (common->type == element) {
                    return;
                }
                const auto target =
                    set.type() == logical_type::LIST
                        ? complex_logical_type::create_list(common->type)
                        : complex_logical_type::create_array(
                              common->type,
                              static_cast<const components::types::array_logical_type_extension*>(set.extension())
                                  ->size());
                auto cast = context_.cast_registry.resolve(set, target, components::casts::cast_type::implicit);
                if (!cast.has_value()) {
                    no_operator(probe, element);
                    return;
                }
                splice_cast(context_.resource, comparison->right(), target, *cast);
            }

            void resolve_compare(compare_expression_t* comparison, bool inside_aggregate) {
                switch (comparison->type()) {
                    case compare_type::invalid:
                        fail(core::error_code_t::protocol_violation, "invalid comparison");
                        return;
                    case compare_type::union_and:
                    case compare_type::union_or:
                    case compare_type::union_not:
                    case compare_type::eq:
                    case compare_type::ne:
                    case compare_type::gt:
                    case compare_type::lt:
                    case compare_type::gte:
                    case compare_type::lte:
                    case compare_type::all_true:
                    case compare_type::all_false:
                    case compare_type::all_unknown:
                        break;
                    case compare_type::regex: {
                        auto subject = slot(comparison->left(), inside_aggregate);
                        if (error_.contains_error()) {
                            return;
                        }
                        auto combined = last_cardinality_;
                        auto pattern = slot(comparison->right(), inside_aggregate);
                        if (error_.contains_error()) {
                            return;
                        }
                        combined = combine(combined, last_cardinality_);
                        // Both sides of a match are text; an untyped literal on either is text.
                        const complex_logical_type text{logical_type::TEXT};
                        for (auto [operand, operand_type] :
                             {std::pair{&comparison->left(), &subject}, std::pair{&comparison->right(), &pattern}}) {
                            if (operand_type->type() != logical_type::STRING_LITERAL) {
                                continue;
                            }
                            if (!require_type(*operand, *operand_type, text, "operand of a match")) {
                                return;
                            }
                            *operand_type = text;
                        }
                        resolve_regex_uid(comparison, subject, pattern);
                        if (error_.contains_error()) {
                            return;
                        }
                        comparison->set_result_type(boolean_type);
                        last_cardinality_ = combined;
                        return;
                    }
                    case compare_type::any:
                    case compare_type::all:
                        resolve_quantified(comparison, inside_aggregate);
                        return;
                    case compare_type::is_null:
                    case compare_type::is_not_null: {
                        // Unary in shape: the right slot is a sentinel.
                        slot(comparison->left(), inside_aggregate);
                        if (error_.contains_error()) {
                            return;
                        }
                        comparison->set_result_type(boolean_type);
                        return;
                    }
                }

                cardinality_t combined = cardinality_t::constant;
                if (comparison->is_union()) {
                    // AND / OR / NOT carry every operand as a child. Each has to answer BOOLEAN,
                    // and anything convertible to BOOLEAN is converted rather than rejected.
                    for (auto& child : comparison->children()) {
                        param_storage nested{child};
                        const auto operand_type = slot(nested, inside_aggregate);
                        if (error_.contains_error()) {
                            return;
                        }
                        if (!require_type(nested,
                                          operand_type,
                                          boolean_type,
                                          message(context_.resource, "operand of ", to_string(comparison->type())))) {
                            return;
                        }
                        combined = combine(combined, last_cardinality_);
                        child = components::expressions::as_expr(nested);
                    }
                    comparison->set_result_type(boolean_type);
                    last_cardinality_ = combined;
                    return;
                }

                const auto code = to_operator_code(comparison->type());
                const bool binary =
                    code != components::operators::operator_code::invalid &&
                    components::operators::arity_of(code) == components::operators::operator_arity::binary;

                auto left_type = slot(comparison->left(), inside_aggregate);
                if (error_.contains_error()) {
                    return;
                }
                combined = combine(combined, last_cardinality_);
                complex_logical_type right_type = invalid_type;
                if (binary) {
                    right_type = slot(comparison->right(), inside_aggregate);
                    if (error_.contains_error()) {
                        return;
                    }
                    combined = combine(combined, last_cardinality_);
                }

                if (binary && left_type != right_type) {
                    decimal_key_meets_whole_literal(comparison->left(), left_type, comparison->right(), right_type);
                }
                // Two literals still meet at a real type: text.
                if (binary && (left_type != right_type || left_type.type() == logical_type::STRING_LITERAL)) {
                    std::pmr::vector<param_storage*> sides(context_.resource);
                    sides.push_back(&comparison->left());
                    sides.push_back(&comparison->right());
                    std::pmr::vector<complex_logical_type> side_types(context_.resource);
                    side_types.push_back(left_type);
                    side_types.push_back(right_type);
                    if (!is_stamped(
                            unify_operands(std::span<param_storage* const>{sides},
                                           std::span<complex_logical_type>{side_types},
                                           message(context_.resource, "side of ", to_string(comparison->type()))))) {
                        return;
                    }
                }
                comparison->set_result_type(boolean_type);
                last_cardinality_ = combined;
            }

            void resolve_cast(expression_ptr& expression, bool inside_aggregate) {
                auto* conversion = static_cast<cast_expression_t*>(expression.get());
                auto source = slot(conversion->child(), inside_aggregate);
                if (error_.contains_error()) {
                    return;
                }
                if (conversion->cast()) {
                    return;
                }
                // A reg* value reads and prints as a catalog name: its input / output function, not a cast.
                const auto target_kind = conversion->result_type().type();
                if (components::types::is_reg_type(target_kind)) {
                    if (const auto parameter = untyped_parameter(conversion->child()); parameter) {
                        if (auto refused = context_.parameter_types->give(*parameter, text_type);
                            refused.contains_error()) {
                            error_ = std::move(refused);
                            return;
                        }
                        source = text_type;
                    }
                    if (source.type() == logical_type::TEXT || source.type() == logical_type::STRING_LITERAL) {
                        const param_storage value = conversion->child();
                        call_reg_function(expression,
                                          value,
                                          source,
                                          last_cardinality_,
                                          target_kind,
                                          true,
                                          inside_aggregate);
                        return;
                    }
                }
                if (components::types::is_reg_type(source.type()) && target_kind == logical_type::TEXT) {
                    const param_storage value = conversion->child();
                    call_reg_function(expression,
                                      value,
                                      source,
                                      last_cardinality_,
                                      source.type(),
                                      false,
                                      inside_aggregate);
                    return;
                }
                auto resolved =
                    resolve_written_cast(context_.resource, context_.cast_registry, source, conversion->result_type());
                if (resolved.has_error()) {
                    error_ = resolved.error();
                    return;
                }
                conversion->set_cast(std::move(resolved.value()));
                // `$1::int` types $1 too; the NULL-cast resolved above serves whatever type the slot then holds.
                if (const auto parameter = untyped_parameter(conversion->child()); parameter) {
                    if (auto refused = context_.parameter_types->give(*parameter, conversion->result_type());
                        refused.contains_error()) {
                        error_ = std::move(refused);
                    }
                }
            }

            void resolve_aggregate(aggregate_expression_t* aggregate, bool inside_aggregate) {
                if (inside_aggregate) {
                    fail(core::error_code_t::sql_parse_error, "aggregate function calls cannot be nested");
                    return;
                }
                std::pmr::vector<complex_logical_type> argument_types(context_.resource);
                argument_types.reserve(aggregate->params().size());
                for (auto& argument : aggregate->params()) {
                    argument_types.push_back(slot(argument, true));
                    if (error_.contains_error()) {
                        return;
                    }
                }
                // The FILTER is the node's, not the function's.
                argument_types.resize(function_argument_count(aggregate->params()));
                last_cardinality_ = cardinality_t::group;
                // Resolved unconditionally: a stamped result_type does NOT mean the marker is
                // finished. make_aggregate_over stamps the result type alone, so short-circuiting
                // on it leaves function_uid and mergeable unset -- and an aggregate that does not
                // report itself mergeable is one the eager-aggregation rule refuses to push down.
                auto resolved =
                    resolve_function(context_.resource,
                                     context_.cast_registry,
                                     context_.function_registry,
                                     aggregate->full_name(),
                                     argument_types,
                                     components::compute::create_mask(components::compute::function_type_t::aggregate),
                                     aggregate->scope(),
                                     aggregate->pins());
                if (resolved.has_error()) {
                    error_ = core::error_on(context_.resource, resolved.error());
                    return;
                }
                for (size_t index = 0; index < aggregate->params().size() && index < resolved.value().arguments.size();
                     index++) {
                    conform(aggregate->params()[index],
                            resolved.value().arguments[index].target,
                            resolved.value().arguments[index].cast);
                }
                aggregate->set_pin(resolved.value().pin);
                aggregate->set_function(resolved_copy(resolved.value().pin));
                aggregate->set_mergeable(resolved.value().mergeable);
                aggregate->set_result_type(resolved.value().result);
            }

            void resolve_function_call(expression_ptr& expression, bool inside_aggregate) {
                auto* call = static_cast<function_expression_t*>(expression.get());
                std::pmr::vector<complex_logical_type> argument_types(context_.resource);
                argument_types.reserve(call->args().size());
                cardinality_t combined = cardinality_t::constant;
                for (auto& argument : call->args()) {
                    argument_types.push_back(slot(argument, inside_aggregate));
                    if (error_.contains_error()) {
                        return;
                    }
                    combined = combine(combined, last_cardinality_);
                }
                if (error_.contains_error()) {
                    return;
                }
                // x IS [NOT] TRUE / FALSE / UNKNOWN coerces x to boolean (PostgreSQL 18 coerce_to_boolean).
                const auto& pins = call->pins();
                if (!call->args().empty() && std::any_of(pins.begin(), pins.end(), [](const auto& pin) {
                        return pin.uid == components::compute::boolean_test_uid;
                    })) {
                    if (!require_type(call->args().front(),
                                      argument_types.front(),
                                      boolean_type,
                                      "argument of IS TRUE / FALSE / UNKNOWN")) {
                        return;
                    }
                    argument_types.front() = boolean_type;
                }
                // The FILTER is the aggregate node's, not the function's.
                argument_types.resize(function_argument_count(call->args()));
                bind_call(expression, argument_types, combined, inside_aggregate);
            }

        public:
            // `value`, of type `value_type` and `cardinality`, handed to the input (`input`) or output function of the
            // reg* type `reg` with the catalog names it reads; `expression` becomes that call and keeps its name, if any.
            void call_reg_function(expression_ptr& expression,
                                   const param_storage& value,
                                   const complex_logical_type& value_type,
                                   cardinality_t cardinality,
                                   logical_type reg,
                                   bool input,
                                   bool inside_aggregate) {
                if (context_.reg_names == nullptr) {
                    fail(core::error_code_t::unimplemented_yet,
                         message(context_.resource,
                                 "type ",
                                 components::catalog::describe_type(complex_logical_type{reg}),
                                 " is not supported here"));
                    return;
                }
                if (!context_.reg_names->bound) {
                    fail(core::error_code_t::internal_error, "a reg* value without the catalog names it reads");
                    return;
                }
                const auto& names = *context_.reg_names;
                core::parameter_id_t lists[reg_name_arguments_t::max_lists]{};
                const auto list_count = names.lists_of(reg, lists);
                std::pmr::vector<param_storage> args(context_.resource);
                std::pmr::vector<complex_logical_type> argument_types(context_.resource);
                args.push_back(value);
                argument_types.push_back(value_type);
                for (std::size_t at = 0; at < list_count; ++at) {
                    args.emplace_back(lists[at]);
                    argument_types.push_back(parameter_type(lists[at]));
                }
                expression_ptr call = make_function_expression(
                    context_.resource,
                    function_qualified_name_t{core::function_name_t{std::string{reg_function_of(reg, input)}}},
                    std::move(args));
                std::string alias;
                if (expression != nullptr) {
                    call->key() = expression->key();
                    call->set_result_alias(expression->result_alias());
                    if (expression->result_type().has_alias()) {
                        alias = std::string(expression->result_type().alias());
                    }
                }
                expression = call;
                bind_call(expression, argument_types, cardinality, inside_aggregate);
                if (!error_.contains_error() && !alias.empty()) {
                    auto typed = expression->result_type();
                    typed.set_alias(alias);
                    expression->set_result_type(typed);
                }
            }

        private:
            [[nodiscard]] bool is_pg_typeof(components::compute::function_uid uid) const {
                if (!components::compute::is_builtin(uid)) {
                    return false;
                }
                const auto* function = context_.function_registry.get_function(uid);
                return function != nullptr && function->name() == components::compute::pg_typeof_name;
            }

            // pg_typeof: the slot the executor bound takes the type of the argument once validation is done.
            void note_type_of(const function_expression_t& call,
                              const std::pmr::vector<complex_logical_type>& argument_types) {
                if (context_.reg_names == nullptr || call.args().size() != 2 || !is_parameter(call.args()[1])) {
                    fail(core::error_code_t::internal_error, "pg_typeof without the slot of its answer");
                    return;
                }
                context_.reg_names->type_of_values.push_back(
                    reg_name_arguments_t::type_of_value_t{as_parameter(call.args()[1]), argument_types.front()});
            }

            // `expression`, a call whose arguments are resolved to `argument_types`, bound to its function.
            void bind_call(expression_ptr& expression,
                           const std::pmr::vector<complex_logical_type>& argument_types,
                           cardinality_t combined,
                           bool inside_aggregate) {
                auto* call = static_cast<function_expression_t*>(expression.get());
                // An aggregate's argument is row-wise, so a call inside one is a vector function
                // however the surrounding clause was masked. Aggregates stay admissible so a
                // nested reduction is reported as nesting below, not as a masked-out name.
                const auto allowed_functions =
                    inside_aggregate ? components::compute::create_mask(components::compute::function_type_t::vector,
                                                                        components::compute::function_type_t::aggregate)
                                     : context_.allowed_functions;
                auto resolved = resolve_function(context_.resource,
                                                 context_.cast_registry,
                                                 context_.function_registry,
                                                 call->full_name(),
                                                 argument_types,
                                                 allowed_functions,
                                                 call->scope(),
                                                 call->pins());
                if (resolved.has_error()) {
                    error_ = core::error_on(context_.resource, resolved.error());
                    return;
                }
                const bool reduces = resolved.value().function_type == components::compute::function_type_t::aggregate;
                if (!reduces && aggregate_filter_of(call->args()) != nullptr) {
                    fail(core::error_code_t::wrong_object_type,
                         message(context_.resource,
                                 "FILTER specified, but ",
                                 call->name(),
                                 " is not an aggregate function"));
                    return;
                }
                if (function_argument_count(call->args()) == 0 && !call->has_star_argument() && reduces) {
                    fail(core::error_code_t::wrong_object_type,
                         message(context_.resource,
                                 "(*) must be used to call the parameterless aggregate '",
                                 call->name(),
                                 "'"));
                    return;
                }
                if (reduces && inside_aggregate) {
                    fail(core::error_code_t::sql_parse_error, "aggregate function calls cannot be nested");
                    return;
                }

                // The signature was chosen on the strength of these conversions, so the tree has to
                // carry them: without this the runtime re-dispatches on the ORIGINAL argument types.
                for (size_t index = 0; index < call->args().size() && index < resolved.value().arguments.size();
                     index++) {
                    conform(call->args()[index],
                            resolved.value().arguments[index].target,
                            resolved.value().arguments[index].cast);
                }

                call->set_pin(resolved.value().pin);
                call->set_function(resolved_copy(resolved.value().pin));
                call->set_volatility(resolved.value().volatility);
                call->set_result_type(resolved.value().result);
                if (is_pg_typeof(resolved.value().pin.uid)) {
                    note_type_of(*call, argument_types);
                    if (error_.contains_error()) {
                        return;
                    }
                }
                if (!reduces) {
                    last_cardinality_ = combined;
                    return;
                }
                if (saw_reduction_ != nullptr) {
                    *saw_reduction_ = true;
                }
                auto marker = make_aggregate_over(expression, call->key());
                marker->set_result_type(call->result_type());
                marker->set_cardinality(cardinality_t::group);
                marker->set_mergeable(resolved.value().mergeable);
                expression = marker;
                last_cardinality_ = cardinality_t::group;
            }

            void resolve_scalar(scalar_expression_t* scalar, bool inside_aggregate) {
                switch (scalar->type()) {
                    case scalar_type::get_field:
                    case scalar_type::group_field: {
                        // A plain column reference carries the key as its only param -- or, for a
                        // group field promoted out of a GROUP BY, on the expression itself.
                        if (scalar->params().empty()) {
                            auto& key = scalar->key();
                            scalar->set_result_type(column(key, inside_aggregate));
                            return;
                        }
                        if (scalar->type() == scalar_type::get_field && !is_key(scalar->params()[0])) {
                            fail(core::error_code_t::protocol_violation,
                                 "a column read holds an operand that is not a column");
                            return;
                        }
                        scalar->set_result_type(slot(scalar->params()[0], inside_aggregate));
                        return;
                    }
                    case scalar_type::constant: {
                        if (scalar->params().empty()) {
                            fail(core::error_code_t::protocol_violation, "constant expression with no value");
                            return;
                        }
                        if (is_stamped(scalar->result_type())) {
                            last_cardinality_ = cardinality_t::constant;
                            return;
                        }
                        scalar->set_result_type(slot(scalar->params()[0], inside_aggregate));
                        last_cardinality_ = cardinality_t::constant;
                        return;
                    }
                    case scalar_type::case_expr:
                    case scalar_type::coalesce:
                        resolve_blend(scalar, inside_aggregate);
                        return;
                    case scalar_type::aggregate_filter: {
                        if (scalar->params().size() != 1) {
                            fail(core::error_code_t::protocol_violation, "FILTER without exactly one condition");
                            return;
                        }
                        // Read per row by the aggregate it belongs to, so no aggregate may sit inside it.
                        const auto condition_type = slot(scalar->params()[0], true);
                        if (error_.contains_error() ||
                            !require_type(scalar->params()[0], condition_type, boolean_type, "FILTER condition")) {
                            return;
                        }
                        scalar->set_result_type(boolean_type);
                        return;
                    }
                    case scalar_type::unary_minus:
                    case scalar_type::bit_not:
                        resolve_unary_operator(scalar, inside_aggregate);
                        return;
                    case scalar_type::add:
                    case scalar_type::subtract:
                    case scalar_type::multiply:
                    case scalar_type::divide:
                    case scalar_type::mod:
                    case scalar_type::bit_and:
                    case scalar_type::bit_or:
                    case scalar_type::bit_xor:
                    case scalar_type::shift_left:
                    case scalar_type::shift_right:
                        resolve_binary_operator(scalar, inside_aggregate);
                        return;
                    case scalar_type::case_when:
                    case scalar_type::star_expand:
                    case scalar_type::jsonb_expand:
                    case scalar_type::jsonb_delete:
                        // Structural markers: the node-level pass expands them against the schema
                        // before any expression reaches here.
                        fail(
                            core::error_code_t::protocol_violation,
                            message(context_.resource, to_string(scalar->type()), " is not valid in a value position"));
                        return;
                    case scalar_type::round:
                    case scalar_type::ceil:
                    case scalar_type::floor:
                    case scalar_type::abs:
                    case scalar_type::pow:
                    case scalar_type::sqrt:
                        // Legacy python-integration spellings. Every one of them is a function, so
                        // it resolves through the function arm; none is a scalar operator.
                        fail(core::error_code_t::unrecognized_function,
                             message(context_.resource,
                                     to_string(scalar->type()),
                                     " is a function, not a scalar operator"));
                        return;
                    case scalar_type::invalid:
                        fail(core::error_code_t::protocol_violation, "invalid scalar expression");
                        return;
                }
                fail(core::error_code_t::protocol_violation,
                     message(context_.resource, "unsupported scalar expression ", to_string(scalar->type())));
            }

            // CASE / COALESCE: every arm has to reach ONE type
            void resolve_blend(scalar_expression_t* scalar, bool inside_aggregate) {
                const bool is_case = scalar->type() == scalar_type::case_expr;
                const size_t minimum = is_case ? 2 : 1;
                if (scalar->params().size() < minimum) {
                    fail(core::error_code_t::protocol_violation,
                         is_case ? "CASE expression with no THEN branch" : "COALESCE with no operands");
                    return;
                }
                std::pmr::vector<param_storage*> arms(context_.resource);
                std::pmr::vector<complex_logical_type> arm_types(context_.resource);
                cardinality_t combined = cardinality_t::constant;
                for (size_t position = 0; position < scalar->params().size(); position++) {
                    auto param_type = slot(scalar->params()[position], inside_aggregate);
                    if (error_.contains_error()) {
                        return;
                    }
                    combined = combine(combined, last_cardinality_);
                    const bool trailing_else =
                        is_case && scalar->params().size() % 2 == 1 && position == scalar->params().size() - 1;
                    if (!is_case || position % 2 == 1 || trailing_else) {
                        arms.push_back(&scalar->params()[position]);
                        arm_types.push_back(std::move(param_type));
                        continue;
                    }
                    // An even position that is not the trailing ELSE is a WHEN condition. It takes
                    // no part in the common type below; it only has to answer BOOLEAN.
                    if (!require_type(scalar->params()[position], param_type, boolean_type, "CASE WHEN condition")) {
                        return;
                    }
                }
                if (is_case) {
                    int family = 0;
                    for (const auto& arm_type : arm_types) {
                        if (!is_stamped(arm_type)) {
                            continue;
                        }
                        const int current = blend_family(arm_type.type());
                        if (current == 4) {
                            continue;
                        }
                        if (family == 0) {
                            family = current;
                        } else if (family != current) {
                            fail(core::error_code_t::unimplemented_yet, "CASE branches have different type families");
                            return;
                        }
                    }
                }
                const auto blend = unify_operands(std::span<param_storage* const>{arms},
                                                  std::span<complex_logical_type>{arm_types},
                                                  message(context_.resource, "branch of ", to_string(scalar->type())));
                if (!is_stamped(blend)) {
                    return;
                }
                scalar->set_result_type(blend);
                last_cardinality_ = combined;
            }

            void resolve_unary_operator(scalar_expression_t* scalar, bool inside_aggregate) {
                if (scalar->params().empty()) {
                    fail(core::error_code_t::protocol_violation,
                         message(context_.resource, to_string(scalar->type()), " with no operand"));
                    return;
                }
                const auto operand = slot(scalar->params()[0], inside_aggregate);
                if (error_.contains_error()) {
                    return;
                }
                const auto cardinality = last_cardinality_;
                const auto resolved = resolve_arithmetic(context_.resource,
                                                         context_.cast_registry,
                                                         to_operator_code(scalar->type()),
                                                         operand);
                if (resolved.error.contains_error()) {
                    fail(resolved.error.type, std::pmr::string{resolved.error.what, context_.resource});
                    return;
                }
                if (!is_stamped(resolved.op.result)) {
                    fail(core::error_code_t::unrecognized_function,
                         message(context_.resource,
                                 "operator ",
                                 to_string(scalar->type()),
                                 " is not defined for type ",
                                 components::catalog::describe_type(operand)));
                    return;
                }
                scalar->set_result_type(resolved.op.result);
                conform(scalar->params()[0], resolved.lhs_target, resolved.lhs_cast);
                last_cardinality_ = cardinality;
            }

            void resolve_binary_operator(scalar_expression_t* scalar, bool inside_aggregate) {
                if (scalar->params().size() < 2) {
                    fail(core::error_code_t::protocol_violation,
                         message(context_.resource, "operator ", to_string(scalar->type()), " needs two operands"));
                    return;
                }
                auto left = slot(scalar->params()[0], inside_aggregate);
                if (error_.contains_error()) {
                    return;
                }
                cardinality_t combined = last_cardinality_;
                auto right = slot(scalar->params()[1], inside_aggregate);
                if (error_.contains_error()) {
                    return;
                }
                combined = combine(combined, last_cardinality_);
                if (error_.contains_error()) {
                    return;
                }

                const auto resolved = resolve_arithmetic(context_.resource,
                                                         context_.cast_registry,
                                                         to_operator_code(scalar->type()),
                                                         left,
                                                         right);
                if (resolved.error.contains_error()) {
                    fail(resolved.error.type, std::pmr::string{resolved.error.what, context_.resource});
                    return;
                }
                if (!is_stamped(resolved.op.result)) {
                    fail(core::error_code_t::unrecognized_function,
                         message(context_.resource,
                                 "operator ",
                                 to_string(scalar->type()),
                                 " is not defined for types ",
                                 components::catalog::describe_type(left),
                                 " and ",
                                 components::catalog::describe_type(right)));
                    return;
                }
                scalar->set_result_type(resolved.op.result);
                conform(scalar->params()[0], resolved.lhs_target, resolved.lhs_cast);
                conform(scalar->params()[1], resolved.rhs_target, resolved.rhs_cast);
                last_cardinality_ = combined;
            }

            const expression_context_t& context_;
            bool* saw_reduction_;
            core::error_t error_{core::error_t::no_error()};
            // Cardinality of the operand most recently resolved. Set by every path that resolves
            // one, read by the parent before it resolves the next.
            cardinality_t last_cardinality_{cardinality_t::constant};

        public:
            bool require_type(param_storage& operand,
                              const complex_logical_type& actual,
                              const complex_logical_type& wanted,
                              std::string_view what,
                              components::casts::cast_type level = components::casts::cast_type::implicit) {
                if (wanted.type() == logical_type::ANY || actual.type() == wanted.type()) {
                    return true;
                }
                if (type_parameter(operand, wanted)) {
                    return !error_.contains_error();
                }
                auto cast = context_.cast_registry.resolve(actual, wanted, level);
                if (!cast.has_value()) {
                    fail(core::error_code_t::datatype_mismatch,
                         message(context_.resource,
                                 what,
                                 " must be ",
                                 components::catalog::describe_type(wanted),
                                 ", not ",
                                 components::catalog::describe_type(actual)));
                    return false;
                }
                splice_cast(context_.resource, operand, wanted, *cast);
                return true;
            }
        };
    } // namespace

    core::error_t
    resolve_expression(expression_ptr& expression, const expression_context_t& context, bool* saw_reduction) {
        resolver_t resolver{context, saw_reduction};
        if (auto error = resolver.resolve(expression, /*inside_aggregate=*/false); error.contains_error()) {
            return error;
        }
        // A sort expression is a key plus an order
        if (!expression || expression->group() == expression_group::sort) {
            return core::error_t::no_error();
        }
        const auto& result_type = expression->result_type();
        if (result_type.type() == logical_type::UNKNOWN || result_type.type() == logical_type::INVALID) {
            return core::error_t(
                core::error_code_t::indeterminate_datatype,
                std::pmr::string{"could not resolve a concrete type for expression", context.resource});
        }
        // The statement answers a reg* value as its name.
        if (context.reg_as_text && components::types::is_reg_type(result_type.type())) {
            return reg_value_as_text(expression, context);
        }
        if (result_type.type() == logical_type::STRING_LITERAL && context.required_type.type() == logical_type::ANY &&
            context.literals == untyped_literals::become_text) {
            // Nothing gave the literal a type, so it is text (PostgreSQL resolveTargetListUnknowns).
            complex_logical_type text{logical_type::TEXT};
            if (result_type.has_alias()) {
                text.set_alias(std::string(result_type.alias()));
            }
            if (expression->group() == expression_group::scalar &&
                static_cast<scalar_expression_t*>(expression.get())->type() == scalar_type::constant) {
                auto* constant = static_cast<scalar_expression_t*>(expression.get());
                if (!resolver.require_type(constant->params()[0], result_type, text, "a literal")) {
                    return resolver.take_error();
                }
                constant->set_result_type(text);
                return core::error_t::no_error();
            }
            param_storage literal{expression};
            if (!resolver.require_type(literal, result_type, text, "a literal")) {
                return resolver.take_error();
            }
            expression = std::get<expression_ptr>(literal);
            return core::error_t::no_error();
        }
        param_storage required{expression};
        if (!resolver.require_type(required,
                                   result_type,
                                   context.required_type,
                                   "argument of the clause",
                                   context.required_level)) {
            return resolver.take_error();
        }
        expression = components::expressions::as_expr(required);
        return core::error_t::no_error();
    }

    core::result_wrapper_t<components::casts::cast_t>
    resolve_written_cast(std::pmr::memory_resource* resource,
                         const components::casts::cast_registry_t& registry,
                         const complex_logical_type& source,
                         const complex_logical_type& target) {
        if (complex_logical_type::contains(target, [](const complex_logical_type& part) {
                return part.type() == logical_type::BLOB ||
                       part.to_physical_type() == components::types::physical_type::INVALID;
            })) {
            return core::error_t(
                core::error_code_t::unimplemented_yet,
                message(resource, "type ", components::catalog::describe_type(target), " is not supported"));
        }
        auto resolved = registry.resolve(source, target, components::casts::cast_type::explicit_only);
        if (!resolved.has_value()) {
            return core::error_t(core::error_code_t::cannot_coerce,
                                 message(resource,
                                         "no cast from ",
                                         components::catalog::describe_type(source),
                                         " to ",
                                         components::catalog::describe_type(target)));
        }
        return std::move(*resolved);
    }

    core::error_t reg_value_as_text(expression_ptr& expression, const expression_context_t& context) {
        resolver_t resolver{context, nullptr};
        const complex_logical_type reg_type = expression->result_type();
        const param_storage value{expression};
        resolver
            .call_reg_function(expression, value, reg_type, expression->cardinality(), reg_type.type(), false, false);
        return resolver.take_error();
    }
} // namespace services::dispatcher::validation
