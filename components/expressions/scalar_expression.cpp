#include "scalar_expression.hpp"
#include "compare_expression.hpp"
#include <sstream>

namespace components::expressions {

    template<class OStream>
    OStream& operator<<(OStream& stream, const scalar_expression_t* expr) {
        if (expr->type() == scalar_type::star_expand) {
            stream << "*";
            return stream;
        }

        if (expr->type() == scalar_type::group_field) {
            stream << "group_by: ";
        }

        if (expr->params().empty()) {
            stream << expr->key();
        } else {
            if (!expr->key().is_null()) {
                stream << expr->key() << ": ";
            }
            if (expr->type() != scalar_type::get_field) {
                stream << "{$" << to_string(expr->type()) << ": ";
            }
            if (expr->params().size() > 1) {
                stream << "[";
                bool is_first = true;
                for (const auto& param : expr->params()) {
                    if (is_first) {
                        is_first = false;
                    } else {
                        stream << ", ";
                    }
                    stream << param;
                }
                stream << "]";
            } else {
                stream << expr->params().front();
            }
            if (expr->type() != scalar_type::get_field) {
                stream << "}";
            }
        }
        return stream;
    }

    // key_t{key, resource}: outlives the caller's arena, so the key must be rebuilt on `resource`, not copied as-is.
    scalar_expression_t::scalar_expression_t(std::pmr::memory_resource* resource, scalar_type type, const key_t& key)
        : expression_i(expression_group::scalar, key_t{key, resource})
        , type_(type)
        , params_(resource) {}

    scalar_type scalar_expression_t::type() const { return type_; }

    std::pmr::vector<param_storage>& scalar_expression_t::params() { return params_; }

    const std::pmr::vector<param_storage>& scalar_expression_t::params() const { return params_; }

    void scalar_expression_t::append_param(const param_storage& param) { params_.push_back(param); }

    hash_t scalar_expression_t::hash_impl() const {
        hash_t hash_{0};
        boost::hash_combine(hash_, type_);
        boost::hash_combine(hash_, key().hash());
        for (const auto& param : params_) {
            auto param_hash = std::visit(
                [](const auto& value) {
                    using param_type = std::decay_t<decltype(value)>;
                    if constexpr (std::is_same_v<param_type, core::parameter_id_t>) {
                        return std::hash<uint64_t>()(value);
                    } else if constexpr (std::is_same_v<param_type, key_t>) {
                        return value.hash();
                    } else if constexpr (std::is_same_v<param_type, expression_ptr>) {
                        return value->hash();
                    }
                },
                param);
            boost::hash_combine(hash_, param_hash);
        }
        return hash_;
    }

    std::string scalar_expression_t::to_string_impl() const {
        std::stringstream stream;
        stream << this;
        return stream.str();
    }

    bool scalar_expression_t::equal_impl(const expression_i* rhs) const {
        auto* other = static_cast<const scalar_expression_t*>(rhs);
        auto same_param = [](const param_storage& lhs, const param_storage& rhs_param) {
            if (is_expr(lhs) && is_expr(rhs_param)) {
                return bool(expression_equal{}(as_expr(lhs), as_expr(rhs_param)));
            }
            return lhs == rhs_param;
        };
        return type_ == other->type_ && key() == other->key() && params_.size() == other->params_.size() &&
               std::equal(params_.begin(), params_.end(), other->params_.begin(), same_param);
    }

    scalar_expression_ptr
    make_scalar_expression(std::pmr::memory_resource* resource, scalar_type type, const key_t& key) {
        return new scalar_expression_t(resource, type, key);
    }

    scalar_expression_ptr make_scalar_expression(std::pmr::memory_resource* resource, scalar_type type) {
        return make_scalar_expression(resource, type, key_t{resource});
    }

    scalar_expression_ptr make_scalar_expression(std::pmr::memory_resource* resource,
                                                 scalar_type type,
                                                 const key_t& key,
                                                 const key_t& field) {
        auto expr = make_scalar_expression(resource, type, key);
        expr->append_param(field);
        return expr;
    }

    const scalar_expression_t* aggregate_filter_of(const std::pmr::vector<param_storage>& args) {
        if (args.empty() || !std::holds_alternative<expression_ptr>(args.back())) {
            return nullptr;
        }
        const auto& last = std::get<expression_ptr>(args.back());
        if (last == nullptr || last->group() != expression_group::scalar) {
            return nullptr;
        }
        const auto* scalar = static_cast<const scalar_expression_t*>(last.get());
        return scalar->type() == scalar_type::aggregate_filter ? scalar : nullptr;
    }

    size_t function_argument_count(const std::pmr::vector<param_storage>& args) {
        return aggregate_filter_of(args) == nullptr ? args.size() : args.size() - 1;
    }

    scalar_type get_scalar_type(const std::string& key) {
        if (key.empty()) {
            return scalar_type::invalid;
        } else if (key == "get_field") {
            return scalar_type::get_field;
        } else if (key == "group_field") {
            return scalar_type::group_field;
        } else if (key == "add") {
            return scalar_type::add;
        } else if (key == "subtract") {
            return scalar_type::subtract;
        } else if (key == "multiply") {
            return scalar_type::multiply;
        } else if (key == "divide") {
            return scalar_type::divide;
        } else if (key == "mod") {
            return scalar_type::mod;
        } else if (key == "case_expr") {
            return scalar_type::case_expr;
        } else if (key == "coalesce") {
            return scalar_type::coalesce;
        } else if (key == "case_when") {
            return scalar_type::case_when;
        } else if (key == "unary_minus") {
            return scalar_type::unary_minus;
        } else {
            return scalar_type::invalid;
        }
    }

    bool is_scalar_type(const std::string& key) { return get_scalar_type(key) != scalar_type::invalid; }

} // namespace components::expressions