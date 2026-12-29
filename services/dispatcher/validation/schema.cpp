#include "schema.hpp"

#include <algorithm>
#include <cassert>
#include <cstdlib>
#include <list>
#include <source_location>
#include <string>
#include <utility>

namespace services::dispatcher::validation {
    using namespace components::types;
    using namespace components::expressions;

    namespace {
        struct type_match_t {
            column_path path;
            const complex_logical_type* type;
            size_t key_order;
        };

        [[nodiscard]] core::error_t ambiguous_key(std::pmr::memory_resource* resource,
                                                  const components::expressions::key_t& key,
                                                  std::source_location location = std::source_location::current()) {
            return core::error_t(
                core::error_code_t::ambiguous_column,
                std::pmr::string{"path: \'" + key.as_string() + "\' is ambiguous. Use aliases or full path", resource},
                location);
        }

        // PostgreSQL's wording for SQLSTATE 42703: `column "c" does not exist` for a bare name,
        // `column t.c does not exist` when the key names its relation.
        [[nodiscard]] core::error_t undefined_column(std::pmr::memory_resource* resource,
                                                     const components::expressions::key_t& key) {
            std::pmr::string message{"column ", resource};
            if (key.has_qualifier()) {
                message += key.qualifier();
                message += ".";
                message += key.as_string();
            } else {
                message += "\"";
                message += key.as_string();
                message += "\"";
            }
            message += " does not exist";
            return core::error_t(core::error_code_t::undefined_column, std::move(message));
        }
    } // namespace

    named_schema merge_schemas(std::pmr::memory_resource* resource, named_schema lhs, named_schema rhs) {
        named_schema merged(resource);
        merged.reserve(lhs.size() + rhs.size());
        for (auto&& type : lhs) {
            merged.emplace_back(std::move(type));
        }
        for (auto&& type : rhs) {
            merged.emplace_back(std::move(type));
        }
        return merged;
    }

    bool of_relation(const type_from_t& column, source_element_id_t relation) {
        return column.source_element == relation ||
               std::find(column.joined_inputs.begin(), column.joined_inputs.end(), relation) !=
                   column.joined_inputs.end();
    }

    static core::result_wrapper_t<type_paths>
    find_types_in(std::pmr::memory_resource* resource, components::expressions::key_t& key, const named_schema& schema);

    core::result_wrapper_t<type_paths> find_types(std::pmr::memory_resource* resource,
                                                  components::expressions::key_t& key,
                                                  const named_schema& schema,
                                                  column_uses_t* uses) {
        if (key.storage().empty()) {
            return core::error_t(core::error_code_t::internal_error,
                                 std::pmr::string{"key has empty storage: " + key.as_string(), resource});
        }
        auto found = find_types_in(resource, key, schema);
        if (uses != nullptr && !found.has_error()) {
            for (const auto& type_path : found.value()) {
                if (type_path.path.empty() || type_path.path.front() >= schema.size()) {
                    continue;
                }
                const auto& column = schema[type_path.path.front()];
                if (column.origin.table_oid != components::catalog::INVALID_OID) {
                    uses->push_back(column.origin);
                }
            }
        }
        return found;
    }

    static core::result_wrapper_t<type_paths> find_types_in(std::pmr::memory_resource* resource,
                                                            components::expressions::key_t& key,
                                                            const named_schema& schema) {
        assert(!key.storage().empty());
        type_paths result{resource};
        if (key.storage()[0] == "*") {
            for (size_t i = 0; i < schema.size(); i++) {
                result.emplace_back(type_path_t{column_path{{i}, resource}, schema[i].type});
            }
            return result;
        }

        const auto source_element = key.source_element();
        auto in_relation = [source_element](const type_from_t& entry, const std::pmr::string& relation) {
            return source_element != NO_SOURCE_ELEMENT ? of_relation(entry, source_element)
                                                       : core::pmr::operator==(entry.result_alias, relation);
        };
        if (key.storage().size() >= 2 && key.storage().back() == "*") {
            const auto& table_part = key.storage()[key.storage().size() - 2];
            for (size_t i = 0; i < schema.size(); i++) {
                if (in_relation(schema[i], table_part)) {
                    result.emplace_back(type_path_t{column_path{{i}, resource}, schema[i].type});
                }
            }
            if (!result.empty()) {
                key.set_path(result.front().path);
                return result;
            }
        }
        components::expressions::key_t truncated_key = key;
        if (truncated_key.storage().back() == "*") {
            truncated_key.storage().resize(truncated_key.storage().size() - 1);
        }
        std::pmr::list<type_match_t> matches(resource);
        // A qualified reference (m.v), or a USING column naming its join input, resolves against that one relation.
        const bool names_relation = source_element != NO_SOURCE_ELEMENT || truncated_key.has_qualifier();
        if (names_relation) {
            for (size_t i = 0; i < schema.size(); i++) {
                if (in_relation(schema[i], truncated_key.qualifier()) &&
                    core::pmr::operator==(schema[i].type.alias(), truncated_key.storage()[0])) {
                    matches.emplace_back(type_match_t{column_path{{i}, resource}, &schema[i].type, 1});
                }
            }
        }
        // Unqualified, or a qualifier unknown to this schema, falls through to by-name matching: a
        // sub-plan's schema carries the derived table's alias, so a reference against the inner
        // relation's own name ('inner_t.k' vs. schema alias 'sub') matches nothing here, and raw
        // node_data inputs carry no alias at all.
        // A qualifier the schema does know but with no such column is a hard miss, not a fallback to
        // a same-named column elsewhere. schema_knows_qualifier is computed once, before the loop, so
        // per-iteration matches.empty() checks can't stop at the first hit and hide ambiguity.
        const bool schema_knows_qualifier =
            names_relation &&
            std::any_of(schema.begin(), schema.end(), [&in_relation, &truncated_key](const type_from_t& entry) {
                return in_relation(entry, truncated_key.qualifier());
            });
        const bool match_by_name = matches.empty() && !schema_knows_qualifier;
        for (size_t i = 0; match_by_name && i < schema.size(); i++) {
            if (truncated_key.storage().size() > 2 &&
                core::pmr::operator==(schema[i].result_alias, truncated_key.storage()[1]) &&
                core::pmr::operator==(schema[i].type.alias(), truncated_key.storage()[2])) {
                matches.emplace_back(type_match_t{column_path{{i}, resource}, &schema[i].type, 3});
            } else if (truncated_key.storage().size() > 1 &&
                       core::pmr::operator==(schema[i].result_alias, truncated_key.storage()[0]) &&
                       core::pmr::operator==(schema[i].type.alias(), truncated_key.storage()[1])) {
                matches.emplace_back(type_match_t{column_path{{i}, resource}, &schema[i].type, 2});
            } else if (core::pmr::operator==(schema[i].type.alias(), truncated_key.storage()[0])) {
                matches.emplace_back(type_match_t{column_path{{i}, resource}, &schema[i].type, 1});
            }
        }

        while (!matches.empty()) {
            auto it = matches.begin();
            auto next_it = std::next(it);
            if (truncated_key.storage().size() > it->key_order) {
                if (it->type->type() == logical_type::STRUCT) {
                    for (size_t i = 0; i < it->type->child_types().size(); i++) {
                        const auto& child = it->type->child_types()[i];
                        if (core::pmr::operator==(child.alias(), truncated_key.storage()[it->key_order])) {
                            column_path path = it->path;
                            path.emplace_back(i);
                            matches.emplace(next_it, type_match_t{std::move(path), &child, it->key_order + 1});
                        }
                    }
                } else if (it->type->type() == logical_type::ARRAY) {
                    auto arr_type_ext = static_cast<array_logical_type_extension*>(it->type->extension());
                    // atoll: never throws on a bad argument, and a 0 index is invalid anyway.
                    auto index = std::atoll(truncated_key.storage()[it->key_order].c_str());
                    if (index <= 0 || static_cast<size_t>(index) > arr_type_ext->size()) {
                        matches.erase(it);
                        continue;
                    }
                    column_path path = it->path;
                    path.emplace_back(index - 1);
                    matches.emplace(next_it, type_match_t{std::move(path), &it->type->child_type(), it->key_order + 1});
                } else if (it->type->type() == logical_type::LIST) {
                    auto index = std::atoll(truncated_key.storage()[it->key_order].c_str());
                    // list has no fixed size, so there is no upper bound to check here.
                    if (index <= 0) {
                        matches.erase(it);
                        continue;
                    }
                    column_path path = it->path;
                    path.emplace_back(index - 1);
                    matches.emplace(next_it, type_match_t{std::move(path), &it->type->child_type(), it->key_order + 1});
                }
            } else {
                result.emplace_back(type_path_t{std::move(it->path), *it->type});
            }
            matches.erase(it);
        }

        // Variant-select: among same-named multi-type-field matches, keep only the one whose
        // physical type matches the requested cast; empty falls through to "not found" below.
        if (key.is_variant_select() && key.has_cast_type()) {
            const auto want = key.cast_type().type();
            type_paths filtered{resource};
            for (auto& tp : result) {
                if (tp.type.type() == want) {
                    filtered.push_back(std::move(tp));
                }
            }
            result = std::move(filtered);
        }

        if (result.size() > 1) {
            if (truncated_key.has_cast_type()) {
                auto cast_lt = truncated_key.cast_type().type();
                type_paths filtered{resource};
                for (auto& tp : result) {
                    if (tp.type.type() == cast_lt) {
                        filtered.emplace_back(std::move(tp));
                        break;
                    }
                }
                result = std::move(filtered);
            }
            // A key that carries a source element names a column OF that source: namesakes the row
            // holds from other sources never capture it (the same word the two-schema path keeps).
            if (key.source_element() != NO_SOURCE_ELEMENT && result.size() > 1) {
                type_paths own;
                own.reserve(result.size());
                for (const auto& candidate : result) {
                    if (candidate.path.empty() || candidate.path.front() >= schema.size()) {
                        continue;
                    }
                    if (of_relation(schema[candidate.path.front()], key.source_element())) {
                        own.push_back(candidate);
                    }
                }
                if (!own.empty()) {
                    result = std::move(own);
                }
            }
            if (result.size() > 1) {
                return ambiguous_key(resource, truncated_key);
            }
        }
        if (!result.empty()) {
            if (key.storage().back() == "*") {
                if (!result.front().type.is_nested()) {
                    return core::error_t(core::error_code_t::wrong_object_type,
                                         std::pmr::string{"path: \'" + truncated_key.as_string() +
                                                              "\' is not nested, and \'*\' can not be applied",
                                                          resource});
                }
                if (result.front().type.type() == logical_type::LIST) {
                    return core::error_t(core::error_code_t::wrong_object_type,
                                         std::pmr::string{"path: \'" + truncated_key.as_string() +
                                                              "\' is a list type, and \'*\' can not be applied",
                                                          resource});
                }
                if (result.front().type.type() == logical_type::STRUCT) {
                    auto parent_type = std::move(result[0]);
                    result.clear();
                    result.reserve(parent_type.type.child_types().size());
                    for (size_t i = 0; i < parent_type.type.child_types().size(); i++) {
                        column_path path = parent_type.path;
                        path.emplace_back(i);
                        result.emplace_back(type_path_t{std::move(path), parent_type.type.child_types()[i]});
                    }
                } else {
                    auto parent_type = std::move(result[0]);
                    auto arr_type_ext = static_cast<array_logical_type_extension*>(parent_type.type.extension());
                    result.clear();
                    result.reserve(arr_type_ext->size());
                    for (size_t i = 0; i < arr_type_ext->size(); i++) {
                        column_path path = parent_type.path;
                        path.emplace_back(i);
                        result.emplace_back(type_path_t{std::move(path), arr_type_ext->internal_type()});
                    }
                }
            }
        }

        if (result.empty()) {
            return undefined_column(resource, key);
        }
        key.set_path(result.front().path);
        return result;
    }

    core::result_wrapper_t<type_paths> validate_key(std::pmr::memory_resource* resource,
                                                    components::expressions::key_t& key,
                                                    const named_schema* schema_left,
                                                    const named_schema* schema_right,
                                                    column_uses_t* uses) {
        if (schema_right == nullptr) {
            return find_types(resource, key, *schema_left, uses);
        }
        auto after_left = [&key, left_width = schema_left->size()](core::result_wrapper_t<type_paths> found) {
            if (found.has_error()) {
                return found;
            }
            key.path().front() += left_width;
            for (auto& type_path : found.value()) {
                type_path.path.front() += left_width;
            }
            return found;
        };
        const auto relation = key.source_element();
        auto holds_relation = [relation](const named_schema& schema) {
            return relation != NO_SOURCE_ELEMENT &&
                   std::any_of(schema.begin(), schema.end(), [relation](const type_from_t& column) {
                       return of_relation(column, relation);
                   });
        };
        if (holds_relation(*schema_left)) {
            return find_types(resource, key, *schema_left, uses);
        }
        if (holds_relation(*schema_right)) {
            return after_left(find_types(resource, key, *schema_right, uses));
        }
        // find_types sets a path, but if both left and right are valid, this will be an error and won't matter
        auto column_path_left = find_types(resource, key, *schema_left, uses);
        auto column_path_right = find_types(resource, key, *schema_right, uses);
        // TODO Stop erasing errors from right and left
        if (column_path_left.has_error() && column_path_right.has_error()) {
            if (column_path_left.error().type == core::error_code_t::ambiguous_column ||
                column_path_right.error().type == core::error_code_t::ambiguous_column) {
                return ambiguous_key(resource, key);
            }
            return undefined_column(resource, key);
        }
        if (!column_path_left.has_error() && !column_path_right.has_error()) {
            return ambiguous_key(resource, key);
        }
        if (column_path_left.has_error()) {
            return after_left(std::move(column_path_right));
        }
        return column_path_left;
    }
} // namespace services::dispatcher::validation
