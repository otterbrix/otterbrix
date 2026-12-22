#include <catch2/catch_test_macros.hpp>

#include <components/catalog/information_schema.hpp>
#include <components/catalog/proc_arguments.hpp>
#include <components/compute/function.hpp>

#include <algorithm>
#include <string>
#include <utility>
#include <vector>

using namespace components;
using catalog::oid_t;
using compute::parameter_type;
using types::complex_logical_type;
using types::logical_type;
namespace wk = catalog::well_known_oid;

namespace {

    compute::kernel_signature_t signature_of(std::pmr::memory_resource* resource,
                                             std::pmr::vector<parameter_type> parameters,
                                             bool variadic = false) {
        std::pmr::vector<compute::output_type> outputs{resource};
        outputs.push_back(compute::output_type::fixed(logical_type::BIGINT));
        return compute::kernel_signature_t{compute::function_type_t::vector,
                                           std::move(parameters),
                                           std::move(outputs),
                                           variadic};
    }

    std::vector<std::vector<oid_t>> argument_lists(std::pmr::memory_resource* resource,
                                                   const compute::kernel_signature_t& signature) {
        auto expanded = catalog::expand_proc_arguments(resource, signature);
        REQUIRE_FALSE(expanded.has_error());
        std::vector<std::vector<oid_t>> out;
        for (const auto& row : expanded.value()) {
            out.emplace_back(row.proargtypes.begin(), row.proargtypes.end());
        }
        return out;
    }

    std::pmr::vector<complex_logical_type> types_of(std::pmr::memory_resource* resource,
                                                    std::initializer_list<logical_type> types) {
        std::pmr::vector<complex_logical_type> out{resource};
        for (const auto type : types) {
            out.emplace_back(type);
        }
        return out;
    }

} // namespace

TEST_CASE("components::catalog::proc_arguments::rules") {
    std::pmr::synchronized_pool_resource resource;
    using lists = std::vector<std::vector<oid_t>>;

    SECTION("exact types") {
        const auto signature =
            signature_of(&resource,
                         {parameter_type::exact(logical_type::TEXT), parameter_type::exact(logical_type::INTEGER)});
        CHECK(argument_lists(&resource, signature) == lists{{wk::string_type, wk::int32_type}});
    }

    SECTION("a constrained variable is each of its types, every position together") {
        const auto signature = signature_of(
            &resource,
            {parameter_type::variable(0, types_of(&resource, {logical_type::INTEGER, logical_type::BIGINT})),
             parameter_type::variable(0, types_of(&resource, {logical_type::INTEGER, logical_type::BIGINT})),
             parameter_type::variable(1, types_of(&resource, {logical_type::TEXT, logical_type::DOUBLE}))});
        CHECK(argument_lists(&resource, signature) == lists{{wk::int32_type, wk::int32_type, wk::string_type},
                                                            {wk::int32_type, wk::int32_type, wk::float64_type},
                                                            {wk::int64_type, wk::int64_type, wk::string_type},
                                                            {wk::int64_type, wk::int64_type, wk::float64_type}});
    }

    SECTION("an array of a constrained variable is the array of each type") {
        const auto signature = signature_of(
            &resource,
            {parameter_type::array_of(0),
             parameter_type::variable(0, types_of(&resource, {logical_type::INTEGER, logical_type::TEXT}))});
        CHECK(argument_lists(&resource, signature) ==
              lists{{wk::int32_array_type, wk::int32_type}, {wk::string_array_type, wk::string_type}});
    }

    SECTION("unconstrained variables are polymorphic pseudo-types") {
        const auto tied = signature_of(&resource, {parameter_type::array_of(0), parameter_type::variable(0)});
        CHECK(argument_lists(&resource, tied) == lists{{wk::anyarray_pseudo_type, wk::anyelement_pseudo_type}});
        const auto two_families = signature_of(&resource,
                                               {parameter_type::variable(0),
                                                parameter_type::variable(0),
                                                parameter_type::variable(1),
                                                parameter_type::variable(1)});
        CHECK(argument_lists(&resource, two_families) == lists{{wk::anyelement_pseudo_type,
                                                                wk::anyelement_pseudo_type,
                                                                wk::anycompatible_pseudo_type,
                                                                wk::anycompatible_pseudo_type}});
        const auto alone = signature_of(&resource, {parameter_type::variable(0)});
        CHECK(argument_lists(&resource, alone) == lists{{wk::any_pseudo_type}});
        const auto any = signature_of(&resource, {parameter_type::exact(logical_type::ANY)});
        CHECK(argument_lists(&resource, any) == lists{{wk::any_pseudo_type}});
    }

    SECTION("a variadic last parameter is an array of its element") {
        const auto text =
            signature_of(&resource,
                         {parameter_type::exact(logical_type::INTEGER), parameter_type::exact(logical_type::TEXT)},
                         true);
        auto expanded = catalog::expand_proc_arguments(&resource, text);
        REQUIRE_FALSE(expanded.has_error());
        REQUIRE(expanded.value().size() == 1);
        CHECK(expanded.value().front().provariadic == wk::string_type);
        CHECK(std::vector<oid_t>(expanded.value().front().proargtypes.begin(),
                                 expanded.value().front().proargtypes.end()) ==
              std::vector<oid_t>{wk::int32_type, wk::string_array_type});
        const auto any = signature_of(&resource, {parameter_type::exact(logical_type::ANY)}, true);
        CHECK(argument_lists(&resource, any) == lists{{wk::any_pseudo_type}});
    }
}

// Every built-in has pg_proc rows: none takes a type pg_type cannot name, one name never lists an argument list twice,
// and the rows' oids, numbered from FIRST_BUILTIN_PROC_OID, stay clear of the pg_catalog views and of user oids.
TEST_CASE("components::catalog::proc_arguments::builtins") {
    std::pmr::synchronized_pool_resource resource;
    compute::function_registry_t registry(&resource);
    compute::register_default_functions(registry);
    for (const auto& [name, uid] : registry.get_functions()) {
        const auto* function = registry.get_function(uid);
        REQUIRE(function != nullptr);
        for (const auto& signature : function->get_signatures()) {
            auto expanded = catalog::expand_proc_arguments(&resource, signature);
            INFO(name << ": " << (expanded.has_error() ? expanded.error().what.c_str() : ""));
            CHECK_FALSE(expanded.has_error());
        }
    }

    auto procs = catalog::builtin_procs(&resource);
    REQUIRE_FALSE(procs.has_error());
    REQUIRE(procs.value().size() == compute::DEFAULT_FUNCTIONS.size());
    std::size_t rows = 0;
    std::vector<std::pair<std::string, std::vector<oid_t>>> seen;
    for (const auto& proc : procs.value()) {
        for (const auto& row : proc.rows) {
            ++rows;
            std::pair<std::string, std::vector<oid_t>> key{
                proc.name,
                std::vector<oid_t>(row.arguments.proargtypes.begin(), row.arguments.proargtypes.end())};
            INFO(proc.name);
            CHECK(std::find(seen.begin(), seen.end(), key) == seen.end());
            seen.push_back(std::move(key));
        }
    }
    CHECK(rows > compute::DEFAULT_FUNCTIONS.size());

    // The parameters the executor binds are none of the row's: pg_typeof("any"), format_type(oid, bigint).
    const auto rows_of = [&](std::string_view name) -> const std::pmr::vector<catalog::proc_row_t>& {
        const auto found = std::find_if(procs.value().begin(), procs.value().end(), [name](const auto& proc) {
            return proc.name == name;
        });
        REQUIRE(found != procs.value().end());
        return found->rows;
    };
    const auto& type_of = rows_of("pg_typeof");
    REQUIRE(type_of.size() == 1);
    CHECK(type_of.front().signature.pronargs == 1);
    CHECK(type_of.front().arguments.proargtypes ==
          std::pmr::vector<oid_t>{{catalog::well_known_oid::any_pseudo_type}, &resource});
    const auto& format = rows_of("format_type");
    REQUIRE(format.size() == 1);
    CHECK(format.front().signature.pronargs == 2);
    CHECK(format.front().arguments.proargtypes.size() == 2);
    const auto number = [](oid_t oid) { return static_cast<std::size_t>(static_cast<unsigned>(oid)); };
    CHECK(number(catalog::FIRST_PG_CATALOG_VIEW_OID) + catalog::pg_catalog_view_oid_demand() <=
          number(catalog::FIRST_BUILTIN_PROC_OID));
    CHECK(number(catalog::FIRST_BUILTIN_PROC_OID) + rows <= number(catalog::FIRST_USER_OID));
}
