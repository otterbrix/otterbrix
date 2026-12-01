#include <catch2/catch_test_macros.hpp>

#include <components/casts/default_casts.hpp>
#include <core/pmr.hpp>
#include <services/dispatcher/resolve_function.hpp>

#include <algorithm>
#include <span>

using namespace services::dispatcher;
using components::types::complex_logical_type;
using components::types::logical_type;

namespace {
    // The ONE arena this file allocates on (no process-global resource) — refusal
    // messages, cast registry, argument vectors alike.
    std::pmr::memory_resource* test_arena() {
        static core::pmr::otterbrix_resource arena;
        return &arena;
    }

    // create_decimal reports an out-of-window (width, scale) through core::error_t now,
    // instead of an assert that vanished under NDEBUG. Every literal these tests use is
    // inside the window, so the helper checks the result and hands back the type.
    components::types::complex_logical_type make_decimal(uint8_t width, uint8_t scale, std::string alias = "") {
        auto created =
            components::types::complex_logical_type::create_decimal(test_arena(), width, scale, std::move(alias));
        REQUIRE_FALSE(created.has_error());
        return std::move(created.value());
    }
} // namespace

namespace {

    std::pmr::memory_resource* resource() { return test_arena(); }

    const components::casts::cast_registry_t& casts() {
        // Constructed after test_arena()'s own static, so it is destroyed BEFORE the arena it
        // allocated from -- the order a registry holding arena memory needs.
        static components::casts::cast_registry_t registry{test_arena()};
        [[maybe_unused]] static const bool loaded = [] {
            components::casts::register_default_casts(registry);
            return true;
        }();
        return registry;
    }

    const components::compute::function_registry_t& functions() {
        static components::compute::function_registry_t registry(resource());
        [[maybe_unused]] static const bool loaded = [] {
            components::compute::register_default_functions(registry);
            return true;
        }();
        return registry;
    }

    std::pmr::vector<complex_logical_type> args(std::initializer_list<logical_type> types) {
        std::pmr::vector<complex_logical_type> out(resource());
        for (auto type : types) {
            out.emplace_back(type);
        }
        return out;
    }

    components::compute::function_types_mask any_kind() {
        return components::compute::create_mask(components::compute::function_type_t::vector,
                                                components::compute::function_type_t::aggregate,
                                                components::compute::function_type_t::expand);
    }

    core::error_t no_exec(components::compute::kernel_context&,
                          const components::vector::data_chunk_t&,
                          components::vector::vector_t&) {
        return core::error_t::no_error();
    }

    // A two-argument function "pick" with one overload per entry of `overloads`.
    core::result_wrapper_t<resolved_function_t>
    resolve_overloaded(std::initializer_list<std::pair<logical_type, logical_type>> overloads,
                       std::initializer_list<logical_type> types) {
        using namespace components::compute;
        function_registry_t registry(resource());
        auto function = core::pmr::make_polymorphic_unique<vector_function>(resource(),
                                                                            "pick",
                                                                            arity::binary(),
                                                                            function_doc{resource()},
                                                                            overloads.size(),
                                                                            volatility_t::immutable);
        for (const auto& [first, second] : overloads) {
            kernel_signature_t signature(function_type_t::vector,
                                         {parameter_type::exact(first), parameter_type::exact(second)},
                                         {output_type::fixed(logical_type::BOOLEAN)});
            REQUIRE_FALSE(
                function->add_kernel(resource(), vector_kernel(std::move(signature), no_exec)).contains_error());
        }
        REQUIRE_FALSE(registry.add_function(std::move(function)).has_error());
        auto arguments = args(types);
        return resolve_function(resource(),
                                casts(),
                                registry,
                                function_qualified_name_t{core::function_name_t{"pick"}},
                                arguments,
                                any_kind(),
                                components::compute::function_scope_t{},
                                {});
    }

    core::result_wrapper_t<resolved_function_t> resolve(std::string_view name,
                                                        std::initializer_list<logical_type> types) {
        auto arguments = args(types);
        return resolve_function(resource(),
                                casts(),
                                functions(),
                                function_qualified_name_t{core::function_name_t{std::string{name}}},
                                arguments,
                                any_kind(),
                                components::compute::function_scope_t{},
                                {});
    }

} // namespace

TEST_CASE("dispatcher::resolve_function: an exact fit needs no casts") {
    auto resolved = resolve("substring", {logical_type::TEXT, logical_type::BIGINT});
    REQUIRE_FALSE(resolved.has_error());
    REQUIRE(resolved.value().arguments.size() == 2);
    REQUIRE_FALSE(resolved.value().arguments[0].cast);
    REQUIRE_FALSE(resolved.value().arguments[1].cast);
    REQUIRE(resolved.value().result.type() == logical_type::TEXT);
}

// The parameter is BIGINT, so an INTEGER argument has to be converted -- under the old
// matcher model it merely "matched" and the kernel widened it per row instead.
TEST_CASE("dispatcher::resolve_function: a narrower argument gets a cast to the parameter") {
    auto resolved = resolve("substring", {logical_type::TEXT, logical_type::INTEGER});
    REQUIRE_FALSE(resolved.has_error());
    REQUIRE_FALSE(resolved.value().arguments[0].cast);
    REQUIRE(resolved.value().arguments[1].cast);
    REQUIRE(resolved.value().arguments[1].target.type() == logical_type::BIGINT);
}

TEST_CASE("dispatcher::resolve_function: an untyped NULL fits any parameter without a cast") {
    auto resolved = resolve("substring", {logical_type::NA, logical_type::BIGINT});
    REQUIRE_FALSE(resolved.has_error());
    REQUIRE_FALSE(resolved.value().arguments[0].cast);
    REQUIRE(resolved.value().arguments[0].target.type() == logical_type::TEXT);
}

TEST_CASE("dispatcher::resolve_function: arity picks between overloads of one name") {
    auto two = resolve("substring", {logical_type::TEXT, logical_type::BIGINT});
    auto three = resolve("substring", {logical_type::TEXT, logical_type::BIGINT, logical_type::BIGINT});
    REQUIRE_FALSE(two.has_error());
    REQUIRE_FALSE(three.has_error());
    REQUIRE(three.value().arguments.size() == 3);

    auto four =
        resolve("substring", {logical_type::TEXT, logical_type::BIGINT, logical_type::BIGINT, logical_type::BIGINT});
    REQUIRE(four.has_error());
}

// A variable with no admissible list is anyelement: it takes the argument type as-is and
// the return type follows it.
TEST_CASE("dispatcher::resolve_function: an unconstrained variable adopts the argument type") {
    auto integer = resolve("min", {logical_type::INTEGER});
    REQUIRE_FALSE(integer.has_error());
    REQUIRE_FALSE(integer.value().arguments[0].cast);
    REQUIRE(integer.value().result.type() == logical_type::INTEGER);

    auto text = resolve("max", {logical_type::TEXT});
    REQUIRE_FALSE(text.has_error());
    REQUIRE_FALSE(text.value().arguments[0].cast);
    REQUIRE(text.value().result.type() == logical_type::TEXT);

    // Even a type no cast reaches works, because nothing has to be converted.
    auto date = resolve("min", {logical_type::DATE});
    REQUIRE_FALSE(date.has_error());
    REQUIRE(date.value().result.type() == logical_type::DATE);
}

TEST_CASE("dispatcher::resolve_function: a restricted variable admits its domain and rejects outside it") {
    auto integer = resolve("sum", {logical_type::INTEGER});
    REQUIRE_FALSE(integer.has_error());
    REQUIRE_FALSE(integer.value().arguments[0].cast);
    REQUIRE(integer.value().result.type() == logical_type::BIGINT);

    // DATE is not summable, and BOOLEAN was removed from the domain because
    // sum_operator_t accumulates into a bool, making SUM(bool) a logical OR.
    REQUIRE(resolve("sum", {logical_type::DATE}).has_error());
    REQUIRE(resolve("sum", {logical_type::BOOLEAN}).has_error());
}

TEST_CASE("dispatcher::resolve_function: the function decides its own return type") {
    // length returns BIGINT regardless of its argument.
    auto resolved = resolve("length", {logical_type::TEXT});
    REQUIRE_FALSE(resolved.has_error());
    REQUIRE(resolved.value().result.type() == logical_type::BIGINT);

    // count returns UBIGINT, and has a zero-argument overload for COUNT(*).
    auto counted = resolve("count", {logical_type::TEXT});
    REQUIRE_FALSE(counted.has_error());
    REQUIRE(counted.value().result.type() == logical_type::UBIGINT);

    std::pmr::vector<complex_logical_type> none(resource());
    auto star = resolve_function(resource(),
                                 casts(),
                                 functions(),
                                 function_qualified_name_t{core::function_name_t{"count"}},
                                 none,
                                 any_kind(),
                                 components::compute::function_scope_t{},
                                 {});
    REQUIRE_FALSE(star.has_error());
    REQUIRE(star.value().result.type() == logical_type::UBIGINT);
}

TEST_CASE("dispatcher::resolve_function: an unknown name and a non-viable call report differently") {
    auto unknown = resolve("no_such_function", {logical_type::BIGINT});
    REQUIRE(unknown.has_error());
    REQUIRE(unknown.error().type == core::error_code_t::unrecognized_function);

    auto wrong = resolve("substring", {logical_type::BIGINT, logical_type::BIGINT});
    REQUIRE(wrong.has_error());
    REQUIRE(wrong.error().type == core::error_code_t::unrecognized_function);
}

TEST_CASE("dispatcher::resolve_function: mergeable rides along from the matched function") {
    auto resolved = resolve("sum", {logical_type::BIGINT});
    REQUIRE_FALSE(resolved.has_error());
    REQUIRE(resolved.value().mergeable);
}

// A DECIMAL entry in the domain carries no width/scale, so it stands for the whole family:
// the argument keeps its own parameters and nothing is converted.
TEST_CASE("dispatcher::resolve_function: a family entry keeps the argument's parameters") {
    auto decimal = make_decimal(10, 2);
    std::pmr::vector<complex_logical_type> arguments(resource());
    arguments.emplace_back(decimal);

    auto resolved = resolve_function(resource(),
                                     casts(),
                                     functions(),
                                     function_qualified_name_t{core::function_name_t{"sum"}},
                                     arguments,
                                     any_kind(),
                                     components::compute::function_scope_t{},
                                     {});
    REQUIRE_FALSE(resolved.has_error());
    REQUIRE_FALSE(resolved.value().arguments[0].cast);
    REQUIRE(resolved.value().arguments[0].target == decimal);
    REQUIRE(resolved.value().result == make_decimal(38, 2));
}

// Which kinds of function a clause accepts is decided by the clause. An aggregate cannot be
// evaluated before grouping, so WHERE takes only scalar functions; the aggregate slot of a
// GROUP BY is the mirror image and takes nothing else.
TEST_CASE("dispatcher::resolve_function: the clause decides which function kinds are allowed") {
    const auto scalar_only = components::compute::create_mask(components::compute::function_type_t::vector);
    const auto aggregate_only = components::compute::create_mask(components::compute::function_type_t::aggregate);

    auto integer = args({logical_type::BIGINT});
    auto text = args({logical_type::TEXT});

    auto sum_in_where = resolve_function(resource(),
                                         casts(),
                                         functions(),
                                         function_qualified_name_t{core::function_name_t{"sum"}},
                                         integer,
                                         scalar_only,
                                         components::compute::function_scope_t{},
                                         {});
    REQUIRE(sum_in_where.has_error());
    REQUIRE(sum_in_where.error().type == core::error_code_t::grouping_error);

    auto length_in_aggregate = resolve_function(resource(),
                                                casts(),
                                                functions(),
                                                function_qualified_name_t{core::function_name_t{"length"}},
                                                text,
                                                aggregate_only,
                                                components::compute::function_scope_t{},
                                                {});
    REQUIRE(length_in_aggregate.has_error());

    // Each is fine in the clause that accepts it.
    REQUIRE_FALSE(resolve_function(resource(),
                                   casts(),
                                   functions(),
                                   function_qualified_name_t{core::function_name_t{"sum"}},
                                   integer,
                                   aggregate_only,
                                   components::compute::function_scope_t{},
                                   {})
                      .has_error());
    REQUIRE_FALSE(resolve_function(resource(),
                                   casts(),
                                   functions(),
                                   function_qualified_name_t{core::function_name_t{"length"}},
                                   text,
                                   scalar_only,
                                   components::compute::function_scope_t{},
                                   {})
                      .has_error());
}

// abs keeps the argument's own type, including a decimal's (width, scale) and an unsigned's.
// DECIMAL must be in the domain, because decimal->double is implicit and would otherwise silently
// re-target to DOUBLE while the kernel returns a decimal; the unsigned types must be in it for the
// same class of reason -- absent, they are reached by WIDENING into a signed type, which converts
// a value that was already its own magnitude and returns a wider column than was asked for.
TEST_CASE("dispatcher::resolve_function: abs resolves per argument type") {
    auto integer = resolve("abs", {logical_type::INTEGER});
    REQUIRE_FALSE(integer.has_error());
    REQUIRE_FALSE(integer.value().arguments[0].cast);
    REQUIRE(integer.value().result.type() == logical_type::INTEGER);

    auto real = resolve("abs", {logical_type::DOUBLE});
    REQUIRE_FALSE(real.has_error());
    REQUIRE(real.value().result.type() == logical_type::DOUBLE);

    auto decimal = make_decimal(12, 4);
    std::pmr::vector<complex_logical_type> decimal_arg(resource());
    decimal_arg.emplace_back(decimal);
    auto scaled = resolve_function(resource(),
                                   casts(),
                                   functions(),
                                   function_qualified_name_t{core::function_name_t{"abs"}},
                                   decimal_arg,
                                   any_kind(),
                                   components::compute::function_scope_t{},
                                   {});
    REQUIRE_FALSE(scaled.has_error());
    REQUIRE_FALSE(scaled.value().arguments[0].cast);
    REQUIRE(scaled.value().result == decimal);

    // An unsigned argument is IN the domain: abs over it is the identity, so it is resolved with
    // no cast at all and keeps its own type. Widening here would have cost a conversion and a
    // wider result column to express a negation that cannot occur.
    for (auto type : {logical_type::UTINYINT,
                      logical_type::USMALLINT,
                      logical_type::UINTEGER,
                      logical_type::UBIGINT,
                      logical_type::UHUGEINT}) {
        INFO("unsigned type " << static_cast<int>(type));
        auto unsigned_arg = resolve("abs", {type});
        REQUIRE_FALSE(unsigned_arg.has_error());
        REQUIRE_FALSE(unsigned_arg.value().arguments[0].cast);
        REQUIRE(unsigned_arg.value().result.type() == type);
    }

    REQUIRE(resolve("abs", {logical_type::TEXT}).has_error());
}

// An untyped literal fits exactly only a STRING_LITERAL parameter; which other type its text is meant as is a guess,
// so it never ranks overloads -- the typed arguments do; a tie left goes to the text overload, else is ambiguous.
TEST_CASE("dispatcher::resolve_function: an untyped literal does not choose between overloads") {
    constexpr auto integer = logical_type::INTEGER;
    constexpr auto literal = logical_type::STRING_LITERAL;

    SECTION("numeric targets") {
        REQUIRE(
            resolve_overloaded({{integer, integer}, {integer, logical_type::FLOAT}}, {integer, literal}).has_error());
    }

    SECTION("a tie goes to the text target") {
        auto resolved = resolve_overloaded({{integer, integer}, {integer, logical_type::TEXT}}, {integer, literal});
        REQUIRE_FALSE(resolved.has_error());
        REQUIRE(resolved.value().arguments[1].target.type() == logical_type::TEXT);
    }

    SECTION("a literal parameter takes it as written") {
        auto resolved = resolve_overloaded({{integer, integer}, {integer, literal}}, {integer, literal});
        REQUIRE_FALSE(resolved.has_error());
        REQUIRE(resolved.value().arguments[1].target.type() == literal);
        REQUIRE_FALSE(resolved.value().arguments[1].cast);
    }

    SECTION("a single overload converts it") {
        auto resolved = resolve_overloaded({{integer, logical_type::FLOAT}}, {integer, literal});
        REQUIRE_FALSE(resolved.has_error());
        REQUIRE(resolved.value().arguments[1].target.type() == logical_type::FLOAT);
        REQUIRE(resolved.value().arguments[1].cast);
    }

    SECTION("the typed arguments decide") {
        auto resolved =
            resolve_overloaded({{logical_type::DOUBLE, logical_type::DOUBLE}, {integer, integer}}, {integer, literal});
        REQUIRE_FALSE(resolved.has_error());
        REQUIRE(resolved.value().arguments[0].target.type() == integer);
        REQUIRE(resolved.value().arguments[1].target.type() == integer);
    }
}

// PostgreSQL 18 func_select_candidate: at an unknown-typed position the string category wins a tie, so
// regexp_replace(s, p, r, NULL) is the flags form, not the start form.
TEST_CASE("dispatcher::resolve_function: an untyped NULL breaks a tie toward the string overload") {
    auto resolved =
        resolve("regexp_replace", {logical_type::TEXT, logical_type::TEXT, logical_type::TEXT, logical_type::NA});
    INFO((resolved.has_error() ? std::string{resolved.error().what} : std::string{}));
    REQUIRE_FALSE(resolved.has_error());
    REQUIRE(resolved.value().arguments.size() == 4);
    REQUIRE(resolved.value().arguments[3].target.type() == logical_type::TEXT);
    REQUIRE(resolved.value().result.type() == logical_type::TEXT);

    auto like = resolve("regexp_like", {logical_type::TEXT, logical_type::TEXT, logical_type::NA});
    INFO((like.has_error() ? std::string{like.error().what} : std::string{}));
    REQUIRE_FALSE(like.has_error());
    REQUIRE(like.value().arguments[2].target.type() == logical_type::TEXT);
}

TEST_CASE("dispatcher::resolve_function: a variadic parameter converts each of its arguments") {
    auto resolved =
        resolve("concat", {logical_type::TEXT, logical_type::INTEGER, logical_type::NA, logical_type::DATE});
    INFO((resolved.has_error() ? std::string{resolved.error().what} : std::string{}));
    REQUIRE_FALSE(resolved.has_error());
    REQUIRE(resolved.value().arguments.size() == 4);
    for (const auto& argument : resolved.value().arguments) {
        CHECK(argument.target.type() == logical_type::TEXT);
    }
    CHECK_FALSE(static_cast<bool>(resolved.value().arguments[0].cast));
    CHECK(static_cast<bool>(resolved.value().arguments[1].cast));

    CHECK(resolve("concat", {}).has_error());
    CHECK(resolve("concat_ws", {logical_type::TEXT}).has_error());
    // The separator is a plain text parameter: it converts nothing.
    CHECK(resolve("concat_ws", {logical_type::INTEGER, logical_type::TEXT}).has_error());
}

TEST_CASE("dispatcher::resolve_function: a fixed signature is preferred to a variadic one") {
    using namespace components::compute;
    for (const bool fixed_first : {true, false}) {
        INFO("fixed first: " << fixed_first);
        function_registry_t registry(resource());
        auto function = core::pmr::make_polymorphic_unique<vector_function>(resource(),
                                                                            "pick",
                                                                            arity::var_args(1),
                                                                            function_doc{resource()},
                                                                            size_t{2},
                                                                            volatility_t::immutable);
        for (const bool variadic : {fixed_first ? false : true, fixed_first ? true : false}) {
            kernel_signature_t signature(function_type_t::vector,
                                         {parameter_type::exact(logical_type::TEXT)},
                                         {output_type::fixed(logical_type::BOOLEAN)},
                                         variadic);
            REQUIRE_FALSE(
                function->add_kernel(resource(), vector_kernel(std::move(signature), no_exec)).contains_error());
        }
        auto added = registry.add_function(std::move(function));
        REQUIRE_FALSE(added.has_error());
        const size_t fixed_index = fixed_first ? 0 : 1;
        for (const size_t count : {size_t{1}, size_t{2}}) {
            std::pmr::vector<complex_logical_type> arguments(count,
                                                             complex_logical_type{logical_type::TEXT},
                                                             resource());
            auto resolved = resolve_function(resource(),
                                             casts(),
                                             registry,
                                             function_qualified_name_t{core::function_name_t{"pick"}},
                                             arguments,
                                             any_kind(),
                                             function_scope_t{},
                                             {});
            INFO((resolved.has_error() ? std::string{resolved.error().what} : std::string{}));
            REQUIRE_FALSE(resolved.has_error());
            CHECK(resolved.value().pin.signature == (count == 1 ? fixed_index : 1 - fixed_index));
        }
    }
}

TEST_CASE("dispatcher::resolve_function: an internal builtin resolves only for a call that pins it") {
    const auto* row = std::find_if(components::compute::DEFAULT_FUNCTIONS.begin(),
                                   components::compute::DEFAULT_FUNCTIONS.end(),
                                   [](const auto& entry) { return entry.first == "like_match"; });
    REQUIRE(row != components::compute::DEFAULT_FUNCTIONS.end());

    const std::initializer_list<logical_type> mode_call{logical_type::TEXT, logical_type::TEXT, logical_type::UTINYINT};
    auto unpinned = resolve("like_match", mode_call);
    REQUIRE(unpinned.has_error());
    REQUIRE(unpinned.error().type == core::error_code_t::unrecognized_function);

    auto arguments = args(mode_call);
    const components::compute::function_pin_t pin{row->second, 0};
    auto pinned = resolve_function(resource(),
                                   casts(),
                                   functions(),
                                   function_qualified_name_t{core::function_name_t{"like_match"}},
                                   arguments,
                                   any_kind(),
                                   components::compute::function_scope_t{},
                                   std::span<const components::compute::function_pin_t>{&pin, 1});
    INFO((pinned.has_error() ? std::string{pinned.error().what} : std::string{}));
    REQUIRE_FALSE(pinned.has_error());
    REQUIRE(pinned.value().pin.uid == row->second);
    REQUIRE(pinned.value().result.type() == logical_type::BOOLEAN);

    auto mode_through_regexp_like = resolve("regexp_like", mode_call);
    REQUIRE(mode_through_regexp_like.has_error());
}
