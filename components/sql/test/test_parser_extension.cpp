#include <catch2/catch_test_macros.hpp>

#include <cctype>
#include <stdexcept>
#include <string>

#include <components/logical_plan/node_data.hpp>
#include <components/sql/parser/extension.hpp>
#include <components/sql/parser/parser.h>
#include <components/sql/parser/pg_functions.h>
#include <components/sql/test/parse_ok.hpp>
#include <components/sql/transformer/transformer.hpp>

#include <demo_ast.hpp>
#include <demo_extension.hpp>

using namespace components::sql::parser;

namespace {
    using demo_ext::demo_kind;

    bool is_op(const demo_ext::demo_node* node, demo_kind kind) { return node != nullptr && node->kind == kind; }

    long int_value(const demo_ext::demo_node* node) {
        REQUIRE(node != nullptr);
        REQUIRE(node->kind == demo_kind::number);
        return node->value;
    }

    demo_ext::demo_node* demo_payload(List* tree) {
        auto* root = extension_payload<demo_ext::demo_node>(tree, "demo");
        REQUIRE(root != nullptr);
        return root;
    }

    // a toy ECHO extension, accepts ECHO <integer>
    struct echo_payload {
        int64_t value;
    };

    size_t match_keyword(const std::string& query, std::string_view keyword) {
        const size_t begin = query.find_first_not_of(" \t\r\n");
        if (begin == std::string::npos || query.size() - begin < keyword.size()) {
            return std::string::npos;
        }
        for (size_t i = 0; i < keyword.size(); ++i) {
            if (std::tolower(static_cast<unsigned char>(query[begin + i])) != keyword[i]) {
                return std::string::npos;
            }
        }
        const size_t end = begin + keyword.size();
        if (end < query.size() && (std::isalnum(static_cast<unsigned char>(query[end])) || query[end] == '_')) {
            return std::string::npos;
        }
        return end;
    }

    parse_extension_result_t echo_parse(std::pmr::memory_resource* resource, const std::string& query) {
        const size_t after_kw = match_keyword(query, "echo");
        if (after_kw == std::string::npos) {
            return NIL; // not ours, let the next extension win
        }

        const std::string arg = query.substr(after_kw);
        try {
            size_t consumed = 0;
            const long long value = std::stoll(arg, &consumed);
            if (arg.find_first_not_of(" \t\r\n", consumed) != std::string::npos) {
                throw std::invalid_argument("trailing tokens");
            }
            auto* payload = static_cast<echo_payload*>(resource->allocate(sizeof(echo_payload)));
            payload->value = static_cast<int64_t>(value);
            return list_make1(resource, make_extension_node(resource, "echo", payload));
        } catch (const std::exception&) {
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{"echo: expected a single integer argument", resource});
        }
    }

    components::logical_plan::node_ptr echo_transform(std::pmr::memory_resource* resource,
                                                      ExtensionNode* node,
                                                      components::logical_plan::parameter_node_t* /*params*/) {
        const auto* payload = static_cast<const echo_payload*>(node->data);
        components::vector::data_chunk_t chunk(resource, {}, 1);
        chunk.set_cardinality(1);
        chunk.data.emplace_back(resource,
                                components::types::complex_logical_type{components::types::to_logical_type<int64_t>()},
                                chunk.capacity());
        chunk.set_value(0, 0, payload->value);
        return components::logical_plan::make_node_raw_data(resource, std::move(chunk));
    }

    parser_extension_t make_echo_extension() { return parser_extension_t{"echo", &echo_parse, &echo_transform}; }

    parser_extension_registry_t demo_registry() {
        parser_extension_registry_t registry;
        REQUIRE_FALSE(registry.add(make_demo_extension()).has_error());
        return registry;
    }

    parser_extension_registry_t demo_and_echo_registry() {
        parser_extension_registry_t registry;
        REQUIRE_FALSE(registry.add(make_demo_extension()).has_error());
        REQUIRE_FALSE(registry.add(make_echo_extension()).has_error());
        return registry;
    }
} // namespace

TEST_CASE("components::sql::correct_pg_query") {
    auto registry = demo_registry();

    std::pmr::monotonic_buffer_resource arena;
    auto* tree = parse_ok(&arena, "SELECT * FROM t;", registry);
    REQUIRE(nodeTag(linitial(tree)) == T_SelectStmt);
}

TEST_CASE("components::sql::extension_ast") {
    auto registry = demo_registry();

    std::pmr::monotonic_buffer_resource arena;

    SECTION("single literal") {
        auto* root = demo_payload(parse_ok(&arena, "DEMO 7", registry));
        CHECK(int_value(root) == 7);
    }

    SECTION("'+' binds looser than '*'") {
        auto* root = demo_payload(parse_ok(&arena, "DEMO 2 + 3 * 4", registry));
        REQUIRE(is_op(root, demo_kind::add));
        CHECK(int_value(root->lhs) == 2);
        REQUIRE(is_op(root->rhs, demo_kind::multiply));
        CHECK(int_value(root->rhs->lhs) == 3);
        CHECK(int_value(root->rhs->rhs) == 4);
    }

    SECTION("parentheses override precedence") {
        auto* root = demo_payload(parse_ok(&arena, "DEMO (2 + 3) * 4", registry));
        REQUIRE(is_op(root, demo_kind::multiply));
        REQUIRE(is_op(root->lhs, demo_kind::add));
        CHECK(int_value(root->rhs) == 4);
    }

    SECTION("left-associativity of subtraction") {
        // 10 - 3 - 2  ==  (10 - 3) - 2, i.e. the left operand is itself a '-'.
        auto* root = demo_payload(parse_ok(&arena, "DEMO 10 - 3 - 2", registry));
        REQUIRE(is_op(root, demo_kind::subtract));
        REQUIRE(is_op(root->lhs, demo_kind::subtract));
        CHECK(int_value(root->rhs) == 2);
    }

    SECTION("division is left-associative too") {
        // 20 / 5 / 2  ==  (20 / 5) / 2
        auto* root = demo_payload(parse_ok(&arena, "DEMO 20 / 5 / 2", registry));
        REQUIRE(is_op(root, demo_kind::divide));
        REQUIRE(is_op(root->lhs, demo_kind::divide));
        CHECK(int_value(root->rhs) == 2);
    }

    SECTION("the DEMO keyword is case-insensitive") {
        auto* root = demo_payload(parse_ok(&arena, "dEmO 7", registry));
        CHECK(int_value(root) == 7);
    }
}

TEST_CASE("components::sql::extension_transform") {
    auto registry = demo_registry();

    std::pmr::monotonic_buffer_resource arena;
    auto* demo_node = reinterpret_cast<Node*>(linitial(parse_ok(&arena, "DEMO 2 + 3 * 4", registry)));
    REQUIRE(nodeTag(demo_node) == T_ExtensionNode);

    components::sql::transform::transformer tr(&arena, nullptr, &registry);
    auto result = tr.transform(*demo_node);
    REQUIRE_FALSE(result.has_error());
    auto plan = result.finalize();
    REQUIRE_FALSE(plan.has_error());
    REQUIRE(plan.value().sub_queries.back() != nullptr);
    CHECK(plan.value().sub_queries.back()->type() == components::logical_plan::node_type::data_t);
}

TEST_CASE("components::sql::extension_error") {
    auto registry = demo_registry();

    std::pmr::monotonic_buffer_resource arena;
    CHECK(raw_parser(&arena, "DEMO 2 +", registry).has_error());
    CHECK(raw_parser(&arena, "DEMO (1 + 2", registry).has_error());
    CHECK(raw_parser(&arena, "DEMO", registry).has_error()); // keyword, no expression
}

TEST_CASE("components::sql::extension_duplicate_rejected") {
    parser_extension_registry_t registry;
    REQUIRE_FALSE(registry.add(make_demo_extension()).has_error());

    auto duplicate = registry.add(make_demo_extension());
    REQUIRE(duplicate.has_error());
    CHECK(duplicate.error().type == core::error_code_t::duplicate_object);
}

TEST_CASE("components::sql::two_extensions_route_by_keyword") {
    auto registry = demo_and_echo_registry();
    std::pmr::monotonic_buffer_resource arena;

    SECTION("demo claims DEMO, echo does not") {
        auto* tree = parse_ok(&arena, "DEMO 2 + 3", registry);
        CHECK(extension_payload<demo_ext::demo_node>(tree, "demo") != nullptr);
        CHECK(extension_payload<echo_payload>(tree, "echo") == nullptr);
    }

    SECTION("echo claims ECHO, demo does not") {
        auto* tree = parse_ok(&arena, "ECHO 42", registry);
        auto* payload = extension_payload<echo_payload>(tree, "echo");
        REQUIRE(payload != nullptr);
        CHECK(payload->value == 42);
        CHECK(extension_payload<demo_ext::demo_node>(tree, "demo") == nullptr);
    }

    SECTION("keyword that only prefixes an identifier is not claimed") {
        // "ECHOES" must not be mistaken for the ECHO keyword, this is parse error
        CHECK(raw_parser(&arena, "ECHOES 1", registry).has_error());
    }

    SECTION("core SQL is claimed by neither extension") {
        auto* tree = parse_ok(&arena, "SELECT * FROM t;", registry);
        REQUIRE(nodeTag(linitial(tree)) == T_SelectStmt);
    }

    SECTION("a keyword nobody owns surfaces core parser error") {
        CHECK(raw_parser(&arena, "FOOBAR 1", registry).has_error());
    }
}

TEST_CASE("components::sql::two_extensions_error_handling") {
    auto registry = demo_and_echo_registry();
    std::pmr::monotonic_buffer_resource arena;

    SECTION("demo parse error") {
        CHECK(raw_parser(&arena, "DEMO 2 +", registry).has_error());
        CHECK(raw_parser(&arena, "DEMO (1 + 2", registry).has_error());
    }

    SECTION("echo parse error") {
        CHECK(raw_parser(&arena, "ECHO", registry).has_error());     // missing argument
        CHECK(raw_parser(&arena, "ECHO abc", registry).has_error()); // not an integer
        CHECK(raw_parser(&arena, "ECHO 1 2", registry).has_error()); // trailing tokens
    }

    SECTION("the extension's own diagnostic wins over the core parser's") {
        auto parsed = raw_parser(&arena, "ECHO abc", registry);
        REQUIRE(parsed.has_error());
        CHECK(std::string_view{parsed.error().what} == "echo: expected a single integer argument");
    }
}

TEST_CASE("components::sql::two_extensions_transform_routing") {
    auto registry = demo_and_echo_registry();
    std::pmr::monotonic_buffer_resource arena;

    SECTION("echo node transform") {
        auto* node = reinterpret_cast<Node*>(linitial(parse_ok(&arena, "ECHO 99", registry)));
        REQUIRE(nodeTag(node) == T_ExtensionNode);
        components::sql::transform::transformer tr(&arena, nullptr, &registry);
        auto result = tr.transform(*node);
        REQUIRE_FALSE(result.has_error());
        auto plan = result.finalize();
        REQUIRE_FALSE(plan.has_error());
        REQUIRE(plan.value().sub_queries.back() != nullptr);
        CHECK(plan.value().sub_queries.back()->type() == components::logical_plan::node_type::data_t);
    }

    SECTION("demo node transform") {
        auto* node = reinterpret_cast<Node*>(linitial(parse_ok(&arena, "DEMO 2 + 3 * 4", registry)));
        REQUIRE(nodeTag(node) == T_ExtensionNode);
        components::sql::transform::transformer tr(&arena, nullptr, &registry);
        auto result = tr.transform(*node);
        REQUIRE_FALSE(result.has_error());
        auto plan = result.finalize();
        REQUIRE_FALSE(plan.has_error());
        CHECK(plan.value().sub_queries.back()->type() == components::logical_plan::node_type::data_t);
    }

    SECTION("an unknown extension node is a transform error") {
        auto* ghost = make_extension_node(&arena, "unknown-and-unregistered-extension", nullptr);
        components::sql::transform::transformer tr(&arena, nullptr, &registry);
        auto result = tr.transform(*ghost);
        REQUIRE(result.has_error());
    }
}

namespace {
    // Two ways an extension says "not mine": the shared NIL, or an empty list of its own.
    bool quiet_was_called = false;

    parse_extension_result_t quiet_parse(std::pmr::memory_resource*, const std::string&) {
        quiet_was_called = true;
        return NIL;
    }

    parse_extension_result_t own_empty_list_parse(std::pmr::memory_resource* resource, const std::string&) {
        return new (resource->allocate(sizeof(List))) List{resource};
    }
} // namespace

// Regression: an extension result must be judged by list_length(), not `!= NIL` (an extension's
// own empty list passes that pointer test and swallows the core parser's syntax error); and text
// the core grammar already accepted must never be offered to an extension.
TEST_CASE("components::sql::empty_parse_is_not_a_failed_parse") {
    std::pmr::monotonic_buffer_resource arena;

    SECTION("an extension's own empty list is not a claim") {
        parser_extension_registry_t registry;
        REQUIRE_FALSE(registry.add(parser_extension_t{"own-empty", &own_empty_list_parse}).has_error());
        CHECK(raw_parser(&arena, "SELECT FROM", registry).has_error());
    }

    SECTION("text the core parser accepted is never offered to an extension") {
        parser_extension_registry_t registry;
        REQUIRE_FALSE(registry.add(parser_extension_t{"quiet", &quiet_parse}).has_error());
        for (const char* text : {"", "   ", "-- only a comment", "/* only a comment */", ";"}) {
            quiet_was_called = false;
            List* tree = parse_ok(&arena, text, registry);
            CHECK(list_length(tree) == 0);
            CHECK_FALSE(quiet_was_called);
        }
    }

    SECTION("MySQL's SET forms are left to an extension") {
        parser_extension_registry_t registry;
        REQUIRE_FALSE(registry.add(parser_extension_t{"quiet", &quiet_parse}).has_error());
        for (const char* text : {"SET autocommit = 1, wait_timeout = 5;",
                                 "SET @@wait_timeout = 5;",
                                 "SET @@SESSION.wait_timeout = 5;",
                                 "SET @@GLOBAL.wait_timeout = 5;"}) {
            INFO(text);
            quiet_was_called = false;
            CHECK(raw_parser(&arena, text, registry).has_error());
            CHECK(quiet_was_called);
        }
    }

    SECTION("nothing to parse is an empty list, a failure is an error") {
        for (const char* text : {"", "   ", "-- only a comment", ";"}) {
            // list_length(), not linitial(): linitial has no emptiness guard (pg_std_list.h:
            // lfirst(list_head(l)) dereferences the end sentinel on an empty list).
            CHECK(list_length(parse_ok(&arena, text)) == 0);
        }
        CHECK(raw_parser(&arena, "SELECT FROM").has_error());
    }
}
