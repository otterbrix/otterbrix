#include <catch2/catch_test_macros.hpp>
#include <components/types/uuid.hpp>

#include <string>

using namespace components::types;

namespace {
    std::string text_of(uint128_t value) {
        std::string text(UUID_TEXT_SIZE, ' ');
        write_uuid(value, text.data());
        return text;
    }

    bool parses(std::string_view text) {
        uint128_t value = 0;
        return parse_uuid(text, &value);
    }
} // namespace

TEST_CASE("components::types::uuid::text") {
    const auto expected = absl::MakeUint128(0xa0eebc999c0b4ef8ULL, 0xbb6d6bb9bd380a11ULL);
    for (const std::string_view text : {"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
                                        "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11",
                                        "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
                                        "a0eebc999c0b4ef8bb6d6bb9bd380a11",
                                        "a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11",
                                        "{a0eebc99-9c0b4ef8-bb6d6bb9-bd380a11}"}) {
        INFO(text);
        uint128_t value = 0;
        REQUIRE(parse_uuid(text, &value));
        CHECK(value == expected);
    }
    CHECK(text_of(expected) == "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
    CHECK(text_of(0) == "00000000-0000-0000-0000-000000000000");
    CHECK(text_of(absl::Uint128Max()) == "ffffffff-ffff-ffff-ffff-ffffffffffff");
}

TEST_CASE("components::types::uuid::malformed text") {
    for (const std::string_view text : {"",
                                        "{",
                                        "{}",
                                        "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1",
                                        "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a111",
                                        "g0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
                                        "a0-eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
                                        "a0eebc99--9c0b-4ef8-bb6d-6bb9bd380a11",
                                        "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11-",
                                        "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
                                        "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
                                        " a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"}) {
        INFO(text);
        CHECK_FALSE(parses(text));
    }
}

TEST_CASE("components::types::uuid::version layout") {
    for (const uint128_t random : {uint128_t{0}, absl::Uint128Max()}) {
        const auto value = make_uuid_v4(random);
        CHECK(uuid_version(value) == 4);
        CHECK(is_rfc_uuid(value));
    }
    CHECK(text_of(make_uuid_v4(absl::Uint128Max())) == "ffffffff-ffff-4fff-bfff-ffffffffffff");
    // RFC 9562, appendix A.6
    CHECK(text_of(make_uuid_v7(0x017F22E279B0ULL, 0xCC3, 0x18C4DC0C0C07398FULL)) ==
          "017f22e2-79b0-7cc3-98c4-dc0c0c07398f");
    CHECK_FALSE(is_rfc_uuid(0));
    CHECK_FALSE(is_rfc_uuid(absl::Uint128Max()));
}
