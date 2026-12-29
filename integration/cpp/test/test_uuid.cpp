#include "session_sql_fixture.hpp"

#include <algorithm>
#include <set>
#include <string_view>

using session_sql::fixture_t;
using texts = std::vector<std::string>;

namespace {
    constexpr auto low = "00000000-0000-4000-8000-000000000001";
    constexpr auto middle = "7fffffff-ffff-4fff-bfff-ffffffffffff";
    constexpr auto high = "80000000-0000-4000-8000-000000000000";
    constexpr auto top = "ffffffff-ffff-4fff-bfff-ffffffffffff";

    void check_error(fixture_t& engine, const otterbrix::session_id_t& session, const std::string& sql) {
        INFO(sql);
        CHECK(engine.run(session, sql)->is_error());
    }

    void create_ids(fixture_t& engine, const otterbrix::session_id_t& session) {
        engine.ok(session, "CREATE SCHEMA db;");
        engine.ok(session, "CREATE TABLE db.ids (id uuid, n bigint);");
        engine.ok(session,
                  std::string{"INSERT INTO db.ids (id, n) VALUES ('"} + high + "', 3), ('" + low +
                      "', 1), (NULL, 0), ('" + top + "', 4), ('" + middle + "', 2);");
    }

    // 1500 ids whose top bit alternates, so half of them are past the signed range.
    void create_many(fixture_t& engine, const otterbrix::session_id_t& session, const std::string& columns) {
        engine.ok(session, "CREATE SCHEMA db;");
        engine.ok(session, "CREATE TABLE db.many (" + columns + ");");
        engine.ok(session,
                  "INSERT INTO db.many (id, n) SELECT CAST(CASE WHEN n % 2 = 0 THEN 'f' ELSE '0' END || "
                  "lpad(CAST(n AS text), 31, '0') AS uuid), n FROM generate_series(1, 1500) AS g(n);");
    }
} // namespace

TEST_CASE("integration::cpp::uuid::casts") {
    fixture_t engine("uuid_casts");
    const otterbrix::session_id_t session;
    CHECK(engine.strings(session, "SELECT CAST('{A0EEBC999C0B4EF8BB6D6BB9BD380A11}'::uuid AS text);") ==
          texts{"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"});
    CHECK(engine.strings(session, "SELECT CAST(CAST(lower('A0EEBC999C0B4EF8BB6D6BB9BD380A11') AS uuid) AS text);") ==
          texts{"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"});
    CHECK(engine.strings(session, "SELECT CAST(TRY_CAST(lower('NOPE') AS uuid) AS text);") == texts{"<null>"});
    CHECK(engine.strings(session, "SELECT CAST(NULL::uuid AS text);") == texts{"<null>"});
    CHECK(engine.refused(session, "SELECT 'nope'::uuid;").type == core::error_code_t::invalid_text_representation);
    CHECK(engine.strings(session,
                         "SELECT CAST(v.column1 AS text) FROM (VALUES "
                         "(CAST('{A0EEBC999C0B4EF8BB6D6BB9BD380A11}' AS uuid)), (TRY_CAST('nope' AS uuid))) AS v;") ==
          texts{"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "<null>"});
    CHECK(engine.refused(session, "VALUES (CAST('nope' AS uuid));").type ==
          core::error_code_t::invalid_text_representation);
    check_error(engine, session, "SELECT CAST(1 AS uuid);");
    check_error(engine, session, std::string{"SELECT CAST('"} + low + "'::uuid AS bigint);");
}

TEST_CASE("integration::cpp::uuid::comparison and order") {
    fixture_t engine("uuid_order");
    const otterbrix::session_id_t session;
    create_ids(engine, session);

    CHECK(engine.strings(session, "SELECT CAST(id AS text) FROM db.ids WHERE id IS NOT NULL ORDER BY id;") ==
          texts{low, middle, high, top});
    CHECK(engine.ints(session, "SELECT n FROM db.ids WHERE id IS NOT NULL ORDER BY id DESC;") ==
          std::vector<std::int64_t>{4, 3, 2, 1});
    CHECK(engine.ints(session, std::string{"SELECT n FROM db.ids WHERE id = '"} + high + "';") ==
          std::vector<std::int64_t>{3});
    CHECK(engine.ints(session, std::string{"SELECT n FROM db.ids WHERE id > '"} + middle + "' ORDER BY n;") ==
          std::vector<std::int64_t>{3, 4});
    CHECK(engine.ints(session,
                      std::string{"SELECT n FROM db.ids WHERE id IN ('"} + low + "', '" + top + "') ORDER BY n;") ==
          std::vector<std::int64_t>{1, 4});
    CHECK(engine.strings(session, "SELECT CAST(min(id) AS text) FROM db.ids;") == texts{low});
    CHECK(engine.strings(session, "SELECT CAST(max(id) AS text) FROM db.ids;") == texts{top});
    check_error(engine, session, "SELECT id + id FROM db.ids;");
    check_error(engine, session, "SELECT n FROM db.ids WHERE id = n;");
}

TEST_CASE("integration::cpp::uuid::grouping and joins") {
    fixture_t engine("uuid_groups");
    const otterbrix::session_id_t session;
    create_many(engine, session, "id uuid, n bigint");
    engine.ok(session, "INSERT INTO db.many (id, n) SELECT id, n FROM db.many;");
    CHECK(engine.ints(session, "SELECT n FROM db.many GROUP BY id, n HAVING count(*) = 2;").size() == 1500);
    CHECK(engine.ints(session, "SELECT a.n FROM db.many a JOIN db.many b ON a.id = b.id WHERE a.n = b.n;").size() ==
          6000);
}

TEST_CASE("integration::cpp::uuid::indexes") {
    for (const std::string method : {"btree", "hash"}) {
        DYNAMIC_SECTION(method) {
            fixture_t engine("uuid_index_" + method);
            const otterbrix::session_id_t session;
            create_many(engine, session, "id uuid, n bigint");
            engine.ok(session, "CREATE INDEX many_id ON db.many USING " + method + " (id);");
            const auto check = [&] {
                CHECK(
                    engine.ints(session, "SELECT n FROM db.many WHERE id = 'f0000000-0000-0000-0000-000000001234';") ==
                    std::vector<std::int64_t>{1234});
                CHECK(
                    engine.ints(session, "SELECT n FROM db.many WHERE id = '00000000-0000-0000-0000-000000001235';") ==
                    std::vector<std::int64_t>{1235});
                CHECK(engine.ints(
                          session,
                          "SELECT n FROM db.many WHERE id > 'f0000000-0000-0000-0000-000000001490' ORDER BY id;") ==
                      std::vector<std::int64_t>{1492, 1494, 1496, 1498, 1500});
                CHECK(engine.ints(session, "SELECT n FROM db.many WHERE id < 'f0000000-0000-0000-0000-000000000002';")
                          .size() == 750);
            };
            check();
            engine.restart();
            check();
            engine.ok(session, "CHECKPOINT;");
            engine.restart();
            check();
        }
    }
}

TEST_CASE("integration::cpp::uuid::generation") {
    fixture_t engine("uuid_generation");
    const otterbrix::session_id_t session;
    engine.ok(session, "CREATE SCHEMA db;");
    for (const std::string call : {"gen_random_uuid()", "uuidv4()", "uuidv7()", "uuidv7(INTERVAL '1 day')"}) {
        INFO(call);
        const auto made = engine.strings(session, "SELECT CAST(" + call + " AS text) FROM generate_series(1, 1500);");
        REQUIRE(made.size() == 1500);
        CHECK(std::set<std::string>(made.begin(), made.end()).size() == 1500);
        const char version = call.starts_with("uuidv7") ? '7' : '4';
        for (const auto& text : made) {
            REQUIRE(text.size() == 36);
            REQUIRE(text[14] == version);
            REQUIRE(std::string_view{"89ab"}.find(text[19]) != std::string_view::npos);
        }
    }
    const auto two = engine.ok(session, "SELECT uuidv4() = uuidv4() FROM generate_series(1, 10);");
    CHECK_FALSE(two->chunks().front().get_value<bool>(0, 0));
    CHECK(engine.strings(session, "SELECT CAST(uuidv7(NULL::interval) AS text);") == texts{"<null>"});
}

TEST_CASE("integration::cpp::uuid::version 7 order") {
    fixture_t engine("uuid_v7_order");
    const otterbrix::session_id_t session;
    engine.ok(session, "CREATE SCHEMA db;");
    engine.ok(session, "CREATE TABLE db.events (id uuid PRIMARY KEY, n bigint);");
    for (const std::string rows : {"1, 1500", "1501, 1700"}) {
        engine.ok(session,
                  "INSERT INTO db.events (id, n) SELECT uuidv7(), n FROM generate_series(" + rows + ") AS g(n);");
    }
    const auto order = engine.ints(session, "SELECT n FROM db.events ORDER BY id;");
    REQUIRE(order.size() == 1700);
    CHECK(std::is_sorted(order.begin(), order.end()));

    // Constant within the hour, so the shifted ids keep the order too.
    const auto shifted =
        engine.strings(session, "SELECT CAST(uuidv7(-INTERVAL '1 hour') AS text) FROM generate_series(1, 1500);");
    CHECK(std::is_sorted(shifted.begin(), shifted.end()));
}

TEST_CASE("integration::cpp::uuid::extraction") {
    fixture_t engine("uuid_extraction");
    const otterbrix::session_id_t session;
    const auto version_of = [&](const std::string& id) {
        return engine.strings(session, "SELECT CAST(uuid_extract_version('" + id + "') AS text);").front();
    };
    const auto time_of = [&](const std::string& id) {
        return engine.strings(session, "SELECT CAST(uuid_extract_timestamp('" + id + "') AT TIME ZONE 'UTC' AS text);")
            .front();
    };
    CHECK(version_of("017f22e2-79b0-7cc3-98c4-dc0c0c07398f") == "7");
    CHECK(version_of("919108f7-52d1-4320-9bac-f847db4148a8") == "4");
    CHECK(version_of("00000000-0000-0000-0000-000000000000") == "<null>");
    CHECK(version_of("11111111-1111-5111-0111-111111111111") == "<null>");
    // The examples of RFC 9562, appendix A: 2022-02-22 14:22:22 in UTC-5.
    CHECK(time_of("017f22e2-79b0-7cc3-98c4-dc0c0c07398f") == "2022-02-22 19:22:22");
    CHECK(time_of("c232ab00-9414-11ec-b3c8-9f6bdeced846") == "2022-02-22 19:22:22");
    CHECK(time_of("919108f7-52d1-4320-9bac-f847db4148a8") == "<null>");

    const auto near = [&](const std::string& shift, const std::string& expected) {
        auto cursor = engine.ok(session,
                                "SELECT uuid_extract_timestamp(uuidv7(" + shift + ")) BETWEEN " + expected +
                                    " - INTERVAL '1 minute' AND " + expected + " + INTERVAL '1 minute';");
        return cursor->chunks().front().get_value<bool>(0, 0);
    };
    CHECK(near("", "now()"));
    CHECK(near("-INTERVAL '3 months'", "(now() - INTERVAL '3 months')"));
    CHECK(near("INTERVAL '40 days'", "(now() + INTERVAL '40 days')"));
    // Times timestamptz holds, and the 48 bits of milliseconds since 1970 do not.
    for (const std::string shift : {"-INTERVAL '100 years'", "INTERVAL '10000 years'"}) {
        INFO(shift);
        engine.ok(session, "SELECT now() + (" + shift + ");");
        check_error(engine, session, "SELECT uuidv7(" + shift + ");");
    }
}

TEST_CASE("integration::cpp::uuid::keys and constant defaults") {
    fixture_t engine("uuid_keys");
    const otterbrix::session_id_t session;
    engine.ok(session, "CREATE SCHEMA db;");
    engine.ok(session, "CREATE TABLE db.parents (id uuid PRIMARY KEY, n bigint);");
    engine.ok(session,
              std::string{"CREATE TABLE db.children (n bigint, parent uuid DEFAULT '"} + high +
                  "' REFERENCES db.parents (id));");
    engine.ok(session, std::string{"INSERT INTO db.parents (id, n) VALUES ('"} + high + "', 1);");
    check_error(engine, session, std::string{"INSERT INTO db.parents (id, n) VALUES ('"} + high + "', 2);");
    check_error(engine, session, std::string{"INSERT INTO db.children (n, parent) VALUES (1, '"} + low + "');");
    engine.restart();
    engine.ok(session, "INSERT INTO db.children (n) VALUES (2);");
    CHECK(engine.strings(session, "SELECT CAST(parent AS text) FROM db.children;") == texts{high});
    check_error(engine, session, std::string{"INSERT INTO db.parents (id, n) VALUES ('"} + high + "', 3);");
}
