#include "integration_fixture_path.hpp"
#include "test_config.hpp"
#include <catch2/catch_test_macros.hpp>
#include <integration/cpp/connection.hpp>
#include <unistd.h>

#include <cstdint>
#include <string>
#include <vector>

// String functions, as PostgreSQL 18 answers them: positions and lengths count characters.

namespace {

    using otterbrix::connection_t;

    template<typename T, typename Cursor>
    T cell(const Cursor& cursor, uint64_t column, uint64_t row) {
        auto value = cursor->template get<T>(column, row);
        REQUIRE_FALSE(value.has_error());
        return value.value();
    }

    template<typename Cursor>
    bool null_cell(const Cursor& cursor, uint64_t column, uint64_t row) {
        auto value = cursor->is_null(column, row);
        REQUIRE_FALSE(value.has_error());
        return value.value();
    }

    void require_ok(connection_t& session, const std::string& sql) {
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
    }

    // The one text `expression` answers; "<null>" for NULL.
    std::string text_of(connection_t& session, const std::string& expression) {
        const std::string sql = "SELECT " + expression + ";";
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        if (null_cell(cursor, 0, 0)) {
            return "<null>";
        }
        return std::string{cell<std::string_view>(cursor, 0, 0)};
    }

    // The one integer `expression` answers.
    int32_t integer_of(connection_t& session, const std::string& expression) {
        const std::string sql = "SELECT " + expression + ";";
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        REQUIRE_FALSE(null_cell(cursor, 0, 0));
        return cell<int32_t>(cursor, 0, 0);
    }

    bool holds(connection_t& session, const std::string& expression) {
        const std::string sql = "SELECT " + expression + ";";
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        return cell<bool>(cursor, 0, 0);
    }

    bool is_null(connection_t& session, const std::string& expression) {
        const std::string sql = "SELECT " + expression + ";";
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        return null_cell(cursor, 0, 0);
    }

    // The elements of a text[] cell; "<null>" for a NULL one.
    template<typename Cursor>
    std::vector<std::string> list_cell(const Cursor& cursor, uint64_t column, uint64_t row) {
        auto size = cursor->list_size(column, row);
        REQUIRE_FALSE(size.has_error());
        std::vector<std::string> elements;
        for (uint64_t index = 0; index < size.value(); ++index) {
            auto null = cursor->is_null(column, row, {index});
            REQUIRE_FALSE(null.has_error());
            if (null.value()) {
                elements.emplace_back("<null>");
                continue;
            }
            auto element = cursor->template get<std::string_view>(column, row, {index});
            REQUIRE_FALSE(element.has_error());
            elements.emplace_back(element.value());
        }
        return elements;
    }

    // The one text[] `expression` answers.
    std::vector<std::string> list_of(connection_t& session, const std::string& expression) {
        const std::string sql = "SELECT " + expression + ";";
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        return list_cell(cursor, 0, 0);
    }

    // The one text column `sql` answers.
    std::vector<std::string> column_of(connection_t& session, const std::string& sql) {
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        std::vector<std::string> values;
        for (uint64_t row = 0; row < cursor->size(); ++row) {
            values.emplace_back(null_cell(cursor, 0, row) ? std::string_view{"<null>"}
                                                          : cell<std::string_view>(cursor, 0, row));
        }
        return values;
    }

    bool refused(connection_t& session, const std::string& expression) {
        return session.execute("SELECT " + expression + ";")->is_error();
    }

    configuration::config fresh_config(const std::string& name) {
        auto config =
            test_create_config(integration_fixture_path("string_functions") / name / std::to_string(::getpid()));
        test_clear_directory(config);
        config.log.level = log_t::level::off;
        return config;
    }

} // namespace

TEST_CASE("integration::cpp::string_functions::trim and pad") {
    auto instance = test_make_otterbrix(fresh_config("trim"));
    connection_t session(instance);

    CHECK(text_of(session, "btrim('  ab ')") == "ab");
    CHECK(text_of(session, "ltrim('  ab ')") == "ab ");
    CHECK(text_of(session, "rtrim('  ab ')") == "  ab");
    CHECK(text_of(session, "btrim('xyxtrimyyx', 'xyz')") == "trim");
    CHECK(text_of(session, "btrim('éaéè', 'éè')") == "a");
    // 'é' is C3 A9 and 'è' C3 A8: a shared byte is no shared character.
    CHECK(text_of(session, "btrim('éaé', 'è')") == "éaé");
    CHECK(text_of(session, "btrim('ab', '')") == "ab");
    CHECK(text_of(session, "btrim('xxx', 'x')") == "");
    CHECK(text_of(session, "trim('  ab ')") == "ab");
    CHECK(text_of(session, "trim(BOTH 'x' FROM 'xabx')") == "ab");
    CHECK(text_of(session, "trim(LEADING 'x' FROM 'xabx')") == "abx");
    CHECK(text_of(session, "trim(TRAILING 'x' FROM 'xabx')") == "xab");
    CHECK(is_null(session, "btrim('a', NULL)"));

    CHECK(text_of(session, "lpad('hi', 5)") == "   hi");
    CHECK(text_of(session, "lpad('hi', 7, 'xya')") == "xyaxyhi");
    CHECK(text_of(session, "rpad('hi', 7, 'xya')") == "hixyaxy");
    CHECK(text_of(session, "lpad('hello', 2)") == "he");
    CHECK(text_of(session, "rpad('héllo', 2)") == "hé");
    CHECK(text_of(session, "lpad('é', 3, 'ü')") == "üüé");
    CHECK(text_of(session, "lpad('hi', -1)") == "");
    CHECK(text_of(session, "lpad('hi', 5, '')") == "hi");
    CHECK(refused(session, "lpad('hi', 9000000000000000000)"));
}

TEST_CASE("integration::cpp::string_functions::build") {
    auto instance = test_make_otterbrix(fresh_config("build"));
    connection_t session(instance);

    CHECK(text_of(session, "repeat('Pg', 3)") == "PgPgPg");
    CHECK(text_of(session, "repeat('Pg', 0)") == "");
    CHECK(text_of(session, "repeat('Pg', -1)") == "");
    CHECK(text_of(session, "repeat('', 9000000000000000000)") == "");
    CHECK(refused(session, "repeat('Pg', 9000000000000000000)"));

    CHECK(text_of(session, "replace('abcdefabcdef', 'cd', 'XX')") == "abXXefabXXef");
    CHECK(text_of(session, "replace('aaa', 'aa', 'b')") == "ba");
    CHECK(text_of(session, "replace('abc', '', 'x')") == "abc");
    CHECK(text_of(session, "replace('abc', 'b', '')") == "ac");

    CHECK(text_of(session, "reverse('abcde')") == "edcba");
    CHECK(text_of(session, "reverse('aéb')") == "béa");
    CHECK(text_of(session, "reverse('')") == "");

    CHECK(text_of(session, "translate('12345', '143', 'ax')") == "a2x5");
    CHECK(text_of(session, "translate('aéa', 'é', 'e')") == "aea");
    CHECK(text_of(session, "translate('aa', 'aa', 'xy')") == "xx");

    CHECK(text_of(session, "overlay('Txxxxas' PLACING 'hom' FROM 2 FOR 4)") == "Thomas");
    CHECK(text_of(session, "overlay('abcdef' PLACING 'XY' FROM 3)") == "abXYef");
    CHECK(text_of(session, "overlay('aéc' PLACING 'b' FROM 2 FOR 1)") == "abc");
    CHECK(text_of(session, "overlay('abc' PLACING 'X' FROM 9)") == "abcX");
    CHECK(refused(session, "overlay('abc' PLACING 'X' FROM 0)"));

    CHECK(text_of(session, "initcap('hi THOMAS o''neil 2nd-class')") == "Hi Thomas O'Neil 2nd-Class");
}

TEST_CASE("integration::cpp::string_functions::slice") {
    auto instance = test_make_otterbrix(fresh_config("slice"));
    connection_t session(instance);

    CHECK(text_of(session, "substr('alphabet', 3)") == "phabet");
    CHECK(text_of(session, "substr('alphabet', 3, 2)") == "ph");
    CHECK(text_of(session, "substr('aébc', 2, 2)") == "éb");
    CHECK(text_of(session, "substr('abc', -1, 3)") == "a");
    CHECK(text_of(session, "substr('abc', -5, 2)") == "");
    CHECK(text_of(session, "substr('abc', 9)") == "");
    CHECK(text_of(session, "substr('abc', 2, 9000000000000000000)") == "bc");
    CHECK(refused(session, "substr('abc', 1, -1)"));

    CHECK(text_of(session, "substring('aébc', 2, 2)") == "éb");
    CHECK(text_of(session, "substring('éa', 2)") == "a");
    CHECK(text_of(session, "substring('éa' FROM 1 FOR 1)") == "é");
    CHECK(text_of(session, "substring('abc', -1, 3)") == "a");
    CHECK(text_of(session, "substring('abc', 0)") == "abc");
    CHECK(refused(session, "substring('abc', 1, -1)"));
    CHECK(text_of(session, "CAST(length('éa') AS TEXT)") == "2");
    // whole words of ASCII on either side of a multi-byte character
    CHECK(text_of(session, "CAST(length('abcdefghéabcdefghijk') AS TEXT)") == "20");

    CHECK(text_of(session, "left('abcde', 2)") == "ab");
    CHECK(text_of(session, "left('abcde', -2)") == "abc");
    CHECK(text_of(session, "left('abcde', -9)") == "");
    CHECK(text_of(session, "left('éa', 1)") == "é");
    CHECK(text_of(session, "right('abcde', 2)") == "de");
    CHECK(text_of(session, "right('abcde', -2)") == "cde");
    CHECK(text_of(session, "right('abcde', -9)") == "");
    CHECK(text_of(session, "right('abcde', 9)") == "abcde");
    CHECK(text_of(session, "right('aé', 1)") == "é");

    CHECK(text_of(session, "split_part('abc~@~def~@~ghi', '~@~', 2)") == "def");
    CHECK(text_of(session, "split_part('abc,def,ghi,jkl', ',', -2)") == "ghi");
    CHECK(text_of(session, "split_part('a,b', ',', 3)") == "");
    CHECK(text_of(session, "split_part('a,b', ',', -3)") == "");
    CHECK(text_of(session, "split_part('a,', ',', 2)") == "");
    CHECK(text_of(session, "split_part('ab', '', 1)") == "ab");
    CHECK(text_of(session, "split_part('ab', '', 2)") == "");
    CHECK(refused(session, "split_part('a,b', ',', 0)"));
}

TEST_CASE("integration::cpp::string_functions::search and length") {
    auto instance = test_make_otterbrix(fresh_config("search"));
    connection_t session(instance);

    CHECK(integer_of(session, "strpos('high', 'ig')") == 2);
    CHECK(integer_of(session, "strpos('éab', 'b')") == 3);
    CHECK(integer_of(session, "strpos('abc', 'x')") == 0);
    CHECK(integer_of(session, "strpos('abc', '')") == 1);
    CHECK(integer_of(session, "position('om' IN 'Thomas')") == 3);
    CHECK(holds(session, "starts_with('alphabet', 'alph')"));
    CHECK_FALSE(holds(session, "starts_with('alph', 'alphabet')"));

    CHECK(integer_of(session, "char_length('josé')") == 4);
    CHECK(integer_of(session, "character_length('josé')") == 4);
    CHECK(integer_of(session, "octet_length('josé')") == 5);
    CHECK(integer_of(session, "bit_length('josé')") == 40);
    CHECK(integer_of(session, "char_length('')") == 0);
}

TEST_CASE("integration::cpp::string_functions::encode") {
    auto instance = test_make_otterbrix(fresh_config("encode"));
    connection_t session(instance);

    CHECK(integer_of(session, "ascii('x')") == 120);
    CHECK(integer_of(session, "ascii('')") == 0);
    CHECK(integer_of(session, "ascii('é')") == 233);
    CHECK(integer_of(session, "ascii('€')") == 8364);
    CHECK(integer_of(session, "ascii('😀')") == 128512);
    CHECK(text_of(session, "chr(65)") == "A");
    CHECK(text_of(session, "chr(233)") == "é");
    CHECK(text_of(session, "chr(8364)") == "€");
    CHECK(text_of(session, "chr(128512)") == "😀");
    for (const char* code_point : {"0", "-1", "55296", "57343", "1114112"}) {
        INFO(code_point);
        CHECK(refused(session, std::string{"chr("} + code_point + ")"));
    }

    CHECK(text_of(session, R"(unistr('d\0061t\+000061 é\U0001F600\\'))") == "data é😀\\");
    CHECK(text_of(session, R"(unistr('\D83D\DE00'))") == "😀");
    for (const char* escape : {R"(\)", R"(\00)", R"(\00zz)", R"(\0000)", R"(\D83D)", R"(\D83Dx)", R"(\DE00)"}) {
        INFO(escape);
        CHECK(refused(session, std::string{"unistr('"} + escape + "')"));
    }

    CHECK(text_of(session, "md5('abc')") == "900150983cd24fb0d6963f7d28e17f72");
    CHECK(text_of(session, "md5('')") == "d41d8cd98f00b204e9800998ecf8427e");

    CHECK(text_of(session, "to_hex(2147483647)") == "7fffffff");
    CHECK(text_of(session, "to_hex((-1)::integer)") == "ffffffff");
    CHECK(text_of(session, "to_hex((-1)::bigint)") == "ffffffffffffffff");
    CHECK(text_of(session, "to_oct(493)") == "755");
    CHECK(text_of(session, "to_bin(10)") == "1010");
    CHECK(text_of(session, "to_bin((-1)::bigint)") == std::string(64, '1'));
    CHECK(text_of(session, "to_hex(0)") == "0");

    CHECK(text_of(session, "quote_literal('O''Reilly')") == "'O''Reilly'");
    CHECK(text_of(session, R"(quote_literal('a\b'))") == R"(E'a\\b')");
    CHECK(is_null(session, "quote_literal(NULL)"));
    CHECK(text_of(session, "quote_nullable('a')") == "'a'");
    CHECK(text_of(session, "quote_nullable(NULL)") == "NULL");
}

TEST_CASE("integration::cpp::string_functions::regexp") {
    auto instance = test_make_otterbrix(fresh_config("regexp"));
    connection_t session(instance);

    CHECK(integer_of(session, "regexp_count('123456789012', '\\d\\d\\d', 2)") == 3);
    CHECK(integer_of(session, "regexp_count('ABCabc', 'b', 1, 'i')") == 2);
    CHECK(integer_of(session, "regexp_count('abc', 'x')") == 0);
    CHECK(integer_of(session, "regexp_count('éa', 'x*')") == 3);
    CHECK(integer_of(session, "regexp_count('abc', 'b', 9)") == 0);
    CHECK(refused(session, "regexp_count('abc', 'b', 0)"));
    CHECK(refused(session, "regexp_count('abc', 'b', 1, 'g')"));
    CHECK(refused(session, "regexp_count('abc', '(')"));

    CHECK(integer_of(session, "regexp_instr('ABCDEF', 'c(.)(..)', 1, 1, 0, 'i')") == 3);
    CHECK(integer_of(session, "regexp_instr('ABCDEF', 'c(.)(..)', 1, 1, 0, 'i', 2)") == 5);
    CHECK(integer_of(session, "regexp_instr('ABCDEF', 'c(.)', 1, 1, 1, 'i')") == 5);
    CHECK(integer_of(session, "regexp_instr('éabab', 'b', 1, 2)") == 5);
    CHECK(integer_of(session, "regexp_instr('abab', 'b', 3)") == 4);
    CHECK(integer_of(session, "regexp_instr('abab', 'b', 1, 3)") == 0);
    CHECK(integer_of(session, "regexp_instr('abab', 'b', 1, 1, 0, '', 1)") == 0);
    CHECK(refused(session, "regexp_instr('abab', 'b', 1, 0)"));
    CHECK(refused(session, "regexp_instr('abab', 'b', 1, 1, 2)"));
    CHECK(refused(session, "regexp_instr('abab', 'b', 1, 1, 0, '', -1)"));

    CHECK(text_of(session, "regexp_substr('ABCDEF', 'c(.)(..)', 1, 1, 'i')") == "CDEF");
    CHECK(text_of(session, "regexp_substr('ABCDEF', 'c(.)(..)', 1, 1, 'i', 2)") == "EF");
    CHECK(text_of(session, "regexp_substr('a1b22c333', '[0-9]+', 1, 3)") == "333");
    CHECK(text_of(session, "regexp_substr('', 'x*')") == "");
    CHECK(is_null(session, "regexp_substr('abc', 'x')"));
    CHECK(is_null(session, "regexp_substr('abc', '(x)?b', 1, 1, '', 1)"));
    CHECK(is_null(session, "regexp_substr('abc', 'b', 1, 1, '', 1)"));
}

TEST_CASE("integration::cpp::string_functions::variadic") {
    auto instance = test_make_otterbrix(fresh_config("variadic"));
    connection_t session(instance);

    CHECK(text_of(session, "concat('a', 'b', 'c', 'd')") == "abcd");
    CHECK(text_of(session, "concat('a')") == "a");
    CHECK(text_of(session, "concat('abc', 2, NULL, 22)") == "abc222");
    CHECK(text_of(session, "concat(NULL, NULL)") == "");
    CHECK(text_of(session, "concat('d', '2020-01-02'::date, 1.5::double precision)") == "d2020-01-021.5");
    CHECK(text_of(session, "concat_ws(',', 'abc', 2, NULL, 22)") == "abc,2,22");
    CHECK(text_of(session, "concat_ws(',', NULL, NULL)") == "");
    CHECK(text_of(session, "concat_ws(',', '', '')") == ",");
    CHECK(is_null(session, "concat_ws(NULL, 'a', 'b')"));
    CHECK(refused(session, "concat()"));
    CHECK(refused(session, "concat_ws(',')"));

    CHECK(text_of(session, "format('Hello %s, %1$s', 'World')") == "Hello World, World");
    CHECK(text_of(session, "format('%s %s', 1, NULL)") == "1 ");
    CHECK(text_of(session, "format('100%%')") == "100%");
    CHECK(text_of(session, "format('%3$s %s', 'a', 'b', 'c', 'd')") == "c d");
    CHECK(text_of(session, "format('|%5s|%-5s|', 'é', 'b')") == "|    é|b    |");
    CHECK(text_of(session, "format('|%*s|', 4, 'a')") == "|   a|");
    CHECK(text_of(session, "format('|%*s|', -4, 'a')") == "|a   |");
    CHECK(text_of(session, "format('|%1$*2$s|', 'a', 3)") == "|  a|");
    CHECK(text_of(session, "format('%I %I %I', 'plain', 'Mixed', 'select')") == "plain \"Mixed\" \"select\"");
    CHECK(text_of(session, "format('%L %L', 'O''Reilly', NULL)") == "'O''Reilly' NULL");
    CHECK(is_null(session, "format(NULL, 'a')"));
    for (const char* call : {"format('%s')",
                             "format('%')",
                             "format('%y', 1)",
                             "format('%0$s', 1)",
                             "format('%I', NULL)",
                             "format('%99999999999s', 'a')",
                             "format('%*s', 'x', 'a')",
                             "format('%*1s', 1, 'a')"}) {
        INFO(call);
        CHECK(refused(session, call));
    }

    CHECK(text_of(session, "quote_ident('plain_1')") == "plain_1");
    CHECK(text_of(session, "quote_ident('Foo bar')") == "\"Foo bar\"");
    CHECK(text_of(session, "quote_ident('a\"b')") == "\"a\"\"b\"");
    CHECK(text_of(session, "quote_ident('1a')") == "\"1a\"");
    CHECK(text_of(session, "quote_ident('')") == "\"\"");
    // A reserved word is quoted, an unreserved one is not.
    CHECK(text_of(session, "quote_ident('table')") == "\"table\"");
    CHECK(text_of(session, "quote_ident('abort')") == "abort");
    CHECK(text_of(session, "pg_client_encoding()") == "UTF8");
}

TEST_CASE("integration::cpp::string_functions::concatenation operator") {
    auto instance = test_make_otterbrix(fresh_config("concatenation"));
    connection_t session(instance);
    using list_t = std::vector<std::string>;

    CHECK(text_of(session, "'a' || 'b'") == "ab");
    CHECK(text_of(session, "'a' || 'b' || 'é'") == "abé");
    CHECK(text_of(session, "'a' || ''") == "a");
    CHECK(text_of(session, "upper('a' || 'b') || lower('C')") == "ABc");
    CHECK(text_of(session, "'n' || 5::text") == "n5");
    CHECK(is_null(session, "'a' || NULL"));
    CHECK(is_null(session, "NULL || 'a'"));
    CHECK(refused(session, "1 || 2"));
    CHECK(refused(session, "|| 'a'"));

    require_ok(session, "CREATE SCHEMA d;");
    require_ok(session, "CREATE TABLE d.t (id BIGINT, a TEXT, b TEXT);");
    require_ok(session,
               "INSERT INTO d.t (id, a, b) VALUES (1, 'x', 'y'), (2, 'x', NULL), "
               "(3, 'p' || 'q', 'z' || 'w' || 'v');");
    require_ok(session, "INSERT INTO d.t (id, a, b) VALUES (4, 'x' || NULL, 'y');");
    CHECK(session.execute("INSERT INTO d.t (id, a) VALUES (5, 1 || 2);")->is_error());

    SECTION("projection") {
        CHECK(column_of(session, "SELECT a || '-' || b FROM d.t ORDER BY id;") ==
              list_t{"x-y", "<null>", "pq-zwv", "<null>"});
        CHECK(column_of(session, "SELECT CASE WHEN id = 1 THEN a || b ELSE 'no' END FROM d.t ORDER BY id;") ==
              list_t{"xy", "no", "no", "no"});
        CHECK(column_of(session, "SELECT coalesce(a || b, 'none') FROM d.t ORDER BY id;") ==
              list_t{"xy", "none", "pqzwv", "none"});
    }
    SECTION("predicate") {
        CHECK(column_of(session, "SELECT b FROM d.t WHERE a || b = 'xy';") == list_t{"y"});
        CHECK(column_of(session, "SELECT b FROM d.t WHERE 'xy' = a || b;") == list_t{"y"});
        CHECK(column_of(session, "SELECT b FROM d.t WHERE upper(a || b) = 'XY';") == list_t{"y"});
        CHECK(column_of(session, "SELECT b FROM d.t WHERE (a || b) IS NULL ORDER BY id;") == list_t{"<null>", "y"});
        CHECK(column_of(session, "SELECT l.b FROM d.t l JOIN d.t r ON l.a || l.b = r.a || r.b ORDER BY l.b;") ==
              list_t{"y", "zwv"});
    }
    SECTION("grouping and order") {
        CHECK(column_of(session, "SELECT a || '!' FROM d.t WHERE a IS NOT NULL GROUP BY a || '!' ORDER BY 1;") ==
              list_t{"pq!", "x!"});
        CHECK(column_of(session, "SELECT max(a || b) FROM d.t;") == list_t{"xy"});
        CHECK(column_of(session, "SELECT a FROM d.t WHERE a IS NOT NULL GROUP BY a HAVING max(b) || '!' = 'y!';") ==
              list_t{"x"});
        CHECK(column_of(session, "SELECT b FROM d.t WHERE b IS NOT NULL AND a IS NOT NULL ORDER BY a || b DESC;") ==
              list_t{"y", "zwv"});
    }
    SECTION("write") {
        require_ok(session, "UPDATE d.t SET a = a || '+' || b WHERE id = 1;");
        CHECK(column_of(session, "SELECT a FROM d.t WHERE id = 1;") == list_t{"x+y"});
        require_ok(session, "INSERT INTO d.t (id, a, b) SELECT id + 10, a || '2', b FROM d.t WHERE id = 3;");
        CHECK(column_of(session, "SELECT a FROM d.t WHERE id = 13;") == list_t{"pq2"});
        require_ok(session, "DELETE FROM d.t WHERE a || b = 'pqzwv';");
        CHECK(column_of(session, "SELECT a FROM d.t WHERE id = 3;").empty());
    }
}

TEST_CASE("integration::cpp::string_functions::like over an expression") {
    auto instance = test_make_otterbrix(fresh_config("like"));
    connection_t session(instance);
    using list_t = std::vector<std::string>;

    require_ok(session, "CREATE SCHEMA d;");
    require_ok(session, "CREATE TABLE d.t (id BIGINT, a TEXT, b TEXT);");
    require_ok(session,
               "INSERT INTO d.t (id, a, b) VALUES (1, 'x', 'apple'), (2, 'x', NULL), (3, 'y', 'Avocado'), "
               "(14, 'y', 'plum');");

    SECTION("predicate") {
        CHECK(column_of(session, "SELECT b FROM d.t WHERE a || b LIKE 'xa%';") == list_t{"apple"});
        CHECK(column_of(session, "SELECT b FROM d.t WHERE upper(b) LIKE 'A%' ORDER BY id;") ==
              list_t{"apple", "Avocado"});
        CHECK(column_of(session, "SELECT b FROM d.t WHERE lower(b) NOT LIKE 'a%';") == list_t{"plum"});
        CHECK(column_of(session, "SELECT b FROM d.t WHERE a || b ILIKE 'YA%';") == list_t{"Avocado"});
        CHECK(column_of(session, "SELECT b FROM d.t WHERE a || b NOT ILIKE 'YA%' ORDER BY id;") ==
              list_t{"apple", "plum"});
        CHECK(column_of(session, "SELECT b FROM d.t WHERE id::text LIKE '1%' ORDER BY id;") == list_t{"apple", "plum"});
        CHECK(column_of(session, "SELECT b FROM d.t WHERE coalesce(b, 'none') LIKE 'n%';") == list_t{"<null>"});
        CHECK(column_of(session, "SELECT b FROM d.t WHERE (CASE WHEN id = 1 THEN 'one' ELSE b END) LIKE 'one';") ==
              list_t{"apple"});
        CHECK(column_of(session, "SELECT b FROM d.t WHERE NOT (a || b LIKE 'x%') ORDER BY id;") ==
              list_t{"Avocado", "plum"});
        CHECK(column_of(session, "SELECT b FROM d.t WHERE upper(b) LIKE 'A%' AND a || b LIKE 'y%';") ==
              list_t{"Avocado"});
        CHECK(column_of(session, "SELECT b FROM d.t WHERE 'abc' LIKE 'x%';").empty());
        CHECK(column_of(session, "SELECT b FROM d.t WHERE 'abc' LIKE 'a%';").size() == 4);
        CHECK(column_of(session, "SELECT b FROM d.t WHERE upper(b) LIKE NULL;").empty());
    }
    SECTION("join") {
        CHECK(column_of(session, "SELECT l.b FROM d.t l JOIN d.t r ON l.id = r.id AND l.a || r.b LIKE 'xa%';") ==
              list_t{"apple"});
    }
    SECTION("projection") {
        auto cursor = session.execute("SELECT a || b LIKE 'x%' AS matched FROM d.t ORDER BY id;");
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 4);
        CHECK(cell<bool>(cursor, 0, 0));
        CHECK(null_cell(cursor, 0, 1));
        CHECK_FALSE(cell<bool>(cursor, 0, 2));
        CHECK(holds(session, "'abc' LIKE 'a%'"));
        CHECK(
            column_of(session, "SELECT CASE WHEN upper(b) LIKE 'A%' THEN 'yes' ELSE 'no' END FROM d.t ORDER BY id;") ==
            list_t{"yes", "no", "yes", "no"});
    }
    SECTION("over a group") {
        CHECK(column_of(session, "SELECT a FROM d.t GROUP BY a HAVING max(b) LIKE 'pl%';") == list_t{"y"});
        CHECK(column_of(session, "SELECT a FROM d.t GROUP BY a HAVING max(b) NOT LIKE 'pl%';") == list_t{"x"});
        CHECK(column_of(session, "SELECT a FROM d.t GROUP BY a HAVING max(b) || '!' ILIKE 'APP%';") == list_t{"x"});
        CHECK(column_of(session, "SELECT a FROM d.t GROUP BY a HAVING a || '!' LIKE 'y_';") == list_t{"y"});
        auto cursor = session.execute("SELECT max(b) LIKE 'pl%' AS matched FROM d.t GROUP BY a ORDER BY a;");
        INFO((cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 2);
        CHECK_FALSE(cell<bool>(cursor, 0, 0));
        CHECK(cell<bool>(cursor, 0, 1));
    }
    SECTION("write") {
        require_ok(session, "UPDATE d.t SET a = 'z' WHERE upper(b) LIKE 'PL%';");
        CHECK(column_of(session, "SELECT b FROM d.t WHERE a = 'z';") == list_t{"plum"});
        require_ok(session, "DELETE FROM d.t WHERE a || b LIKE 'zp%';");
        CHECK(column_of(session, "SELECT b FROM d.t WHERE id = 14;").empty());
    }
    SECTION("not a string") {
        CHECK(session.execute("SELECT b FROM d.t WHERE id + 1 LIKE '1%';")->is_error());
        CHECK(session.execute("SELECT b FROM d.t WHERE upper(b) LIKE 1;")->is_error());
    }
}

TEST_CASE("integration::cpp::string_functions::lists") {
    auto instance = test_make_otterbrix(fresh_config("lists"));
    connection_t session(instance);
    using list_t = std::vector<std::string>;
    const std::string null = "<null>";

    CHECK(list_of(session, "string_to_array('xx~~yy~~zz', '~~')") == list_t{"xx", "yy", "zz"});
    CHECK(list_of(session, "string_to_array('xx~yy~zz', '~', 'yy')") == list_t{"xx", null, "zz"});
    CHECK(list_of(session, "string_to_array('a,,b,', ',')") == list_t{"a", "", "b", ""});
    CHECK(list_of(session, "string_to_array('aéb', NULL)") == list_t{"a", "é", "b"});
    CHECK(list_of(session, "string_to_array('a,b', '')") == list_t{"a,b"});
    CHECK(list_of(session, "string_to_array('', ',')").empty());
    CHECK(is_null(session, "string_to_array(NULL, ',')"));

    CHECK(list_of(session, "regexp_match('foobarbequebaz', '(bar)(beque)')") == list_t{"bar", "beque"});
    CHECK(list_of(session, "regexp_match('foobarbequebaz', 'bar.*que')") == list_t{"barbeque"});
    CHECK(list_of(session, "regexp_match('abc', '(x)?(B)', 'i')") == list_t{null, "b"});
    CHECK(is_null(session, "regexp_match('abc', 'x')"));
    CHECK(refused(session, "regexp_match('abc', 'b', 'g')"));

    CHECK(list_of(session, "regexp_split_to_array('hello world', '\\s+')") == list_t{"hello", "world"});
    CHECK(list_of(session, "regexp_split_to_array('héy', '\\s*')") == list_t{"h", "é", "y"});
    CHECK(list_of(session, "regexp_split_to_array(',a,', ',')") == list_t{"", "a", ""});
    CHECK(list_of(session, "regexp_split_to_array('abc', 'x')") == list_t{"abc"});
    CHECK(list_of(session, "regexp_split_to_array('aXbxc', 'x', 'i')") == list_t{"a", "b", "c"});
    CHECK(refused(session, "regexp_split_to_array('abc', 'b', 'g')"));

    CHECK(list_of(session, R"(parse_ident('"SomeSchema".someTable'))") == list_t{"SomeSchema", "sometable"});
    CHECK(list_of(session, R"(parse_ident(' a . "b""c" '))") == list_t{"a", "b\"c"});
    CHECK(list_of(session, "parse_ident('foo.bar()', false)") == list_t{"foo", "bar"});
    for (const char* call : {"parse_ident('foo.bar()')",
                             "parse_ident('foo.')",
                             "parse_ident('.foo')",
                             "parse_ident('')",
                             R"(parse_ident('""'))",
                             R"(parse_ident('"open'))"}) {
        INFO(call);
        CHECK(refused(session, call));
    }
}

TEST_CASE("integration::cpp::string_functions::tables") {
    auto instance = test_make_otterbrix(fresh_config("tables"));
    connection_t session(instance);
    using list_t = std::vector<std::string>;
    const std::string null = "<null>";

    CHECK(column_of(session, "SELECT * FROM string_to_table('xx~^~yy~^~zz', '~^~');") == list_t{"xx", "yy", "zz"});
    CHECK(column_of(session, "SELECT * FROM string_to_table('a,b', ',', 'b');") == list_t{"a", null});
    CHECK(column_of(session, "SELECT * FROM string_to_table('éa', NULL);") == list_t{"é", "a"});
    CHECK(column_of(session, "SELECT * FROM string_to_table('', ',');").empty());
    CHECK(column_of(session, "SELECT * FROM string_to_table(NULL, ',');").empty());
    CHECK(column_of(session, "SELECT * FROM regexp_split_to_table('hello  world', '\\s+');") ==
          list_t{"hello", "world"});
    CHECK(column_of(session, "SELECT * FROM regexp_split_to_table('abc', NULL);").empty());
    CHECK(column_of(session, "SELECT * FROM upper('abc');") == list_t{"ABC"});

    SECTION("every match") {
        auto cursor =
            session.execute("SELECT * FROM regexp_matches('foobarbequebazilbarfbonk', '(b[^b]+)(b[^b]+)', 'g');");
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 2);
        CHECK(list_cell(cursor, 0, 0) == list_t{"bar", "beque"});
        CHECK(list_cell(cursor, 0, 1) == list_t{"bazil", "barf"});
    }
    SECTION("first match") {
        auto cursor = session.execute("SELECT * FROM regexp_matches('abab', 'b');");
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        CHECK(list_cell(cursor, 0, 0) == list_t{"b"});
    }
    SECTION("no match") {
        auto cursor = session.execute("SELECT * FROM regexp_matches('abab', 'x');");
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 0);
    }
    SECTION("more rows than a chunk holds") {
        auto cursor = session.execute("SELECT * FROM string_to_table('" + std::string(1500, 'x') + "', NULL);");
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1500);
        REQUIRE(cell<std::string_view>(cursor, 0, 1499) == "x");
    }
    SECTION("a list per row") {
        require_ok(session, "CREATE SCHEMA d;");
        require_ok(session, "CREATE TABLE d.t (id BIGINT, path TEXT);");
        constexpr uint64_t rows = 1500;
        std::string insert = "INSERT INTO d.t (id, path) VALUES ";
        for (uint64_t id = 0; id < rows; ++id) {
            insert += (id > 0 ? ", (" : "(") + std::to_string(id) + ", " +
                      (id % 5 == 0 ? std::string{"NULL"} : "'a/" + std::to_string(id) + "/b'") + ")";
        }
        require_ok(session, insert + ";");
        auto cursor = session.execute("SELECT string_to_array(path, '/'), concat(id, ':', path) FROM d.t ORDER BY id;");
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == rows);
        for (uint64_t row = 0; row < rows; ++row) {
            INFO("row " << row);
            const auto id = std::to_string(row);
            if (row % 5 == 0) {
                REQUIRE(null_cell(cursor, 0, row));
                REQUIRE(cell<std::string_view>(cursor, 1, row) == id + ":");
                continue;
            }
            REQUIRE(list_cell(cursor, 0, row) == list_t{"a", id, "b"});
            REQUIRE(cell<std::string_view>(cursor, 1, row) == id + ":a/" + id + "/b");
        }

        auto pieces = session.execute("SELECT * FROM d.t, string_to_table(t.path, '/');");
        INFO((pieces->is_error() ? pieces->get_error().what : ""));
        REQUIRE(pieces->is_success());
        REQUIRE(pieces->size() == (rows - rows / 5) * 3);
    }
}

TEST_CASE("integration::cpp::string_functions::columns") {
    auto instance = test_make_otterbrix(fresh_config("columns"));
    connection_t session(instance);

    require_ok(session, "CREATE SCHEMA d;");
    require_ok(session, "CREATE TABLE d.t (id BIGINT, name TEXT, n INTEGER, pattern TEXT);");
    // 1500 rows: more than one chunk, the second one partial; every third name is NULL.
    constexpr int rows = 1500;
    std::string insert = "INSERT INTO d.t (id, name, n, pattern) VALUES ";
    for (int id = 0; id < rows; ++id) {
        insert += (id > 0 ? ", (" : "(") + std::to_string(id) + ", " +
                  (id % 3 == 0 ? std::string{"NULL"} : "'  né" + std::to_string(id) + "'") + ", " +
                  std::to_string(id % 4) + ", " + (id % 2 == 0 ? "'[0-9]'" : "'é'") + ")";
    }
    require_ok(session, insert + ";");

    SECTION("projection") {
        auto cursor = session.execute("SELECT btrim(name), left(btrim(name), n), regexp_count(name, pattern), "
                                      "quote_nullable(name) FROM d.t ORDER BY id;");
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == rows);
        for (uint64_t row = 0; row < rows; ++row) {
            INFO("row " << row);
            if (row % 3 == 0) {
                REQUIRE(null_cell(cursor, 0, row));
                REQUIRE(null_cell(cursor, 1, row));
                REQUIRE(null_cell(cursor, 2, row));
                REQUIRE(cell<std::string_view>(cursor, 3, row) == "NULL");
                continue;
            }
            const auto digits = std::to_string(row);
            const std::string name = "né" + digits;
            const std::vector<std::string> prefixes{"", "n", "né", "né" + digits.substr(0, 1)};
            REQUIRE(cell<std::string_view>(cursor, 0, row) == name);
            REQUIRE(cell<std::string_view>(cursor, 1, row) == prefixes[row % 4]);
            REQUIRE(cell<int32_t>(cursor, 2, row) == (row % 2 == 0 ? static_cast<int32_t>(digits.size()) : 1));
            REQUIRE(cell<std::string_view>(cursor, 3, row) == "'  " + name + "'");
        }
    }
    SECTION("predicate") {
        auto cursor = session.execute("SELECT id FROM d.t WHERE strpos(name, '1499') = 5;");
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        REQUIRE(cell<int64_t>(cursor, 0, 0) == 1499);
    }
    SECTION("group key") {
        auto cursor = session.execute("SELECT right(name, 1) AS last, count(*) FROM d.t WHERE name IS NOT NULL "
                                      "GROUP BY right(name, 1);");
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 10);
    }
    SECTION("untyped NULL") {
        CHECK(is_null(session, "substr(NULL, 1)"));
        CHECK(is_null(session, "split_part('a', NULL, 1)"));
        CHECK(is_null(session, "regexp_substr(NULL, 'a')"));
    }
}
