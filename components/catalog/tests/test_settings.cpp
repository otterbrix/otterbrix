#include <catch2/catch_test_macros.hpp>
#include <components/catalog/settings.hpp>

#include <string>

using namespace components::catalog;

namespace {
    auto* resource = std::pmr::new_delete_resource();

    std::string canonical(setting_id id, std::string_view raw) {
        auto value = canonical_setting_value(id, raw, resource);
        REQUIRE_FALSE(value.has_error());
        return std::string(value.value().data(), value.value().size());
    }
} // namespace

TEST_CASE("catalog::settings::try_invalid_values") {
    const session_catalog_t before;
    session_catalog_t cache;

    const std::pair<setting_id, std::string_view> refusals[] = {{setting_id::timezone, "Not/A_Real_Zone_XYZ"},
                                                                {setting_id::timezone, ""},
                                                                {setting_id::autocommit, "yes"},
                                                                {setting_id::autocommit, "2"},
                                                                {setting_id::autocommit, ""}};

    for (const auto& [id, raw] : refusals) {
        CAPTURE(find_setting_by_id(id).sql_name, raw);
        REQUIRE(set_setting(cache, id, raw, resource).contains_error());
        REQUIRE(cache.timezone_name == before.timezone_name);
        REQUIRE(cache.timezone_offset.offset_at(core::date::timestamptz_t{}) ==
                before.timezone_offset.offset_at(core::date::timestamptz_t{}));
        REQUIRE(cache.autocommit == before.autocommit);
    }
}

TEST_CASE("catalog::settings::case_insensitive_storage") {
    REQUIRE(canonical(setting_id::timezone, "Europe/London") == "europe/london");
    REQUIRE(canonical(setting_id::timezone, "EUROPE/LONDON") == "europe/london");

    for (std::string_view truthy : {"on", "ON", "true", "True", "1"}) {
        REQUIRE(canonical(setting_id::autocommit, truthy) == "on");
    }
    for (std::string_view falsy : {"off", "OFF", "false", "False", "0"}) {
        REQUIRE(canonical(setting_id::autocommit, falsy) == "off");
    }
}

TEST_CASE("catalog::settings::isolation_levels") {
    for (std::string_view level : {"read uncommitted", "READ COMMITTED", "Repeatable Read"}) {
        CAPTURE(level);
        REQUIRE(canonical(setting_id::transaction_isolation, level) == "repeatable read");
        REQUIRE(canonical(setting_id::default_transaction_isolation, level) == "repeatable read");
    }
    REQUIRE(canonical_setting_value(setting_id::transaction_isolation, "serializable", resource).error().type ==
            core::error_code_t::unimplemented_yet);
    REQUIRE(canonical_setting_value(setting_id::transaction_isolation, "snapshot", resource).error().type ==
            core::error_code_t::invalid_parameter);
    const session_catalog_t cache;
    REQUIRE(current_setting_value(cache, setting_id::transaction_isolation, resource) == "repeatable read");
}

TEST_CASE("catalog::settings::mysql_settings") {
    session_catalog_t cache;

    // The built-in value of each is one it takes.
    for (const auto& setting : all_settings()) {
        CAPTURE(setting.sql_name);
        const auto built_in = current_setting_value(cache, setting.id, resource);
        REQUIRE(canonical(setting.id, built_in) == built_in);
    }

    REQUIRE(canonical(setting_id::sql_mode, " strict_all_tables,,ansi_quotes") == "ANSI_QUOTES,STRICT_ALL_TABLES");
    REQUIRE(canonical(setting_id::sql_mode, "TRADITIONAL") ==
            "STRICT_TRANS_TABLES,STRICT_ALL_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,"
            "NO_ENGINE_SUBSTITUTION");
    for (std::string_view mode : {"", "ANSI", "NO_ENGINE_SUBSTITUTION", "STRICT_ALL_TABLES,HIGH_NOT_PRECEDENCE"}) {
        CAPTURE(mode);
        REQUIRE(set_setting(cache, setting_id::sql_mode, mode, resource).type == core::error_code_t::unimplemented_yet);
    }

    REQUIRE(canonical(setting_id::sql_auto_is_null, "0") == "off");
    REQUIRE(set_setting(cache, setting_id::sql_auto_is_null, "1", resource).type ==
            core::error_code_t::unimplemented_yet);
    REQUIRE(set_setting(cache, setting_id::sql_select_limit, "10", resource).type ==
            core::error_code_t::unimplemented_yet);

    for (auto id : {setting_id::wait_timeout, setting_id::net_read_timeout, setting_id::net_write_timeout}) {
        CAPTURE(find_setting_by_id(id).sql_name);
        REQUIRE_FALSE(set_setting(cache, id, "31536000", resource).contains_error());
        for (std::string_view seconds : {"", "0", "-1", "1.5", "31536001", "99999999999", "10s"}) {
            CAPTURE(seconds);
            REQUIRE(set_setting(cache, id, seconds, resource).contains_error());
        }
        REQUIRE(current_setting_value(cache, id, resource) == "31536000");
    }
}

TEST_CASE("catalog::settings::the_known_settings") {
    REQUIRE(all_settings().size() == 15);
    REQUIRE(find_setting_by_sql_name("TimeZone") != nullptr);
    REQUIRE(find_setting_by_sql_name("autocommit") != nullptr);
    REQUIRE(find_setting_by_sql_name("search_path") != nullptr);
    REQUIRE(find_setting_by_sql_name("default_transaction_read_only") != nullptr);
    REQUIRE(find_setting_by_sql_name("transaction_read_only") != nullptr);
    REQUIRE(find_setting_by_sql_name("default_transaction_isolation") != nullptr);
    REQUIRE(find_setting_by_sql_name("transaction_isolation") != nullptr);
    REQUIRE(find_setting_by_sql_name("default_transaction_deferrable") != nullptr);
    REQUIRE(find_setting_by_sql_name("transaction_deferrable") != nullptr);
    REQUIRE(find_setting_by_sql_name("decimal_width") == nullptr);
    REQUIRE(find_setting_by_sql_name("decimal_scale") == nullptr);
}
