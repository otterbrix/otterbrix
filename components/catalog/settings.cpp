#include "settings.hpp"

#include "place.hpp"

#include <components/types/types.hpp>
#include <core/date/time_zone.hpp>

#include <algorithm>
#include <array>
#include <cassert>
#include <cctype>
#include <charconv>
#include <cstdlib>
#include <string>

namespace components::catalog {

    namespace {

        constexpr std::array<setting_def_t, 15> known_settings{
            setting_def_t{"timezone",
                          "TimeZone",
                          setting_id::timezone,
                          "Sets the time zone for displaying and interpreting time stamps."},
            setting_def_t{"autocommit",
                          "autocommit",
                          setting_id::autocommit,
                          "Sets whether a statement outside a transaction block commits by itself."},
            setting_def_t{"search_path",
                          "search_path",
                          setting_id::search_path,
                          "Sets the schema search order for names that are not schema-qualified."},
            setting_def_t{"default_transaction_read_only",
                          "default_transaction_read_only",
                          setting_id::default_transaction_read_only,
                          "Sets the default read-only status of new transactions."},
            setting_def_t{"transaction_read_only",
                          "transaction_read_only",
                          setting_id::transaction_read_only,
                          "Sets the current transaction's read-only status."},
            setting_def_t{"default_transaction_isolation",
                          "default_transaction_isolation",
                          setting_id::default_transaction_isolation,
                          "Sets the transaction isolation level of each new transaction."},
            setting_def_t{"transaction_isolation",
                          "transaction_isolation",
                          setting_id::transaction_isolation,
                          "Sets the current transaction's isolation level."},
            setting_def_t{"default_transaction_deferrable",
                          "default_transaction_deferrable",
                          setting_id::default_transaction_deferrable,
                          "Sets the default deferrable status of new transactions."},
            setting_def_t{"transaction_deferrable",
                          "transaction_deferrable",
                          setting_id::transaction_deferrable,
                          "Whether to defer a read-only serializable transaction until it can be executed with no "
                          "possible serialization failures."},
            setting_def_t{"sql_mode",
                          "sql_mode",
                          setting_id::sql_mode,
                          "MySQL's SQL modes; only the ones the engine always follows can be set."},
            setting_def_t{"sql_select_limit",
                          "sql_select_limit",
                          setting_id::sql_select_limit,
                          "MySQL's limit on the rows of a SELECT; only no limit can be set."},
            setting_def_t{"sql_auto_is_null",
                          "sql_auto_is_null",
                          setting_id::sql_auto_is_null,
                          "MySQL's IS NULL finding the last generated id; only off can be set."},
            setting_def_t{"wait_timeout",
                          "wait_timeout",
                          setting_id::wait_timeout,
                          "Seconds the host waits for a statement on an idle connection."},
            setting_def_t{"net_read_timeout",
                          "net_read_timeout",
                          setting_id::net_read_timeout,
                          "Seconds the host waits for more data while it reads from a connection."},
            setting_def_t{"net_write_timeout",
                          "net_write_timeout",
                          setting_id::net_write_timeout,
                          "Seconds the host waits for a block to be written to a connection."}};

        constexpr std::string_view repeatable_read = "repeatable read";

        // MySQL's default of sql_select_limit: the most rows a table may have.
        constexpr std::string_view no_select_limit = "18446744073709551615";

        // The bounds MySQL gives wait_timeout: a second to a year.
        constexpr uint32_t max_timeout_seconds = 31536000;

        core::result_wrapper_t<uint32_t>
        timeout_seconds(std::string_view sql_name, std::string_view raw, std::pmr::memory_resource* resource) {
            uint32_t seconds = 0;
            const auto parsed = std::from_chars(raw.data(), raw.data() + raw.size(), seconds);
            if (parsed.ec != std::errc{} || parsed.ptr != raw.data() + raw.size() || seconds == 0 ||
                seconds > max_timeout_seconds) {
                return core::error_t(core::error_code_t::invalid_parameter,
                                     std::pmr::string{std::string(sql_name) + " takes 1 to " +
                                                          std::to_string(max_timeout_seconds) + " seconds, not '" +
                                                          std::string(raw) + "'",
                                                      resource});
            }
            return seconds;
        }

        core::result_wrapper_t<std::pmr::string>
        canonical_timeout(std::string_view sql_name, std::string_view raw, std::pmr::memory_resource* resource) {
            auto seconds = timeout_seconds(sql_name, raw, resource);
            if (seconds.has_error()) {
                return seconds.error();
            }
            return std::pmr::string{std::to_string(seconds.value()), resource};
        }

        std::string to_lower(std::string_view text) {
            std::string lowered(text);
            std::transform(lowered.begin(), lowered.end(), lowered.begin(), [](unsigned char character) {
                return static_cast<char>(std::tolower(character));
            });
            return lowered;
        }

        core::result_wrapper_t<std::pmr::string>
        canonical_boolean(std::string_view sql_name, std::string_view raw, std::pmr::memory_resource* resource) {
            const auto lowered = to_lower(raw);
            if (lowered == "on" || lowered == "true" || lowered == "1") {
                return std::pmr::string{"on", resource};
            }
            if (lowered == "off" || lowered == "false" || lowered == "0") {
                return std::pmr::string{"off", resource};
            }
            return core::error_t(core::error_code_t::invalid_parameter,
                                 std::pmr::string{std::string(sql_name) + " takes on/off, true/false or 1/0, not '" +
                                                      std::string(raw) + "'",
                                                  resource});
        }

    } // namespace

    setting_assignment_t::setting_assignment_t(setting_id id,
                                               std::string_view value,
                                               std::pmr::memory_resource* resource)
        : id(id)
        , is_default(false)
        , value(value, resource) {}

    setting_assignment_t setting_assignment_t::to_default(setting_id id, std::pmr::memory_resource* resource) {
        setting_assignment_t assignment{id, std::string_view{}, resource};
        assignment.is_default = true;
        return assignment;
    }

    std::span<const setting_def_t> all_settings() noexcept { return known_settings; }

    const setting_def_t* find_setting_by_sql_name(std::string_view sql_name) noexcept {
        const auto lowered = to_lower(sql_name);
        for (const auto& setting : known_settings) {
            if (setting.sql_name == lowered) {
                return &setting;
            }
        }
        return nullptr;
    }

    const setting_def_t& find_setting_by_id(setting_id id) noexcept {
        for (const auto& setting : known_settings) {
            if (setting.id == id) {
                return setting;
            }
        }
        assert(false && "a setting_id with no row in known_settings");
        std::abort();
    }

    std::pmr::string
    current_setting_value(const session_catalog_t& cache, setting_id id, std::pmr::memory_resource* resource) {
        switch (id) {
            case setting_id::timezone:
                return std::pmr::string{cache.timezone_name.data(), cache.timezone_name.size(), resource};
            case setting_id::autocommit:
                return std::pmr::string{cache.autocommit ? "on" : "off", resource};
            case setting_id::search_path:
                return std::pmr::string{cache.search_path.data(), cache.search_path.size(), resource};
            case setting_id::default_transaction_read_only:
                return std::pmr::string{cache.default_transaction_read_only ? "on" : "off", resource};
            case setting_id::transaction_read_only:
                return std::pmr::string{cache.transaction_read_only ? "on" : "off", resource};
            case setting_id::default_transaction_isolation:
            case setting_id::transaction_isolation:
                return std::pmr::string{repeatable_read, resource};
            case setting_id::default_transaction_deferrable:
            case setting_id::transaction_deferrable:
                return std::pmr::string{"off", resource};
            case setting_id::sql_mode:
                return cache.sql_mode.to_string(resource);
            case setting_id::sql_select_limit:
                return std::pmr::string{no_select_limit, resource};
            case setting_id::sql_auto_is_null:
                return std::pmr::string{"off", resource};
            case setting_id::wait_timeout:
                return std::pmr::string{std::to_string(cache.wait_timeout), resource};
            case setting_id::net_read_timeout:
                return std::pmr::string{std::to_string(cache.net_read_timeout), resource};
            case setting_id::net_write_timeout:
                return std::pmr::string{std::to_string(cache.net_write_timeout), resource};
        }
        assert(false && "a setting_id with no value in the cache");
        std::abort();
    }

    bool boolean_setting_value(std::string_view canonical) noexcept { return canonical == "on"; }

    core::result_wrapper_t<std::pmr::string>
    canonical_setting_value(setting_id id, std::string_view raw, std::pmr::memory_resource* resource) {
        switch (id) {
            case setting_id::timezone: {
                const auto lowered = to_lower(raw);
                core::date::time_zone_t zone;
                if (!core::date::setting_time_zone(lowered, &zone)) {
                    return core::error_t(
                        core::error_code_t::invalid_parameter,
                        std::pmr::string{"unrecognized timezone: '" + std::string(raw) + "'", resource});
                }
                return std::pmr::string{lowered.data(), lowered.size(), resource};
            }
            case setting_id::autocommit:
                return canonical_boolean("autocommit", raw, resource);
            case setting_id::search_path:
                return canonical_search_path(raw, resource);
            case setting_id::default_transaction_read_only:
                return canonical_boolean("default_transaction_read_only", raw, resource);
            case setting_id::transaction_read_only:
                return canonical_boolean("transaction_read_only", raw, resource);
            case setting_id::default_transaction_isolation:
            case setting_id::transaction_isolation:
                return isolation_level_of(raw, resource);
            case setting_id::default_transaction_deferrable:
                return canonical_boolean("default_transaction_deferrable", raw, resource);
            case setting_id::transaction_deferrable:
                return canonical_boolean("transaction_deferrable", raw, resource);
            case setting_id::sql_mode: {
                auto mode = parse_sql_mode(raw, resource);
                if (mode.has_error()) {
                    return mode.error();
                }
                return mode.value().to_string(resource);
            }
            case setting_id::sql_select_limit:
                if (raw != no_select_limit) {
                    return core::error_t(core::error_code_t::unimplemented_yet,
                                         std::pmr::string{"sql_select_limit is not supported: it takes DEFAULT or " +
                                                              std::string(no_select_limit) + ", no limit",
                                                          resource});
                }
                return std::pmr::string{no_select_limit, resource};
            case setting_id::sql_auto_is_null: {
                auto value = canonical_boolean("sql_auto_is_null", raw, resource);
                if (!value.has_error() && boolean_setting_value(value.value())) {
                    return core::error_t(core::error_code_t::unimplemented_yet,
                                         std::pmr::string{"sql_auto_is_null = 1 is not supported", resource});
                }
                return value;
            }
            case setting_id::wait_timeout:
                return canonical_timeout("wait_timeout", raw, resource);
            case setting_id::net_read_timeout:
                return canonical_timeout("net_read_timeout", raw, resource);
            case setting_id::net_write_timeout:
                return canonical_timeout("net_write_timeout", raw, resource);
        }
        return core::error_t(core::error_code_t::internal_error, std::pmr::string{"unknown setting", resource});
    }

    core::result_wrapper_t<std::pmr::string> isolation_level_of(std::string_view written,
                                                                std::pmr::memory_resource* resource) {
        const auto level = to_lower(written);
        if (level == "serializable") {
            return core::error_t(core::error_code_t::unimplemented_yet,
                                 std::pmr::string{"transaction isolation level serializable is not supported: "
                                                  "transactions run at repeatable read",
                                                  resource});
        }
        if (level != "read uncommitted" && level != "read committed" && level != repeatable_read) {
            return core::error_t(
                core::error_code_t::invalid_parameter,
                std::pmr::string{"invalid transaction isolation level: '" + std::string{written} + "'", resource});
        }
        return std::pmr::string{repeatable_read, resource};
    }

    core::error_t
    set_setting(session_catalog_t& cache, setting_id id, std::string_view raw, std::pmr::memory_resource* resource) {
        auto canonical = canonical_setting_value(id, raw, resource);
        if (canonical.has_error()) {
            return canonical.error();
        }
        const std::string_view value{canonical.value().data(), canonical.value().size()};
        switch (id) {
            case setting_id::timezone: {
                core::date::time_zone_t zone;
                [[maybe_unused]] const bool recognized = core::date::setting_time_zone(value, &zone);
                assert(recognized && "canonical_setting_value passed a timezone the recognizer then refused");
                cache.timezone_name = std::string(value);
                cache.timezone_offset = zone;
                return core::error_t::no_error();
            }
            case setting_id::autocommit:
                cache.autocommit = boolean_setting_value(value);
                return core::error_t::no_error();
            case setting_id::search_path:
                cache.search_path = std::string(value);
                return core::error_t::no_error();
            case setting_id::default_transaction_read_only:
                cache.default_transaction_read_only = boolean_setting_value(value);
                cache.transaction_read_only = cache.default_transaction_read_only;
                return core::error_t::no_error();
            case setting_id::transaction_read_only:
                cache.transaction_read_only = boolean_setting_value(value);
                return core::error_t::no_error();
            case setting_id::default_transaction_isolation:
            case setting_id::transaction_isolation:
                // Every level a transaction may ask for runs as the one the engine has.
                return core::error_t::no_error();
            case setting_id::default_transaction_deferrable:
            case setting_id::transaction_deferrable:
                // Deferring only waits out a read-only serializable transaction's snapshot, and none runs serializable.
                return core::error_t::no_error();
            case setting_id::sql_mode: {
                auto mode = parse_sql_mode(value, resource);
                if (mode.has_error()) {
                    return mode.error();
                }
                cache.sql_mode = mode.value();
                return core::error_t::no_error();
            }
            case setting_id::sql_select_limit:
            case setting_id::sql_auto_is_null:
                // The one value each takes is what the engine does.
                return core::error_t::no_error();
            case setting_id::wait_timeout:
            case setting_id::net_read_timeout:
            case setting_id::net_write_timeout: {
                auto seconds = timeout_seconds(find_setting_by_id(id).sql_name, value, resource);
                if (seconds.has_error()) {
                    return seconds.error();
                }
                auto& timeout = id == setting_id::wait_timeout       ? cache.wait_timeout
                                : id == setting_id::net_read_timeout ? cache.net_read_timeout
                                                                     : cache.net_write_timeout;
                timeout = seconds.value();
                return core::error_t::no_error();
            }
        }
        return core::error_t(core::error_code_t::internal_error, std::pmr::string{"unknown setting", resource});
    }

} // namespace components::catalog
