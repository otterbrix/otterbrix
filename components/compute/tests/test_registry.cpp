#include <catch2/catch_test_macros.hpp>
#include <components/compute/function.hpp>

using namespace components::compute;

TEST_CASE("components::compute::registry::basic") {
    core::pmr::otterbrix_resource resource;
    function_registry_t builtins(&resource);
    register_default_functions(builtins);
    auto* reg = &builtins;
    auto registered_functions = reg->get_functions();

    SECTION("registries are independent") {
        function_registry_t other(&resource);
        register_default_functions(other);
        auto added = other.add_function(
            core::pmr::make_polymorphic_unique<vector_function>(&resource,
                                                                "only_in_other",
                                                                arity::unary(),
                                                                function_doc{&resource},
                                                                /*available_kernel_slots=*/size_t{1},
                                                                components::compute::volatility_t::volatile_));
        REQUIRE_FALSE(added.has_error());
        REQUIRE(other.find_functions("only_in_other").size() == 1);
        REQUIRE(reg->find_functions("only_in_other").empty());
    }

    SECTION("all function names present") { REQUIRE(registered_functions.size() >= 5); }

    SECTION("aggregate functions exist") {
        for (const auto& [name, uid] : registered_functions) {
            auto* fn = reg->get_function(uid);
            REQUIRE(fn != nullptr);
            REQUIRE(fn->name() == name);
            if (name == "count") {
                REQUIRE(fn->fn_arity().num_args == 0);
                REQUIRE(fn->fn_arity().varargs == true);
            } else if (name == "substring") {
                // SUBSTRING(s, start[, len]) — 2 or 3 args
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == true);
            } else if (name == "regexp_replace") {
                // regexp_replace(string, pattern, replacement[, flags]),
                // (string, pattern, replacement, start[, N[, flags]]) — 3 to 6 args
                REQUIRE(fn->fn_arity().num_args == 3);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == 5);
            } else if (name == "regexp_like") {
                // regexp_like(subject, pattern[, flags]) — 2 or 3 args
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == 2);
            } else if (name == "like_match") {
                // like_match(subject, pattern, mode)
                REQUIRE(fn->fn_arity().num_args == 3);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "boolean_test") {
                // boolean_test(value, test)
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "generate_series") {
                // generate_series(start, stop[, step]) — 2 or 3 args
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == true);
            } else if (name == "convert_tz") {
                // convert_tz(dt, from_tz, to_tz)
                REQUIRE(fn->fn_arity().num_args == 3);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "timezone") {
                // timezone(zone text | interval, timestamp | timestamptz | timetz): (text, timetz) is volatile, a
                // builtin of its own, and so is the stable timezone(timestamp | timestamptz | timetz)
                REQUIRE(fn->fn_arity().varargs == false);
                if (fn->volatility() == volatility_t::volatile_) {
                    REQUIRE(fn->fn_arity().num_args == 2);
                    REQUIRE(fn->num_kernels() == 1);
                } else if (fn->volatility() == volatility_t::stable) {
                    REQUIRE(fn->fn_arity().num_args == 1);
                    REQUIRE(fn->num_kernels() == 3);
                } else {
                    REQUIRE(fn->fn_arity().num_args == 2);
                    REQUIRE(fn->num_kernels() == 5);
                }
            } else if (name == "now" || name == "transaction_timestamp" || name == "statement_timestamp" ||
                       name == "clock_timestamp" || name == "timeofday" || name == "current_date") {
                REQUIRE(fn->fn_arity().num_args == 0);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "current_time" || name == "current_timestamp" || name == "localtime" ||
                       name == "localtimestamp") {
                // current_time [(precision)]
                REQUIRE(fn->fn_arity().num_args == 0);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == 2);
            } else if (name == "make_interval") {
                // a kernel per number of fields given, 0 to 7
                REQUIRE(fn->fn_arity().num_args == 0);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == 8);
            } else if (name == "make_date" || name == "make_time" || name == "date_bin") {
                REQUIRE(fn->fn_arity().num_args == 3);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "make_timestamp" || name == "make_timestamptz") {
                // make_timestamptz(year, month, day, hour, min, sec [, zone])
                REQUIRE(fn->fn_arity().num_args == 6);
                REQUIRE(fn->num_kernels() == (name == "make_timestamp" ? 1 : 2));
            } else if (name == "date_add" || name == "date_subtract") {
                // date_add(timestamptz, interval [, zone])
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == 2);
            } else if (name == "to_char" || name == "to_date" || name == "to_number" ||
                       (name == "to_timestamp" && fn->volatility() == volatility_t::stable)) {
                // to_char(value, format); to_timestamp(text, format) is a builtin of its own beside
                // to_timestamp(double precision)
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "overlaps") {
                // an end or a length in either period, and a form of four times
                REQUIRE(fn->fn_arity().num_args == 4);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 5);
            } else if (name == "format_type") {
                // format_type(type_oid, typmod) and the three lists of the types the place sees the executor binds
                REQUIRE(fn->fn_arity().num_args == 5);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "date_trunc") {
                // date_trunc(unit, timestamp | timestamptz [, zone] | date | interval) — 2 or 3 args
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == 5);
            } else if (name == "date_part") {
                // date_part(unit, timestamp | timestamptz | date | time | interval)
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 5);
            } else if (name == "pow" || name == "power" || name == "mod" || name == "div" || name == "gcd" ||
                       name == "lcm" || name == "atan2" || name == "atan2d") {
                // pow(base, exponent)
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "round" || name == "trunc" || name == "log") {
                // round(x [, digits]), log([base,] x)
                REQUIRE(fn->fn_arity().num_args == 1);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == 2);
            } else if (name == "string_agg" || name == "covar_pop" || name == "covar_samp" || name == "corr" ||
                       name.starts_with("regr_")) {
                // string_agg(text, delimiter), corr(y, x), regr_slope(y, x)
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "pi") {
                REQUIRE(fn->fn_arity().num_args == 0);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "random" || name == "random_normal") {
                // random(), random(min, max), random_normal([mean [, stddev]])
                REQUIRE(fn->fn_arity().num_args == 0);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == (name == "random" ? 2 : 3));
                REQUIRE(fn->volatility() == volatility_t::volatile_);
            } else if (name == "gen_random_uuid" || name == "uuidv4" || name == "uuidv7") {
                // uuidv7([shift])
                REQUIRE(fn->fn_arity().num_args == 0);
                REQUIRE(fn->fn_arity().varargs == (name == "uuidv7"));
                REQUIRE(fn->num_kernels() == (name == "uuidv7" ? 2 : 1));
                REQUIRE(fn->volatility() == volatility_t::volatile_);
            } else if (name == "width_bucket") {
                REQUIRE(fn->fn_arity().num_args == 4);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "btrim" || name == "ltrim" || name == "rtrim") {
                // btrim(string [, characters])
                REQUIRE(fn->fn_arity().num_args == 1);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == 2);
            } else if (name == "lpad" || name == "rpad" || name == "substr") {
                // lpad(string, length [, fill]), substr(string, start [, count])
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == 2);
            } else if (name == "overlay") {
                // overlay(string, newsubstring, start [, count])
                REQUIRE(fn->fn_arity().num_args == 3);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == 2);
            } else if (name == "repeat" || name == "left" || name == "right" || name == "position" ||
                       name == "strpos" || name == "starts_with" || name == "textcat") {
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "replace" || name == "translate" || name == "split_part") {
                REQUIRE(fn->fn_arity().num_args == 3);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "to_hex" || name == "to_oct" || name == "to_bin") {
                // to_hex(integer | bigint)
                REQUIRE(fn->fn_arity().num_args == 1);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 2);
            } else if (name == "concat" || name == "format" || name == "parse_ident") {
                // concat(value [, ...]), format(formatstr [, value [, ...]]), parse_ident(string [, strict])
                REQUIRE(fn->fn_arity().num_args == 1);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == (name == "concat" ? 1 : 2));
            } else if (name == "concat_ws") {
                // concat_ws(separator, value [, ...])
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "regexp_match" || name == "regexp_matches" || name == "regexp_split_to_array" ||
                       name == "regexp_split_to_table" || name == "string_to_array" || name == "string_to_table") {
                // two texts and an optional third
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == 2);
            } else if (name == "array_append" || name == "array_cat" || name == "array_length" ||
                       name == "array_lower" || name == "array_upper" || name == "array_positions" ||
                       name == "array_prepend" || name == "array_remove" || name == "array_sample" ||
                       name == "trim_array") {
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "array_fill" || name == "array_position" || name == "array_to_string") {
                // two arguments and an optional third
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == 2);
            } else if (name == "enum_range") {
                // enum_range(anyenum [, anyenum])
                REQUIRE(fn->fn_arity().num_args == 1);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == 2);
            } else if (name == "array_construct") {
                // ARRAY[element, ...]
                REQUIRE(fn->fn_arity().num_args == 1);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "is_distinct_from") {
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "array_replace") {
                REQUIRE(fn->fn_arity().num_args == 3);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "array_sort") {
                // array_sort(array [, descending [, nulls_first]])
                REQUIRE(fn->fn_arity().num_args == 1);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == 3);
            } else if (name == "current_user") {
                REQUIRE(fn->fn_arity().num_args == 0);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "has_schema_privilege" || name == "has_table_privilege" ||
                       name == "has_any_column_privilege") {
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == true);
            } else if (name == "pg_get_expr") {
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "regclassin" || name == "regclassout" || name == "regtypein" || name == "regtypeout" ||
                       name == "regnamespacein" || name == "regnamespaceout" || name == "to_regclass" ||
                       name == "to_regtype" || name == "to_regnamespace" || name == "regrolein" ||
                       name == "regroleout" || name == "to_regrole" || name == "regprocin" || name == "regprocout" ||
                       name == "to_regproc") {
                // The value, then the five name lists the executor binds.
                REQUIRE(fn->fn_arity().num_args == 6);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "regprocedurein" || name == "regprocedureout" || name == "to_regprocedure") {
                // The value, the function lists, their argument counts and types, then the type lists.
                REQUIRE(fn->fn_arity().num_args == 13);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "pg_typeof") {
                // The value, then the type oid the executor binds.
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "pg_get_constraintdef" || name == "pg_get_viewdef") {
                // The oid and pretty, then the oids and texts the executor binds.
                REQUIRE(fn->fn_arity().num_args == 4);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "pg_get_indexdef") {
                // The oid, column and pretty, then the oids, texts, column counts and column names the executor binds.
                REQUIRE(fn->fn_arity().num_args == 7);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "pg_current_xact_id" || name == "txid_current") {
                // The transaction id the executor binds.
                REQUIRE(fn->fn_arity().num_args == 1);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "pg_relation_size" || name == "pg_table_size" || name == "pg_indexes_size" ||
                       name == "pg_total_relation_size" || name == "pg_stat_get_live_tuples" ||
                       name == "pg_stat_get_dead_tuples") {
                // The relation, then the oids and values the executor binds.
                REQUIRE(fn->fn_arity().num_args == 3);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "pg_client_encoding") {
                REQUIRE(fn->fn_arity().num_args == 0);
                REQUIRE(fn->fn_arity().varargs == false);
                REQUIRE(fn->num_kernels() == 1);
            } else if (name == "regexp_count" || name == "regexp_instr" || name == "regexp_substr") {
                // one kernel per number of optional arguments given
                REQUIRE(fn->fn_arity().num_args == 2);
                REQUIRE(fn->fn_arity().varargs == true);
                REQUIRE(fn->num_kernels() == (name == "regexp_count" ? 3 : name == "regexp_instr" ? 6 : 5));
            } else {
                // sum, min, max, avg, length, abs, sqrt, cbrt, factorial, ascii, chr, ...
                REQUIRE(fn->fn_arity().num_args == 1);
            }
        }
    }

    SECTION("non-existent function") { REQUIRE(reg->get_function(invalid_function_uid) == nullptr); }
}
// Regression: add_function() built the refusal for a null payload but never returned it, so the
// null landed in functions_ anyway. Split in two so REPORTS and HOLDS can go red independently.
TEST_CASE("components::compute::registry::add_function_refuses_a_null_payload") {
    core::pmr::otterbrix_resource resource;
    function_registry_t registry(&resource);

    auto added = registry.add_function(no_function());
    REQUIRE(added.has_error());
    REQUIRE(added.error().type == core::error_code_t::internal_error);
}

TEST_CASE("components::compute::registry::a_refused_null_payload_never_enters_the_registry") {
    core::pmr::otterbrix_resource resource;
    function_registry_t registry(&resource);

    auto added = registry.add_function(no_function());
    INFO("add_function reported " << (added.has_error() ? "a refusal" : "a uid"));

    // Probed via remove_function(), not get_functions(): get_functions() dereferences every
    // stored pointer, so on the broken build it crashes the test binary instead of failing here.
    REQUIRE_FALSE(registry.remove_function(0));
    REQUIRE(registry.get_functions().empty());
}

// A stray registration ahead of the builtins shifts the whole uid table, so every later
// DEFAULT_FUNCTIONS lookup must resolve to its own name's function or to nothing at all.
TEST_CASE("components::compute::registry::shifted_builtin_table_never_serves") {
    core::pmr::otterbrix_resource resource;
    function_registry_t registry(&resource);

    // Occupy uid 0 before the builtins arrive.
    auto added = registry.add_function(
        core::pmr::make_polymorphic_unique<vector_function>(&resource,
                                                            "stray",
                                                            arity::unary(),
                                                            function_doc{&resource},
                                                            /*available_kernel_slots=*/size_t{1},
                                                            components::compute::volatility_t::volatile_));
    REQUIRE_FALSE(added.has_error());
    REQUIRE(added.value() == 0);

    register_default_functions(registry);

    for (const auto& [name, uid] : DEFAULT_FUNCTIONS) {
        auto* fn = registry.get_function(uid);
        INFO("uid " << uid << " belongs to '" << name << "'");
        CHECK((fn == nullptr || fn->name() == name));
    }
}

// A failure poisons the registry: nothing is served and further adds refuse. Same setup as
// above triggers it via the first uid mismatch.
TEST_CASE("components::compute::registry::poisoned_builtin_registration_reports_and_refuses") {
    core::pmr::otterbrix_resource resource;
    function_registry_t registry(&resource);

    auto added = registry.add_function(
        core::pmr::make_polymorphic_unique<vector_function>(&resource,
                                                            "stray",
                                                            arity::unary(),
                                                            function_doc{&resource},
                                                            /*available_kernel_slots=*/size_t{1},
                                                            components::compute::volatility_t::volatile_));
    REQUIRE_FALSE(added.has_error());

    register_default_functions(registry);

    // the channel names the shift
    const auto& err = registry.builtin_registration_error();
    REQUIRE(err.contains_error());
    CHECK(err.type == core::error_code_t::internal_error);
    CHECK(std::string(err.what).find("shifted") != std::string::npos);

    // a poisoned registry serves nothing — the stray is gone too
    CHECK(registry.get_functions().empty());
    for (const auto& [name, uid] : DEFAULT_FUNCTIONS) {
        INFO("uid " << uid << " belongs to '" << name << "'");
        CHECK(registry.get_function(uid) == nullptr);
    }

    // and refuses every further add with the recorded error
    auto after = registry.add_function(
        core::pmr::make_polymorphic_unique<vector_function>(&resource,
                                                            "late",
                                                            arity::unary(),
                                                            function_doc{&resource},
                                                            /*available_kernel_slots=*/size_t{1},
                                                            components::compute::volatility_t::volatile_));
    REQUIRE(after.has_error());
    CHECK(after.error().type == core::error_code_t::internal_error);
}

// The green half: on a clean registry the builtins land EXACTLY on their
// DEFAULT_FUNCTIONS uids and the channel stays silent.
TEST_CASE("components::compute::registry::clean_builtin_registration_matches_the_table") {
    core::pmr::otterbrix_resource resource;
    function_registry_t registry(&resource);

    register_default_functions(registry);

    REQUIRE_FALSE(registry.builtin_registration_error().contains_error());
    CHECK(registry.get_functions().size() == DEFAULT_FUNCTIONS.size());
    for (const auto& [name, uid] : DEFAULT_FUNCTIONS) {
        auto* fn = registry.get_function(uid);
        INFO("uid " << uid << " belongs to '" << name << "'");
        REQUIRE(fn != nullptr);
        CHECK(fn->name() == name);
    }
}

TEST_CASE("components::compute::registry::every builtin uid is its own DEFAULT_FUNCTIONS index") {
    for (size_t i = 0; i < DEFAULT_FUNCTIONS.size(); ++i) {
        INFO("row " << i << " is '" << DEFAULT_FUNCTIONS[i].first << "'");
        CHECK(DEFAULT_FUNCTIONS[i].second == i);
        CHECK(is_builtin(DEFAULT_FUNCTIONS[i].second));
    }
    CHECK_FALSE(is_builtin(DEFAULT_FUNCTIONS.size()));
}

TEST_CASE("components::compute::registry::internal builtins") {
    REQUIRE(DEFAULT_FUNCTIONS[like_match_uid].first == "like_match");
    REQUIRE(DEFAULT_FUNCTIONS[boolean_test_uid].first == "boolean_test");
    REQUIRE(DEFAULT_FUNCTIONS[is_distinct_from_uid].first == "is_distinct_from");
    REQUIRE(DEFAULT_FUNCTIONS[array_construct_uid].first == "array_construct");
    for (const auto& [name, uid] : DEFAULT_FUNCTIONS) {
        INFO(name);
        CHECK(is_internal(uid) == (name == "like_match" || name == "boolean_test" || name == "is_distinct_from" ||
                                   name == "array_construct"));
    }
}
