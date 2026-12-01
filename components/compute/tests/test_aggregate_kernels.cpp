#include <catch2/catch_approx.hpp>
#include <catch2/catch_test_macros.hpp>
#include <components/compute/function.hpp>

#include <cmath>
#include <string>
#include <string_view>
#include <vector>

using namespace components::compute;
using namespace components::types;
using namespace components::vector;

// Builtin aggregate kernels (compute/kernels/aggregate.cpp).
//
// An aggregate folds rows into one accumulator PER GROUP, addressed by group id, and emits one
// value per group:
//
//   - sum / min / max / avg : NULL for a group with no non-null rows;
//   - count / count(*)      : a UBIGINT count per group;
//   - a group that was never fed a row yields the empty-group identity (NULL / 0);
//   - rows of one chunk scatter into different groups, and a group's rows may span chunks.
//
// Everything runs through the public make_executor() pipeline with an explicit exec_context_t,
// exactly like the execution graph does.

namespace {
    struct aggregate_registry_fixture {
        core::pmr::otterbrix_resource resource;
        function_registry_t registry{&resource};
        exec_context_t ctx{&resource};

        aggregate_registry_fixture() { register_default_functions(registry); }

        function* get(const std::string& name) const {
            for (const auto& [n, uid] : registry.get_functions()) {
                if (n == name) {
                    return registry.get_function(uid);
                }
            }
            return nullptr;
        }

        data_chunk_t empty_chunk(logical_type type) {
            std::pmr::vector<complex_logical_type> types(&resource);
            types.emplace_back(type);
            data_chunk_t chunk(&resource, types);
            chunk.set_cardinality(0);
            return chunk;
        }

        data_chunk_t empty_zero_column_chunk() {
            std::pmr::vector<complex_logical_type> types(&resource);
            data_chunk_t chunk(&resource, types);
            chunk.set_cardinality(0);
            return chunk;
        }

        data_chunk_t int_chunk(std::initializer_list<int32_t> values) {
            std::pmr::vector<complex_logical_type> types(&resource);
            types.emplace_back(logical_type::INTEGER);
            data_chunk_t chunk(&resource, types, values.size());
            uint64_t row = 0;
            for (int32_t value : values) {
                chunk.set_value(0, row++, value);
            }
            chunk.set_cardinality(values.size());
            return chunk;
        }

        template<typename T>
        data_chunk_t typed_chunk(logical_type type, std::initializer_list<T> values) {
            std::pmr::vector<complex_logical_type> types(&resource);
            types.emplace_back(type);
            data_chunk_t chunk(&resource, types, values.size());
            uint64_t row = 0;
            for (T value : values) {
                chunk.data[0].data<T>()[row++] = value;
            }
            chunk.set_cardinality(values.size());
            return chunk;
        }

        core::result_wrapper_t<complex_logical_type> result_type(const std::string& name,
                                                                 std::initializer_list<logical_type> inputs) {
            std::pmr::vector<complex_logical_type> types(&resource);
            for (auto type : inputs) {
                types.emplace_back(type);
            }
            return get(name)->get_signatures().front().output_types.front().resolve(&resource, types);
        }

        // Drives an aggregate the way the execution graph does: reserve the accumulators, fold
        // every chunk with its rows' group ids, then emit all groups into one vector.
        core::result_wrapper_t<vector_t> run(const function& fn,
                                             const std::vector<data_chunk_t>& chunks,
                                             const std::vector<std::vector<uint32_t>>& groups,
                                             uint64_t group_count,
                                             const complex_logical_type& output_type) {
            auto in_types = chunks.empty() ? std::pmr::vector<complex_logical_type>(&resource) : chunks.front().types();
            auto executor = fn.make_executor(&resource, in_types, nullptr, ctx);
            if (executor.has_error()) {
                return executor.error();
            }
            auto layout = executor.value()->state_layout();
            if (layout.size == 0) {
                return core::error_t(core::error_code_t::internal_error,
                                     std::pmr::string{"aggregate has no accumulator for these types", &resource});
            }
            aggregate_state_arena_t arena(&resource, layout);
            arena.reserve(group_count);
            for (size_t chunk = 0; chunk < chunks.size(); chunk++) {
                if (auto error = executor.value()->update(chunks[chunk],
                                                          {groups[chunk].data(), groups[chunk].size()},
                                                          arena.states());
                    error.contains_error()) {
                    return error;
                }
            }
            vector_t output(&resource, output_type, group_count);
            if (auto error = executor.value()->finalize(arena.states(), 0, group_count, output);
                error.contains_error()) {
                return error;
            }
            return output;
        }

        // One group, one chunk of rows.
        core::result_wrapper_t<vector_t>
        run_one_group(const function& fn, data_chunk_t chunk, const complex_logical_type& output_type) {
            std::vector<std::vector<uint32_t>> groups{std::vector<uint32_t>(chunk.size(), 0)};
            std::vector<data_chunk_t> chunks;
            chunks.emplace_back(std::move(chunk));
            return run(fn, chunks, groups, 1, output_type);
        }
    };

    void require_single_null(const core::result_wrapper_t<vector_t>& res) {
        REQUIRE_FALSE(res.has_error());
        REQUIRE(res.value().is_null(0));
    }
} // namespace

TEST_CASE("components::compute::aggregate::empty_input::sum_is_null") {
    aggregate_registry_fixture fx;
    auto* fn = fx.get("sum");
    REQUIRE(fn != nullptr);

    require_single_null(fx.run_one_group(*fn, fx.empty_chunk(logical_type::INTEGER), logical_type::INTEGER));
}

TEST_CASE("components::compute::aggregate::empty_input::min_is_null") {
    aggregate_registry_fixture fx;
    auto* fn = fx.get("min");
    REQUIRE(fn != nullptr);

    require_single_null(fx.run_one_group(*fn, fx.empty_chunk(logical_type::INTEGER), logical_type::INTEGER));
}

TEST_CASE("components::compute::aggregate::empty_input::max_is_null") {
    aggregate_registry_fixture fx;
    auto* fn = fx.get("max");
    REQUIRE(fn != nullptr);

    require_single_null(fx.run_one_group(*fn, fx.empty_chunk(logical_type::INTEGER), logical_type::INTEGER));
}

TEST_CASE("components::compute::aggregate::empty_input::avg_is_null") {
    aggregate_registry_fixture fx;
    auto* fn = fx.get("avg");
    REQUIRE(fn != nullptr);

    require_single_null(fx.run_one_group(*fn, fx.empty_chunk(logical_type::DOUBLE), logical_type::DOUBLE));
}

TEST_CASE("components::compute::aggregate::empty_input::count_column_is_zero") {
    aggregate_registry_fixture fx;
    auto* fn = fx.get("count");
    REQUIRE(fn != nullptr);

    auto res = fx.run_one_group(*fn, fx.empty_chunk(logical_type::INTEGER), logical_type::UBIGINT);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data<uint64_t>()[0] == 0);
}

TEST_CASE("components::compute::aggregate::empty_input::count_star_is_zero") {
    aggregate_registry_fixture fx;
    auto* fn = fx.get("count");
    REQUIRE(fn != nullptr);

    // COUNT(*) dispatches the zero-argument kernel via a zero-column chunk.
    auto res = fx.run_one_group(*fn, fx.empty_zero_column_chunk(), logical_type::UBIGINT);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data<uint64_t>()[0] == 0);
}

TEST_CASE("components::compute::aggregate::no_chunk_at_all_is_the_empty_group") {
    aggregate_registry_fixture fx;

    // Nothing was ever folded in: the group still exists and emits its identity. This is what
    // SELECT COUNT(*) FROM empty_table rests on.
    std::pmr::vector<complex_logical_type> int_type(&fx.resource);
    int_type.emplace_back(logical_type::INTEGER);

    auto sum = fx.get("sum")->make_executor(&fx.resource, int_type, nullptr, fx.ctx);
    REQUIRE_FALSE(sum.has_error());
    aggregate_state_arena_t sum_states(&fx.resource, sum.value()->state_layout());
    sum_states.reserve(1);
    vector_t sum_out(&fx.resource, logical_type::INTEGER, 1);
    REQUIRE_FALSE(sum.value()->finalize(sum_states.states(), 0, 1, sum_out).contains_error());
    REQUIRE(sum_out.is_null(0));

    std::pmr::vector<complex_logical_type> no_types(&fx.resource);
    auto count = fx.get("count")->make_executor(&fx.resource, no_types, nullptr, fx.ctx);
    REQUIRE_FALSE(count.has_error());
    aggregate_state_arena_t count_states(&fx.resource, count.value()->state_layout());
    count_states.reserve(1);
    vector_t count_out(&fx.resource, logical_type::UBIGINT, 1);
    REQUIRE_FALSE(count.value()->finalize(count_states.states(), 0, 1, count_out).contains_error());
    REQUIRE(count_out.data<uint64_t>()[0] == 0);
}

TEST_CASE("components::compute::aggregate::accumulates_across_chunks") {
    aggregate_registry_fixture fx;

    // A group whose rows span several chunks must produce one value folded over ALL chunks.
    std::vector<data_chunk_t> chunks;
    chunks.emplace_back(fx.int_chunk({1, 2, 3}));
    chunks.emplace_back(fx.int_chunk({4, 5}));
    std::vector<std::vector<uint32_t>> groups{{0, 0, 0}, {0, 0}};

    SECTION("sum folds every chunk") {
        // sum over INTEGER answers BIGINT
        auto res = fx.run(*fx.get("sum"), chunks, groups, 1, logical_type::BIGINT);
        REQUIRE_FALSE(res.has_error());
        REQUIRE(res.value().data<int64_t>()[0] == 15);
    }

    SECTION("count folds every chunk") {
        auto res = fx.run(*fx.get("count"), chunks, groups, 1, logical_type::UBIGINT);
        REQUIRE_FALSE(res.has_error());
        REQUIRE(res.value().data<uint64_t>()[0] == 5);
    }

    SECTION("min and max span chunk boundaries") {
        auto min_res = fx.run(*fx.get("min"), chunks, groups, 1, logical_type::INTEGER);
        REQUIRE_FALSE(min_res.has_error());
        REQUIRE(min_res.value().data<int32_t>()[0] == 1);

        auto max_res = fx.run(*fx.get("max"), chunks, groups, 1, logical_type::INTEGER);
        REQUIRE_FALSE(max_res.has_error());
        REQUIRE(max_res.value().data<int32_t>()[0] == 5);
    }

    SECTION("avg is computed once over the whole group") {
        // avg over INTEGER answers DOUBLE
        auto res = fx.run(*fx.get("avg"), chunks, groups, 1, logical_type::DOUBLE);
        REQUIRE_FALSE(res.has_error());
        REQUIRE(res.value().data<double>()[0] == Catch::Approx(3.0));
    }
}

TEST_CASE("components::compute::aggregate::scatters_into_groups") {
    aggregate_registry_fixture fx;

    // Rows of one chunk land in different accumulators, and a group's rows are spread over
    // chunks in no particular order — the shape GROUP BY produces.
    std::vector<data_chunk_t> chunks;
    chunks.emplace_back(fx.int_chunk({1, 10, 2}));
    chunks.emplace_back(fx.int_chunk({20, 3}));
    std::vector<std::vector<uint32_t>> groups{{0, 1, 0}, {1, 0}};

    SECTION("sum per group") {
        auto res = fx.run(*fx.get("sum"), chunks, groups, 2, logical_type::BIGINT);
        REQUIRE_FALSE(res.has_error());
        REQUIRE(res.value().data<int64_t>()[0] == 6);
        REQUIRE(res.value().data<int64_t>()[1] == 30);
    }

    SECTION("count per group") {
        auto res = fx.run(*fx.get("count"), chunks, groups, 2, logical_type::UBIGINT);
        REQUIRE_FALSE(res.has_error());
        REQUIRE(res.value().data<uint64_t>()[0] == 3);
        REQUIRE(res.value().data<uint64_t>()[1] == 2);
    }

    SECTION("min and max per group") {
        auto min_res = fx.run(*fx.get("min"), chunks, groups, 2, logical_type::INTEGER);
        REQUIRE_FALSE(min_res.has_error());
        REQUIRE(min_res.value().data<int32_t>()[0] == 1);
        REQUIRE(min_res.value().data<int32_t>()[1] == 10);

        auto max_res = fx.run(*fx.get("max"), chunks, groups, 2, logical_type::INTEGER);
        REQUIRE_FALSE(max_res.has_error());
        REQUIRE(max_res.value().data<int32_t>()[0] == 3);
        REQUIRE(max_res.value().data<int32_t>()[1] == 20);
    }
}

TEST_CASE("components::compute::aggregate::a_group_with_no_rows_among_fed_ones") {
    aggregate_registry_fixture fx;

    // Group 1 exists but no row ever selected it: it emits the empty-group identity while its
    // neighbours emit their values.
    std::vector<data_chunk_t> chunks;
    chunks.emplace_back(fx.int_chunk({4, 6}));
    std::vector<std::vector<uint32_t>> groups{{0, 2}};

    auto sum = fx.run(*fx.get("sum"), chunks, groups, 3, logical_type::BIGINT);
    REQUIRE_FALSE(sum.has_error());
    REQUIRE(sum.value().data<int64_t>()[0] == 4);
    REQUIRE(sum.value().is_null(1));
    REQUIRE(sum.value().data<int64_t>()[2] == 6);

    auto count = fx.run(*fx.get("count"), chunks, groups, 3, logical_type::UBIGINT);
    REQUIRE_FALSE(count.has_error());
    REQUIRE(count.value().data<uint64_t>()[1] == 0);
}

TEST_CASE("components::compute::aggregate::nulls_are_skipped") {
    aggregate_registry_fixture fx;

    auto chunk = fx.int_chunk({1, 0, 5});
    chunk.data[0].set_null(1, true);
    std::vector<data_chunk_t> chunks;
    chunks.emplace_back(std::move(chunk));
    std::vector<std::vector<uint32_t>> groups{{0, 0, 0}};

    auto sum = fx.run(*fx.get("sum"), chunks, groups, 1, logical_type::BIGINT);
    REQUIRE_FALSE(sum.has_error());
    REQUIRE(sum.value().data<int64_t>()[0] == 6);

    // COUNT(x) counts non-null rows only.
    auto count = fx.run(*fx.get("count"), chunks, groups, 1, logical_type::UBIGINT);
    REQUIRE_FALSE(count.has_error());
    REQUIRE(count.value().data<uint64_t>()[0] == 2);
}

TEST_CASE("components::compute::aggregate::unsigned_integers_widen_like_signed_ones") {
    aggregate_registry_fixture fx;

    for (auto type : {logical_type::UTINYINT, logical_type::USMALLINT, logical_type::UINTEGER, logical_type::UBIGINT}) {
        CAPTURE(type);
        auto sum = fx.result_type("sum", {type});
        REQUIRE_FALSE(sum.has_error());
        CHECK(sum.value().type() == logical_type::UBIGINT);

        auto avg = fx.result_type("avg", {type});
        REQUIRE_FALSE(avg.has_error());
        CHECK(avg.value().type() == logical_type::DOUBLE);
    }
}

TEST_CASE("components::compute::aggregate::sum_of_uinteger_leaves_32_bits") {
    aggregate_registry_fixture fx;

    auto sum = fx.run_one_group(*fx.get("sum"),
                                fx.typed_chunk<uint32_t>(logical_type::UINTEGER, {4000000000u, 4000000000u}),
                                logical_type::UBIGINT);
    REQUIRE_FALSE(sum.has_error());
    REQUIRE(sum.value().data<uint64_t>()[0] == 8000000000ull);

    auto avg = fx.run_one_group(*fx.get("avg"),
                                fx.typed_chunk<uint32_t>(logical_type::UINTEGER, {4000000000u, 4000000001u}),
                                logical_type::DOUBLE);
    REQUIRE_FALSE(avg.has_error());
    REQUIRE(avg.value().data<double>()[0] == Catch::Approx(4000000000.5));
}

TEST_CASE("components::compute::aggregate::sum_of_ubigint_refuses_to_wrap") {
    aggregate_registry_fixture fx;

    auto sum = fx.run_one_group(*fx.get("sum"),
                                fx.typed_chunk<uint64_t>(logical_type::UBIGINT, {UINT64_MAX, uint64_t{1}}),
                                logical_type::UBIGINT);
    REQUIRE(sum.has_error());
    REQUIRE(sum.error().type == core::error_code_t::numeric_value_out_of_range);
}

namespace {
    // Columns of one type, `rows` long; a row outside `is_null` holds value(column, row).
    template<typename T, typename Value, typename IsNull>
    data_chunk_t filled_chunk(std::pmr::memory_resource* resource,
                              std::initializer_list<logical_type> columns,
                              uint64_t rows,
                              Value value,
                              IsNull is_null) {
        std::pmr::vector<complex_logical_type> types(resource);
        for (const auto type : columns) {
            types.emplace_back(type);
        }
        data_chunk_t chunk(resource, types, rows);
        for (uint64_t column = 0; column < types.size(); column++) {
            for (uint64_t row = 0; row < rows; row++) {
                if (is_null(column, row)) {
                    chunk.data[column].set_null(row, true);
                } else {
                    chunk.data[column].set_value(row, T{value(column, row)});
                }
            }
        }
        chunk.set_cardinality(rows);
        return chunk;
    }

    constexpr auto never_null = [](uint64_t, uint64_t) { return false; };

    // To the last bit.
    bool is_exactly(double answer, double expected) { return answer <= expected && answer >= expected; }

    double single_number(const core::result_wrapper_t<vector_t>& res) {
        REQUIRE_FALSE(res.has_error());
        REQUIRE_FALSE(res.value().is_null(0));
        return res.value().data<double>()[0];
    }

    // The elements of a TEXT list row; "<null>" for a NULL one.
    std::vector<std::string> text_list(const vector_t& output, uint64_t row) {
        const auto list = output.data<list_entry_t>()[row];
        std::vector<std::string> elements;
        for (uint64_t index = list.offset; index < list.offset + list.length; index++) {
            elements.emplace_back(output.entry().is_null(index) ? std::string_view{"<null>"}
                                                                : output.entry().data<std::string_view>()[index]);
        }
        return elements;
    }
} // namespace

TEST_CASE("components::compute::aggregate::any_value") {
    aggregate_registry_fixture fx;
    auto chunk = filled_chunk<std::string_view>(
        &fx.resource,
        {logical_type::TEXT},
        5,
        [](uint64_t, uint64_t row) { return row < 3 ? std::string_view{"first, longer than an inlined string"} : "x"; },
        [](uint64_t, uint64_t row) { return row == 0 || row == 4; });
    std::vector<data_chunk_t> chunks;
    chunks.emplace_back(std::move(chunk));
    auto result = fx.run(*fx.get("any_value"), chunks, {{0, 0, 0, 0, 1}}, 2, logical_type::TEXT);
    REQUIRE_FALSE(result.has_error());
    CHECK(result.value().data<std::string_view>()[0] == "first, longer than an inlined string");
    CHECK(result.value().is_null(1));
}

TEST_CASE("components::compute::aggregate::booleans") {
    aggregate_registry_fixture fx;
    // group 0: true, true, NULL; group 1: true, false; group 2: false, false; group 3: NULL; group 4: no row
    const std::vector<uint32_t> groups{0, 0, 0, 1, 1, 2, 2, 3};
    const std::vector<bool> values{true, true, false, true, false, false, false, false};
    for (const std::string name : {"bool_and", "every", "bool_or"}) {
        CAPTURE(name);
        std::vector<data_chunk_t> chunks;
        chunks.emplace_back(filled_chunk<bool>(
            &fx.resource,
            {logical_type::BOOLEAN},
            groups.size(),
            [&](uint64_t, uint64_t row) { return bool{values[row]}; },
            [](uint64_t, uint64_t row) { return row == 2 || row == 7; }));
        auto result = fx.run(*fx.get(name), chunks, {groups}, 5, logical_type::BOOLEAN);
        REQUIRE_FALSE(result.has_error());
        CHECK(result.value().data<bool>()[0]);
        CHECK(result.value().data<bool>()[1] == (name == "bool_or"));
        CHECK_FALSE(result.value().data<bool>()[2]);
        CHECK(result.value().is_null(3));
        CHECK(result.value().is_null(4));
    }
}

TEST_CASE("components::compute::aggregate::bits") {
    aggregate_registry_fixture fx;
    auto run = [&](const std::string& name) {
        auto result = fx.run_one_group(*fx.get(name), fx.int_chunk({12, 10, 14}), logical_type::INTEGER);
        REQUIRE_FALSE(result.has_error());
        return result.value().data<int32_t>()[0];
    };
    CHECK(run("bit_and") == 8);
    CHECK(run("bit_or") == 14);
    CHECK(run("bit_xor") == 8);

    auto wide = fx.run_one_group(*fx.get("bit_or"),
                                 fx.typed_chunk<uint64_t>(logical_type::UBIGINT, {uint64_t{1} << 63, uint64_t{1}}),
                                 logical_type::UBIGINT);
    REQUIRE_FALSE(wide.has_error());
    CHECK(wide.value().data<uint64_t>()[0] == ((uint64_t{1} << 63) | 1));

    for (const std::string name : {"bit_and", "bit_or", "bit_xor"}) {
        CAPTURE(name);
        require_single_null(
            fx.run_one_group(*fx.get(name), fx.empty_chunk(logical_type::INTEGER), logical_type::INTEGER));
    }
}

TEST_CASE("components::compute::aggregate::string_agg") {
    aggregate_registry_fixture fx;
    const std::vector<std::string_view> values{"a", "b", "", "c", "d"};
    const std::vector<std::string_view> delimiters{"unused", "-", ", ", "+", "*"};
    auto part = [&] {
        return filled_chunk<std::string_view>(
            &fx.resource,
            {logical_type::TEXT, logical_type::TEXT},
            values.size(),
            [&](uint64_t column, uint64_t row) { return column == 0 ? values[row] : delimiters[row]; },
            // the value of row 2 is empty, that of row 3 NULL; the delimiter of row 4 is NULL
            [](uint64_t column, uint64_t row) { return (column == 0 && row == 3) || (column == 1 && row == 4); });
    };
    std::vector<data_chunk_t> chunks;
    chunks.emplace_back(part());
    chunks.emplace_back(part());
    auto result = fx.run(*fx.get("string_agg"), chunks, {{0, 0, 0, 1, 0}, {0, 2, 2, 1, 2}}, 4, logical_type::TEXT);
    REQUIRE_FALSE(result.has_error());
    CHECK(result.value().data<std::string_view>()[0] == "a-b, dunuseda");
    CHECK(result.value().is_null(1));
    CHECK(result.value().data<std::string_view>()[2] == "b, d");
    CHECK(result.value().is_null(3));
}

TEST_CASE("components::compute::aggregate::array_agg") {
    aggregate_registry_fixture fx;
    const auto type = complex_logical_type::create_list(logical_type::TEXT);
    // Two chunks of 1000 rows: group 0 takes every row but the last of each, which group 1 takes; every seventh is
    // NULL. The parts of a group's rows double up to a chunk's capacity, so group 0 spans several of them.
    constexpr uint64_t rows = 1000;
    std::vector<std::string> names;
    for (uint64_t row = 0; row < rows; row++) {
        names.push_back("value number " + std::to_string(row) + " of the chunk");
    }
    std::vector<uint32_t> groups(rows, 0);
    groups.back() = 1;
    std::vector<data_chunk_t> chunks;
    for (int chunk = 0; chunk < 2; chunk++) {
        chunks.emplace_back(filled_chunk<std::string_view>(
            &fx.resource,
            {logical_type::TEXT},
            rows,
            [&](uint64_t, uint64_t row) { return std::string_view{names[row]}; },
            [](uint64_t, uint64_t row) { return row % 7 == 0; }));
    }
    auto result = fx.run(*fx.get("array_agg"), chunks, {groups, groups}, 3, type);
    REQUIRE_FALSE(result.has_error());

    const auto first = text_list(result.value(), 0);
    REQUIRE(first.size() == 2 * (rows - 1));
    for (uint64_t index = 0; index < first.size(); index++) {
        const auto row = index % (rows - 1);
        INFO("element " << index);
        REQUIRE(first[index] == (row % 7 == 0 ? "<null>" : names[row]));
    }
    CHECK(text_list(result.value(), 1) == std::vector<std::string>{names[rows - 1], names[rows - 1]});
    CHECK(result.value().is_null(2));
}

TEST_CASE("components::compute::aggregate::variance_and_deviation") {
    aggregate_registry_fixture fx;
    auto run = [&](const std::string& name, std::initializer_list<double> values) {
        auto result =
            fx.run_one_group(*fx.get(name), fx.typed_chunk<double>(logical_type::DOUBLE, values), logical_type::DOUBLE);
        REQUIRE_FALSE(result.has_error());
        REQUIRE_FALSE(result.value().is_null(0));
        return result.value().data<double>()[0];
    };
    // mean 5, squares 32
    const std::initializer_list<double> values{2, 4, 4, 4, 5, 5, 7, 9};
    CHECK(run("var_pop", values) == Catch::Approx(4.0));
    CHECK(run("stddev_pop", values) == Catch::Approx(2.0));
    for (const std::string name : {"var_samp", "variance"}) {
        CHECK(run(name, values) == Catch::Approx(32.0 / 7.0));
    }
    for (const std::string name : {"stddev_samp", "stddev"}) {
        CHECK(run(name, values) == Catch::Approx(std::sqrt(32.0 / 7.0)));
    }
    // A large offset does not cost the precision of the spread.
    CHECK(run("var_pop", {1e9 + 4, 1e9 + 7, 1e9 + 13, 1e9 + 16}) == Catch::Approx(22.5));
    CHECK(is_exactly(run("var_pop", {0.1, 0.1, 0.1}), 0.0));
    CHECK(is_exactly(run("var_pop", {3}), 0.0));
    CHECK(is_exactly(run("stddev_pop", {3}), 0.0));

    for (const std::string name : {"var_samp", "variance", "stddev_samp", "stddev"}) {
        CAPTURE(name);
        require_single_null(
            fx.run_one_group(*fx.get(name), fx.typed_chunk<double>(logical_type::DOUBLE, {3}), logical_type::DOUBLE));
    }
    for (const std::string name : {"var_pop", "var_samp", "stddev_pop", "stddev"}) {
        CAPTURE(name);
        require_single_null(
            fx.run_one_group(*fx.get(name), fx.empty_chunk(logical_type::DOUBLE), logical_type::DOUBLE));
    }
}

TEST_CASE("components::compute::aggregate::pairs") {
    aggregate_registry_fixture fx;
    // (y, x): a row of which either is NULL does not count.
    const std::vector<std::vector<double>> fitted{{1, 100, 3, 4, 8, 100}, {1, 100, 2, 3, 4, 100}};
    auto run = [&](const std::string& name, const std::vector<std::vector<double>>& columns, auto is_null) {
        return fx.run_one_group(*fx.get(name),
                                filled_chunk<double>(
                                    &fx.resource,
                                    {logical_type::DOUBLE, logical_type::DOUBLE},
                                    columns[0].size(),
                                    [&](uint64_t column, uint64_t row) { return double{columns[column][row]}; },
                                    is_null),
                                name == "regr_count" ? logical_type::BIGINT : logical_type::DOUBLE);
    };
    auto missing = [](uint64_t column, uint64_t row) { return (column == 0 && row == 1) || (column == 1 && row == 5); };
    auto value = [&](const std::string& name) {
        auto result = run(name, fitted, missing);
        return single_number(result);
    };
    // y {1, 3, 4, 8}, x {1, 2, 3, 4}: sxx 5, syy 26, sxy 11
    CHECK(value("regr_avgy") == Catch::Approx(4.0));
    CHECK(value("regr_avgx") == Catch::Approx(2.5));
    CHECK(value("regr_sxx") == Catch::Approx(5.0));
    CHECK(value("regr_syy") == Catch::Approx(26.0));
    CHECK(value("regr_sxy") == Catch::Approx(11.0));
    CHECK(value("covar_pop") == Catch::Approx(11.0 / 4));
    CHECK(value("covar_samp") == Catch::Approx(11.0 / 3));
    CHECK(value("corr") == Catch::Approx(11.0 / std::sqrt(130.0)));
    CHECK(value("regr_slope") == Catch::Approx(2.2));
    CHECK(value("regr_intercept") == Catch::Approx(-1.5));
    CHECK(value("regr_r2") == Catch::Approx(121.0 / 130.0));
    auto count = run("regr_count", fitted, missing);
    REQUIRE_FALSE(count.has_error());
    CHECK(count.value().data<int64_t>()[0] == 4);

    SECTION("x does not vary") {
        const std::vector<std::vector<double>> upright{{1, 2, 3}, {7, 7, 7}};
        for (const std::string name : {"corr", "regr_slope", "regr_intercept", "regr_r2"}) {
            CAPTURE(name);
            require_single_null(run(name, upright, never_null));
        }
    }
    SECTION("y does not vary") {
        const std::vector<std::vector<double>> level{{7, 7, 7}, {1, 2, 3}};
        require_single_null(run("corr", level, never_null));
        CHECK(is_exactly(single_number(run("regr_r2", level, never_null)), 1.0));
        CHECK(is_exactly(single_number(run("regr_slope", level, never_null)), 0.0));
    }
    SECTION("one pair") {
        const std::vector<std::vector<double>> single{{7}, {1}};
        require_single_null(run("covar_samp", single, never_null));
        CHECK(is_exactly(single_number(run("covar_pop", single, never_null)), 0.0));
    }
    SECTION("no pair") {
        auto all_null = [](uint64_t, uint64_t) { return true; };
        for (const std::string name : {"covar_pop", "corr", "regr_avgx", "regr_sxy", "regr_slope"}) {
            CAPTURE(name);
            require_single_null(run(name, fitted, all_null));
        }
        auto none = run("regr_count", fitted, all_null);
        REQUIRE_FALSE(none.has_error());
        CHECK(none.value().data<int64_t>()[0] == 0);
    }
}

#if not defined(NDEBUG)
TEST_CASE("components::compute::aggregate::errors_name_the_function_that_refused") {
    aggregate_registry_fixture fx;

    auto origin_of = [](const core::error_t& error) {
        return std::pair<std::string, std::string>{error.error_origin.file_name(), error.error_origin.function_name()};
    };

    auto sum_type = fx.result_type("sum", {logical_type::INTEGER, logical_type::INTEGER});
    REQUIRE(sum_type.has_error());
    auto [sum_type_file, sum_type_function] = origin_of(sum_type.error());
    CHECK(sum_type_file.ends_with("aggregate.cpp"));
    CHECK(sum_type_function.find("sum_result_type") != std::string::npos);

    auto avg_type = fx.result_type("avg", {logical_type::INTEGER, logical_type::INTEGER});
    REQUIRE(avg_type.has_error());
    auto [avg_type_file, avg_type_function] = origin_of(avg_type.error());
    CHECK(avg_type_file.ends_with("aggregate.cpp"));
    CHECK(avg_type_function.find("avg_result_type") != std::string::npos);

    auto overflow = fx.run_one_group(*fx.get("sum"),
                                     fx.typed_chunk<int64_t>(logical_type::BIGINT, {INT64_MAX, int64_t{1}}),
                                     logical_type::BIGINT);
    REQUIRE(overflow.has_error());
    REQUIRE(overflow.error().type == core::error_code_t::numeric_value_out_of_range);
    auto [overflow_file, overflow_function] = origin_of(overflow.error());
    CHECK(overflow_file.ends_with("aggregate.cpp"));
    CHECK(overflow_function.find("sum_update") != std::string::npos);

    for (const std::string name : {"sum", "avg"}) {
        CAPTURE(name);
        auto unsupported = fx.run_one_group(*fx.get(name), fx.int_chunk({1, 2}), logical_type::BOOLEAN);
        REQUIRE(unsupported.has_error());
        REQUIRE(unsupported.error().type == core::error_code_t::internal_error);
        CHECK(std::string{unsupported.error().what} == name + " does not accumulate the type it was given");
        auto [unsupported_file, unsupported_function] = origin_of(unsupported.error());
        CHECK(unsupported_file.ends_with("aggregate.cpp"));
        CHECK(unsupported_function.find(name + "_finalize") != std::string::npos);
    }
}
#endif
