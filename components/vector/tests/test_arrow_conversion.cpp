#include "arrow/arrow_converter.hpp"

#include <catch2/catch_test_macros.hpp>

#include <components/vector/arrow/arrow_appender.hpp>
#include <components/vector/arrow/arrow_converter.hpp>
#include <components/vector/arrow/scaner/arrow_conversion.hpp>
#include <components/vector/arrow/schema_metadata.hpp>
#include <components/vector/cell_equal.hpp>
#include <core/date/date_types.hpp>

using namespace components::vector::arrow;
using namespace components::vector;
using namespace components::types;

data_chunk_t& only_single_chunk(std::pmr::vector<data_chunk_t>& chunks) {
    REQUIRE(chunks.size() == 1);
    return chunks.front();
}

// An Arrow record batch is as long as its producer made it; it comes back as chunks no larger than a vector.
TEST_CASE("components::vector::arrow_batch_longer_than_a_vector") {
    auto resource = core::pmr::otterbrix_resource();
    std::pmr::vector<complex_logical_type> types(&resource);
    types.emplace_back(logical_type::BIGINT, "id");
    types.emplace_back(logical_type::TEXT, "text");
    types.emplace_back(logical_type::DOUBLE, "nullable");
    types.emplace_back(complex_logical_type::create_list(logical_type::UINTEGER, "list"));

    const auto total_rows = static_cast<size_t>(DEFAULT_VECTOR_CAPACITY * 3.4);
    std::pmr::vector<data_chunk_t> source(&resource);
    for (size_t first = 0; first < total_rows; first += DEFAULT_VECTOR_CAPACITY) {
        const size_t count = std::min<size_t>(DEFAULT_VECTOR_CAPACITY, total_rows - first);
        data_chunk_t chunk(&resource, types, count);
        chunk.set_cardinality(count);
        for (size_t row = 0; row < count; row++) {
            const size_t global_row = first + row;
            chunk.set_value(0, row, static_cast<int64_t>(global_row));
            const std::string text{"row_" + std::to_string(global_row)};
            chunk.set_value(1, row, std::string_view{text});
            if (global_row % 7 == 0) {
                chunk.data[2].set_null(row, true);
            } else {
                chunk.set_value(2, row, static_cast<double>(global_row) / 2);
            }
            std::vector<uint32_t> list(global_row % 5, static_cast<uint32_t>(global_row));
            chunk.set_value(3, row, list);
        }
        source.push_back(std::move(chunk));
    }

    auto appender = arrow_appender_t::create(&resource, types, total_rows);
    REQUIRE_FALSE(appender.has_error());
    for (auto& chunk : source) {
        REQUIRE_FALSE(appender.value().append(chunk, 0, chunk.size(), chunk.size()).contains_error());
    }
    auto finalized = appender.value().finalize();
    REQUIRE_FALSE(finalized.has_error());
    ArrowArray arrow_array = finalized.value();
    ArrowSchema schema;
    REQUIRE_FALSE(to_arrow_schema(&resource, &schema, types).contains_error());
    auto schema_res = schema_from_arrow(&resource, &schema);
    REQUIRE(!schema_res.has_error());

    auto res_w = data_chunks_from_arrow(&resource, &arrow_array, std::move(schema_res.value()));
    REQUIRE(!res_w.has_error());
    auto& converted = res_w.value();
    REQUIRE(converted.size() == source.size());
    for (size_t index = 0; index < converted.size(); index++) {
        REQUIRE(converted[index].size() <= DEFAULT_VECTOR_CAPACITY);
        REQUIRE(converted[index].size() == source[index].size());
        for (size_t column = 0; column < types.size(); column++) {
            for (size_t row = 0; row < source[index].size(); row++) {
                REQUIRE(cells_equal(source[index].data[column], row, converted[index].data[column], row));
            }
        }
    }
    schema.release(&schema);
}

TEST_CASE("components::vector::data_chunk_to_arrow") {
    {
        constexpr size_t chunk_size = DEFAULT_VECTOR_CAPACITY;
        constexpr size_t array_size = 5;
        constexpr size_t max_list_size = 128;
        auto list_length = [&](size_t i) { return i - (i / max_list_size) * max_list_size; };

        auto resource = core::pmr::otterbrix_resource();
        std::pmr::vector<complex_logical_type> types(&resource);

        types.emplace_back(logical_type::BIGINT, "fixed_size");
        types.emplace_back(logical_type::TEXT, "string");
        types.emplace_back(logical_type::DOUBLE, "double");
        types.emplace_back(logical_type::BOOLEAN, "bool");
        types.emplace_back(complex_logical_type::create_array(logical_type::UBIGINT, array_size, "array_fixed"));
        types.emplace_back(complex_logical_type::create_array(logical_type::TEXT, array_size, "array_string"));
        types.emplace_back(complex_logical_type::create_list(logical_type::UINTEGER, "list_fixed"));
        types.emplace_back(complex_logical_type::create_list(logical_type::TEXT, "list_string"));
        {
            std::pmr::vector<complex_logical_type> fields(&resource);
            fields.emplace_back(logical_type::BOOLEAN, "flag");
            fields.emplace_back(logical_type::INTEGER, "number");
            fields.emplace_back(logical_type::TEXT, "string");
            fields.emplace_back(complex_logical_type::create_list(logical_type::USMALLINT, "array"));
            types.emplace_back(complex_logical_type::create_struct("struct", fields));
        }

        data_chunk_t chunk(&resource, types, chunk_size);
        chunk.set_cardinality(chunk_size);

        for (size_t i = 0; i < chunk_size; i++) {
            // fixed
            { chunk.set_value(0, i, int64_t(i)); }
            // string
            { chunk.set_value(1, i, std::string_view{"long_string_with_index_" + std::to_string(i)}); }
            // double
            { chunk.set_value(2, i, double(i) + 0.1); }
            // bool
            { chunk.set_value(3, i, i % 2 != 0); }
            // array_fixed
            {
                std::vector<uint64_t> arr;
                arr.reserve(array_size);
                for (size_t j = 0; j < array_size; j++) {
                    arr.emplace_back(uint64_t{i * array_size + j});
                }
                chunk.set_value(4, i, arr);
            }
            // array_string
            {
                std::vector<std::string> storage;
                storage.reserve(array_size);
                for (size_t j = 0; j < array_size; j++) {
                    storage.push_back("long_string_with_index_" + std::to_string(i * array_size + j));
                }
                std::vector<std::string_view> arr;
                arr.reserve(array_size);
                for (const auto& s : storage) {
                    arr.emplace_back(std::string_view{s});
                }
                chunk.set_value(5, i, arr);
            }
            // list_fixed
            {
                // test that each list entry can be a different length
                std::vector<uint32_t> list;
                list.reserve(list_length(i));
                for (size_t j = 0; j < list_length(i); j++) {
                    list.emplace_back(static_cast<uint32_t>(i * list_length(i) + j));
                }
                chunk.set_value(6, i, list);
            }
            // list_string
            {
                // test that each list entry can be a different length
                std::vector<std::string> storage;
                storage.reserve(list_length(i));
                for (size_t j = 0; j < list_length(i); j++) {
                    storage.push_back("long_string_with_index_" + std::to_string(i * list_length(i) + j));
                }
                std::vector<std::string_view> list;
                list.reserve(list_length(i));
                for (const auto& s : storage) {
                    list.emplace_back(std::string_view{s});
                }
                chunk.set_value(7, i, list);
            }
            // struct
            {
                std::vector<uint16_t> arr;
                arr.reserve(i);
                for (size_t j = 0; j < i; j++) {
                    arr.emplace_back(static_cast<uint16_t>(j));
                }
                const std::string name{"long_string_with_index_" + std::to_string(i)};
                auto& fields = chunk.data[8].entries();
                fields[0]->set_value(i, i % 2 != 0);
                fields[1]->set_value(i, static_cast<int32_t>(i));
                fields[2]->set_value(i, std::string_view{name});
                fields[3]->set_value(i, arr);
            }
        }

        ArrowSchema schema;
        ArrowArray arrow_array;
        REQUIRE_FALSE(to_arrow_schema(&resource, &schema, types).contains_error());
        REQUIRE_FALSE(to_arrow_array(chunk, &arrow_array).contains_error());
        auto schema_res = schema_from_arrow(&resource, &schema);
        REQUIRE(!schema_res.has_error());
        auto res_w = data_chunks_from_arrow(&resource, &arrow_array, std::move(schema_res.value()));
        REQUIRE(!res_w.has_error());
        auto& res = only_single_chunk(res_w.value());
        REQUIRE(chunk.column_count() == res.column_count());
        REQUIRE(chunk.size() == res.size());
        for (size_t i = 0; i < chunk.column_count(); i++) {
            for (size_t j = 0; j < chunk.size(); j++) {
                REQUIRE(cells_equal(chunk.data[i], j, res.data[i], j));
            }
        }
        schema.release(&schema);
    }
    {
        constexpr size_t chunk_size = DEFAULT_VECTOR_CAPACITY;
        constexpr size_t array_size = 5;
        constexpr size_t max_list_size = 128;
        auto list_length = [&](size_t i) { return i - (i / max_list_size) * max_list_size; };

        auto resource = core::pmr::otterbrix_resource();
        std::pmr::vector<complex_logical_type> types(&resource);

        types.emplace_back(logical_type::BIGINT, "fixed_size");
        types.emplace_back(logical_type::TEXT, "string");
        types.emplace_back(logical_type::DOUBLE, "double");
        types.emplace_back(logical_type::BOOLEAN, "bool");
        types.emplace_back(complex_logical_type::create_array(logical_type::UBIGINT, array_size, "array_fixed"));
        types.emplace_back(complex_logical_type::create_array(logical_type::TEXT, array_size, "array_string"));
        types.emplace_back(complex_logical_type::create_list(logical_type::UINTEGER, "list_fixed"));
        types.emplace_back(complex_logical_type::create_list(logical_type::TEXT, "list_string"));
        {
            std::pmr::vector<complex_logical_type> fields(&resource);
            fields.emplace_back(logical_type::BOOLEAN, "flag");
            fields.emplace_back(logical_type::INTEGER, "number");
            fields.emplace_back(logical_type::TEXT, "string");
            fields.emplace_back(complex_logical_type::create_list(logical_type::USMALLINT, "array"));
            types.emplace_back(complex_logical_type::create_struct("struct", fields));
        }

        data_chunk_t chunk(&resource, types, chunk_size);
        chunk.set_cardinality(chunk_size);

        for (size_t i = 0; i < chunk_size; i++) {
            // fixed
            { chunk.set_value(0, i, int64_t(i)); }
            // string
            { chunk.set_value(1, i, std::string_view{"long_string_with_index_" + std::to_string(i)}); }
            // double
            { chunk.set_value(2, i, double(i) + 0.1); }
            // bool
            { chunk.set_value(3, i, i % 2 != 0); }
            // array_fixed
            {
                std::vector<uint64_t> arr;
                arr.reserve(array_size);
                for (size_t j = 0; j < array_size; j++) {
                    arr.emplace_back(uint64_t{i * array_size + j});
                }
                chunk.set_value(4, i, arr);
            }
            // array_string
            {
                std::vector<std::string> storage;
                storage.reserve(array_size);
                for (size_t j = 0; j < array_size; j++) {
                    storage.push_back("long_string_with_index_" + std::to_string(i * array_size + j));
                }
                std::vector<std::string_view> arr;
                arr.reserve(array_size);
                for (const auto& s : storage) {
                    arr.emplace_back(std::string_view{s});
                }
                chunk.set_value(5, i, arr);
            }
            // list_fixed
            {
                // test that each list entry can be a different length
                std::vector<uint32_t> list;
                list.reserve(list_length(i));
                for (size_t j = 0; j < list_length(i); j++) {
                    list.emplace_back(static_cast<uint32_t>(i * list_length(i) + j));
                }
                chunk.set_value(6, i, list);
            }
            // list_string
            {
                // test that each list entry can be a different length
                std::vector<std::string> storage;
                storage.reserve(list_length(i));
                for (size_t j = 0; j < list_length(i); j++) {
                    storage.push_back("long_string_with_index_" + std::to_string(i * list_length(i) + j));
                }
                std::vector<std::string_view> list;
                list.reserve(list_length(i));
                for (const auto& s : storage) {
                    list.emplace_back(std::string_view{s});
                }
                chunk.set_value(7, i, list);
            }
            // struct
            {
                std::vector<uint16_t> arr;
                arr.reserve(i);
                for (size_t j = 0; j < i; j++) {
                    arr.emplace_back(static_cast<uint16_t>(j));
                }
                const std::string name{"long_string_with_index_" + std::to_string(i)};
                auto& fields = chunk.data[8].entries();
                fields[0]->set_value(i, i % 2 != 0);
                fields[1]->set_value(i, static_cast<int32_t>(i));
                fields[2]->set_value(i, std::string_view{name});
                fields[3]->set_value(i, arr);
            }
        }

        ArrowSchema schema;
        ArrowArray arrow_array;
        REQUIRE_FALSE(to_arrow_schema(&resource, &schema, types).contains_error());
        REQUIRE_FALSE(to_arrow_array(chunk, &arrow_array).contains_error());
        auto schema_res = schema_from_arrow(&resource, &schema);
        REQUIRE(!schema_res.has_error());
        auto res_w = data_chunks_from_arrow(&resource, &arrow_array, std::move(schema_res.value()));
        REQUIRE(!res_w.has_error());
        auto& res = only_single_chunk(res_w.value());
        REQUIRE(chunk.column_count() == res.column_count());
        REQUIRE(chunk.size() == res.size());
        for (size_t i = 0; i < chunk.column_count(); i++) {
            for (size_t j = 0; j < chunk.size(); j++) {
                REQUIRE(cells_equal(chunk.data[i], j, res.data[i], j));
            }
        }
        schema.release(&schema);
    }
}

TEST_CASE("components::vector::data_chunk_to_arrow::datetime") {
    constexpr size_t chunk_size = 64;
    using namespace core::date;

    auto resource = core::pmr::otterbrix_resource();
    std::pmr::vector<complex_logical_type> types(&resource);

    types.emplace_back(logical_type::DATE, "date_col");
    types.emplace_back(logical_type::TIME, "time_col");
    types.emplace_back(logical_type::TIMESTAMP, "ts_col");
    types.emplace_back(logical_type::TIMESTAMP_TZ, "tstz_col");
    types.emplace_back(logical_type::INTERVAL, "interval_col");

    data_chunk_t chunk(&resource, types, chunk_size);
    chunk.set_cardinality(chunk_size);

    for (size_t i = 0; i < chunk_size; i++) {
        chunk.data[0].set_value(i, date_t{days{static_cast<int32_t>(i) - 100}});
        chunk.data[1].set_value(i, core::date::time_t{microseconds{static_cast<int64_t>(i) * 1000000LL}});
        chunk.data[2].set_value(i, timestamp_t{microseconds{static_cast<int64_t>(i) * 1000000LL - 86400000000LL}});
        chunk.data[3].set_value(i, timestamptz_t{microseconds{static_cast<int64_t>(i) * 1000000LL}});
        chunk.data[4].set_value(i,
                                interval_t{microseconds{static_cast<int64_t>(i) * 1000LL},
                                           days{static_cast<int32_t>(i)},
                                           months{static_cast<int32_t>(i % 12)}});
    }

    ArrowSchema schema;
    ArrowArray arrow_array;
    REQUIRE_FALSE(to_arrow_schema(&resource, &schema, types).contains_error());
    REQUIRE_FALSE(to_arrow_array(chunk, &arrow_array).contains_error());
    auto schema_res = schema_from_arrow(&resource, &schema);
    REQUIRE(!schema_res.has_error());
    auto res_w = data_chunks_from_arrow(&resource, &arrow_array, std::move(schema_res.value()));
    REQUIRE(!res_w.has_error());
    auto& res = only_single_chunk(res_w.value());

    REQUIRE(chunk.column_count() == res.column_count());
    REQUIRE(chunk.size() == res.size());
    for (size_t i = 0; i < chunk.column_count(); i++) {
        for (size_t j = 0; j < chunk.size(); j++) {
            REQUIRE(cells_equal(chunk.data[i], j, res.data[i], j));
        }
    }
    schema.release(&schema);
}

TEST_CASE("components::vector::arrow_scan::sparse_union_fills_tag_and_active_member") {
    core::pmr::otterbrix_resource resource;

    ArrowSchema child_a{};
    child_a.format = "i";
    child_a.name = "a";
    ArrowSchema child_b{};
    child_b.format = "l";
    child_b.name = "b";
    ArrowSchema* schema_children[] = {&child_a, &child_b};
    ArrowSchema schema{};
    schema.format = "+us:0,1";
    schema.name = "u";
    schema.n_children = 2;
    schema.children = schema_children;

    // rows: a=7, b=9, a=NULL
    const int8_t type_ids[] = {0, 1, 0};
    const int32_t a_data[] = {7, 0, 0};
    const uint8_t a_validity[] = {0b011};
    const int64_t b_data[] = {0, 9, 0};
    const void* a_buffers[] = {a_validity, a_data};
    const void* b_buffers[] = {nullptr, b_data};
    ArrowArray a_array{};
    a_array.length = 3;
    a_array.null_count = 1;
    a_array.n_buffers = 2;
    a_array.buffers = a_buffers;
    ArrowArray b_array{};
    b_array.length = 3;
    b_array.n_buffers = 2;
    b_array.buffers = b_buffers;
    ArrowArray* array_children[] = {&a_array, &b_array};
    const void* union_buffers[] = {nullptr, type_ids};
    ArrowArray array{};
    array.length = 3;
    array.n_buffers = 2;
    array.buffers = union_buffers;
    array.n_children = 2;
    array.children = array_children;

    auto arrow_type = arrow_logical_type(&resource, schema);
    REQUIRE_FALSE(arrow_type.has_error());
    vector_t vec(&resource, arrow_type.value()->type(), 3);
    arrow_array_scan_state state;
    auto err = scaner::arrow_column_to_vector(vec, array, 0, state, 3, *arrow_type.value());
    REQUIRE_FALSE(err.contains_error());

    auto& tag = *vec.entries()[0];
    auto& member_a = *vec.entries()[1];
    auto& member_b = *vec.entries()[2];

    CHECK_FALSE(tag.is_null(0));
    CHECK(tag.get_value<uint8_t>(0) == 0);
    CHECK_FALSE(member_a.is_null(0));
    CHECK(member_a.get_value<int32_t>(0) == 7);
    CHECK(member_b.is_null(0));

    CHECK_FALSE(tag.is_null(1));
    CHECK(tag.get_value<uint8_t>(1) == 1);
    CHECK(member_a.is_null(1));
    CHECK_FALSE(member_b.is_null(1));
    CHECK(member_b.get_value<int64_t>(1) == 9);

    CHECK(tag.is_null(2));
    CHECK_FALSE(vec.is_null(0));
    CHECK_FALSE(vec.is_null(1));
    CHECK(vec.is_null(2));
}

TEST_CASE("components::vector::arrow_conversion::uuid") {
    auto resource = core::pmr::otterbrix_resource();
    std::pmr::vector<complex_logical_type> types(&resource);
    types.emplace_back(logical_type::UUID, "id");
    types.emplace_back(complex_logical_type::create_list(logical_type::UUID, "ids"));
    constexpr size_t rows = 5;
    const auto id_of = [](size_t row) { return absl::MakeUint128(0xF0EEBC999C0B4EF8ULL + row, 0xBB6D6BB9BD380A11ULL); };

    data_chunk_t chunk(&resource, types, rows);
    chunk.set_cardinality(rows);
    for (size_t row = 0; row < rows; row++) {
        if (row == 3) {
            chunk.data[0].set_null(row, true);
        } else {
            chunk.set_value(0, row, id_of(row));
        }
        chunk.set_value(1, row, std::vector<uint128_t>(row, id_of(row)));
    }

    ArrowSchema schema;
    ArrowArray array;
    REQUIRE_FALSE(to_arrow_schema(&resource, &schema, types).contains_error());
    REQUIRE_FALSE(to_arrow_array(chunk, &array).contains_error());
    CHECK(std::string{schema.children[0]->format} == "w:16");
    CHECK(arrow_schema_metadata_t{schema.children[0]->metadata}.extension_name() == "arrow.uuid");
    const auto* bytes = static_cast<const uint8_t*>(array.children[0]->buffers[1]);
    const uint8_t expected[] =
        {0xF0, 0xEE, 0xBC, 0x99, 0x9C, 0x0B, 0x4E, 0xF8, 0xBB, 0x6D, 0x6B, 0xB9, 0xBD, 0x38, 0x0A, 0x11};
    CHECK(std::equal(std::begin(expected), std::end(expected), bytes));

    auto table = schema_from_arrow(&resource, &schema);
    REQUIRE_FALSE(table.has_error());
    CHECK(table.value().get_types()[0].type() == logical_type::UUID);
    auto converted = data_chunks_from_arrow(&resource, &array, std::move(table.value()));
    REQUIRE_FALSE(converted.has_error());
    auto& result = only_single_chunk(converted.value());
    REQUIRE(result.size() == rows);
    for (size_t column = 0; column < types.size(); column++) {
        for (size_t row = 0; row < rows; row++) {
            CHECK(cells_equal(chunk.data[column], row, result.data[column], row));
        }
    }
    schema.release(&schema);
}

TEST_CASE("components::vector::arrow_conversion::fixed-size binary without the uuid extension stays binary") {
    auto resource = core::pmr::otterbrix_resource();
    ArrowSchema schema{};
    schema.format = "w:16";
    schema.name = "raw";
    auto type = arrow_logical_type(&resource, schema);
    REQUIRE_FALSE(type.has_error());
    CHECK(type.value()->type().type() == logical_type::BLOB);
}

TEST_CASE("components::vector::arrow_conversion::int128_and_blob") {
    auto resource = core::pmr::otterbrix_resource();
    std::pmr::vector<complex_logical_type> types(&resource);
    types.emplace_back(logical_type::HUGEINT, "signed");
    types.emplace_back(logical_type::UHUGEINT, "unsigned");
    types.emplace_back(logical_type::BLOB, "blob");
    types.emplace_back(complex_logical_type::create_list(logical_type::HUGEINT, "signed_list"));
    types.emplace_back(complex_logical_type::create_list(logical_type::BLOB, "blob_list"));
    constexpr size_t rows = 5;
    constexpr size_t null_row = 3;
    const auto wide = absl::MakeInt128(0x1234567890ABCDEF, 0xFEDCBA0987654321ULL);
    const std::string bytes{"\0\xff middle \0 end\0", 16};

    data_chunk_t chunk(&resource, types, rows);
    chunk.set_cardinality(rows);
    for (size_t row = 0; row < rows; row++) {
        const int128_t number = (row % 2 == 0 ? wide : -wide) + static_cast<int64_t>(row);
        const std::string_view blob{bytes.data(), bytes.size() - row};
        if (row == null_row) {
            for (size_t column = 0; column < 3; column++) {
                chunk.data[column].set_null(row, true);
            }
        } else {
            chunk.set_value(0, row, number);
            chunk.set_value(1, row, static_cast<uint128_t>(wide) + row);
            chunk.set_value(2, row, blob);
        }
        chunk.set_value(3, row, std::vector<int128_t>(row, number));
        chunk.set_value(4, row, std::vector<std::string_view>(row, blob));
    }

    ArrowSchema schema;
    ArrowArray array;
    REQUIRE_FALSE(to_arrow_schema(&resource, &schema, types).contains_error());
    REQUIRE_FALSE(to_arrow_array(chunk, &array).contains_error());
    CHECK(std::string{schema.children[0]->format} == "d:38,0");
    CHECK(std::string{schema.children[1]->format} == "d:38,0");
    CHECK(std::string{schema.children[2]->format} == "Z");

    auto table = schema_from_arrow(&resource, &schema);
    REQUIRE_FALSE(table.has_error());
    for (size_t column = 0; column < types.size(); column++) {
        CHECK(table.value().get_types()[column] == types[column]);
    }
    auto converted = data_chunks_from_arrow(&resource, &array, std::move(table.value()));
    REQUIRE_FALSE(converted.has_error());
    auto& result = only_single_chunk(converted.value());
    REQUIRE(result.size() == rows);
    for (size_t column = 0; column < types.size(); column++) {
        for (size_t row = 0; row < rows; row++) {
            CHECK(result.data[column].is_null(row) == (column < 3 && row == null_row));
            CHECK(cells_equal(chunk.data[column], row, result.data[column], row));
        }
    }
    CHECK(result.data[2].data<std::string_view>()[0] == bytes);
    schema.release(&schema);
}

TEST_CASE("components::vector::arrow_conversion::decimal from another producer stays decimal") {
    auto resource = core::pmr::otterbrix_resource();
    ArrowSchema schema{};
    schema.format = "d:38,0";
    schema.name = "number";
    auto type = arrow_logical_type(&resource, schema);
    REQUIRE_FALSE(type.has_error());
    CHECK(type.value()->type().type() == logical_type::DECIMAL);
}

TEST_CASE("components::vector::to_arrow_array::int128_digit_limit") {
    auto resource = core::pmr::otterbrix_resource();
    int128_t limit = 1;
    for (size_t digit = 0; digit < 38; digit++) {
        limit *= 10;
    }
    const auto exports = [&](logical_type type, auto value) {
        std::pmr::vector<complex_logical_type> types(&resource);
        types.emplace_back(type, "number");
        data_chunk_t chunk(&resource, types, 1);
        chunk.set_cardinality(1);
        chunk.set_value(0, 0, value);
        ArrowArray array;
        const bool exported = !to_arrow_array(chunk, &array).contains_error();
        CHECK((array.release != nullptr) == exported);
        if (exported) {
            array.release(&array);
        }
        return exported;
    };
    CHECK(exports(logical_type::HUGEINT, int128_t{limit - 1}));
    CHECK(exports(logical_type::HUGEINT, int128_t{1 - limit}));
    CHECK_FALSE(exports(logical_type::HUGEINT, int128_t{limit}));
    CHECK_FALSE(exports(logical_type::HUGEINT, int128_t{-limit}));
    CHECK_FALSE(exports(logical_type::HUGEINT, absl::Int128Min()));
    CHECK(exports(logical_type::UHUGEINT, static_cast<uint128_t>(limit - 1)));
    CHECK_FALSE(exports(logical_type::UHUGEINT, static_cast<uint128_t>(limit)));
    CHECK_FALSE(exports(logical_type::UHUGEINT, absl::Uint128Max()));
}

TEST_CASE("components::vector::arrow_conversion::binary_layouts") {
    auto resource = core::pmr::otterbrix_resource();
    // Three values of 14 bytes, zero bytes included; the middle row is NULL.
    constexpr size_t width = 14;
    const std::string data{"\0first\0value\0\0"
                           "--------------"
                           "third\0value\0\xff\0",
                           3 * width};
    const uint8_t validity[] = {0b101};

    const auto check = [&](const char* format, std::vector<const void*> buffers) {
        ArrowSchema child_schema{};
        child_schema.format = format;
        child_schema.name = "raw";
        child_schema.release = [](ArrowSchema*) {};
        ArrowSchema* schema_children[] = {&child_schema};
        ArrowSchema schema{};
        schema.format = "+s";
        schema.n_children = 1;
        schema.children = schema_children;

        ArrowArray child{};
        child.length = 3;
        child.null_count = 1;
        child.n_buffers = static_cast<int64_t>(buffers.size());
        child.buffers = buffers.data();
        ArrowArray* array_children[] = {&child};
        ArrowArray array{};
        array.length = 3;
        array.n_children = 1;
        array.children = array_children;

        auto table = schema_from_arrow(&resource, &schema);
        REQUIRE_FALSE(table.has_error());
        auto converted = data_chunks_from_arrow(&resource, &array, std::move(table.value()));
        REQUIRE_FALSE(converted.has_error());
        auto& result = only_single_chunk(converted.value());
        const auto& column = result.data[0];
        REQUIRE(column.type().type() == logical_type::BLOB);
        CHECK(column.data<std::string_view>()[0] == std::string_view(data).substr(0, width));
        CHECK(column.is_null(1));
        CHECK(column.data<std::string_view>()[2] == std::string_view(data).substr(2 * width, width));
    };

    SECTION("binary") {
        const int32_t offsets[] = {0, 14, 28, 42};
        check("z", {validity, offsets, data.data()});
    }
    SECTION("large binary") {
        const int64_t offsets[] = {0, 14, 28, 42};
        check("Z", {validity, offsets, data.data()});
    }
    SECTION("fixed-size binary") { check("w:14", {validity, data.data()}); }
    SECTION("binary view") {
        struct view_t {
            int32_t length;
            char prefix[4];
            int32_t buffer_index;
            int32_t offset;
        };
        view_t views[3]{};
        for (int32_t row = 0; row < 3; row++) {
            views[row].length = static_cast<int32_t>(width);
            views[row].offset = row * static_cast<int32_t>(width);
            std::copy_n(data.data() + views[row].offset, 4, views[row].prefix);
        }
        const int64_t buffer_sizes[] = {static_cast<int64_t>(data.size())};
        check("vz", {validity, views, data.data(), buffer_sizes});
    }
}

TEST_CASE("components::vector::to_arrow_schema::unsupported_type_is_an_error") {
    auto resource = core::pmr::otterbrix_resource();

    SECTION("top level column") {
        std::pmr::vector<complex_logical_type> types(&resource);
        types.emplace_back(logical_type::INTEGER, "a");
        types.emplace_back(logical_type::REGCLASS, "u");

        ArrowSchema schema;
        auto err = to_arrow_schema(&resource, &schema, types);
        REQUIRE(err.contains_error());
        CHECK(err.type == core::error_code_t::unimplemented_yet);
        CHECK(err.what == "Unsupported Arrow type 38");
        CHECK(schema.release == nullptr);
    }
    SECTION("struct field") {
        std::pmr::vector<complex_logical_type> fields(&resource);
        fields.emplace_back(logical_type::INTEGER, "a");
        fields.emplace_back(logical_type::REGCLASS, "u");
        std::pmr::vector<complex_logical_type> types(&resource);
        types.emplace_back(complex_logical_type::create_struct("s", fields));

        ArrowSchema schema;
        auto err = to_arrow_schema(&resource, &schema, types);
        REQUIRE(err.contains_error());
        CHECK(err.what == "Unsupported Arrow type 38");
        CHECK(schema.release == nullptr);
    }
}

TEST_CASE("components::vector::to_arrow_array::unsupported_type_is_an_error") {
    auto resource = core::pmr::otterbrix_resource();

    SECTION("top level column") {
        std::pmr::vector<complex_logical_type> types(&resource);
        types.emplace_back(logical_type::INTEGER, "a");
        types.emplace_back(logical_type::REGCLASS, "u");
        data_chunk_t chunk(&resource, types, 4);
        chunk.set_cardinality(0);

        ArrowArray array;
        auto err = to_arrow_array(chunk, &array);
        REQUIRE(err.contains_error());
        CHECK(err.type == core::error_code_t::unimplemented_yet);
        CHECK(err.what == "Unsupported type in OtterBrix -> initialize_function_pointers()");
        CHECK(array.release == nullptr);
    }
    SECTION("list element") {
        std::pmr::vector<complex_logical_type> types(&resource);
        types.emplace_back(complex_logical_type::create_list(logical_type::REGCLASS, "l"));
        data_chunk_t chunk(&resource, types, 4);
        chunk.set_cardinality(0);

        ArrowArray array;
        auto err = to_arrow_array(chunk, &array);
        REQUIRE(err.contains_error());
        CHECK(err.what == "Unsupported type in OtterBrix -> initialize_function_pointers()");
        CHECK(array.release == nullptr);
    }
}

namespace {
    std::pmr::vector<complex_logical_type> map_column(std::pmr::memory_resource* resource) {
        std::pmr::vector<complex_logical_type> types(resource);
        types.emplace_back(complex_logical_type::create_map(resource,
                                                            complex_logical_type{logical_type::INTEGER},
                                                            complex_logical_type{logical_type::INTEGER},
                                                            "m"));
        return types;
    }

    void fill_map_row(data_chunk_t& chunk, bool second_key_is_null) {
        auto& map = chunk.data[0];
        map.reserve(2);
        auto& key = *map.entry().entries()[0];
        auto& value = *map.entry().entries()[1];
        key.set_value(0, int32_t{1});
        value.set_value(0, int32_t{10});
        key.set_value(1, int32_t{2});
        if (second_key_is_null) {
            key.set_null(1, true);
        }
        value.set_value(1, int32_t{20});
        map.set_list_size(2);
        map.data<list_entry_t>()[0] = list_entry_t{0, 2};
        chunk.set_cardinality(1);
    }
} // namespace

TEST_CASE("components::vector::to_arrow_array::map") {
    auto resource = core::pmr::otterbrix_resource();
    auto types = map_column(&resource);

    SECTION("exports keys and values") {
        data_chunk_t chunk(&resource, types, 4);
        fill_map_row(chunk, false);

        ArrowArray array;
        auto err = to_arrow_array(chunk, &array);
        REQUIRE_FALSE(err.contains_error());
        REQUIRE(array.n_children == 1);
        auto& map = *array.children[0];
        CHECK(map.length == 1);
        REQUIRE(map.n_children == 1);
        auto& entries = *map.children[0];
        CHECK(entries.length == 2);
        REQUIRE(entries.n_children == 2);
        auto keys = static_cast<const int32_t*>(entries.children[0]->buffers[1]);
        auto values = static_cast<const int32_t*>(entries.children[1]->buffers[1]);
        CHECK(keys[0] == 1);
        CHECK(keys[1] == 2);
        CHECK(values[0] == 10);
        CHECK(values[1] == 20);
        array.release(&array);
        CHECK(array.release == nullptr);
    }
    SECTION("a NULL key is an error") {
        data_chunk_t chunk(&resource, types, 4);
        fill_map_row(chunk, true);

        ArrowArray array;
        auto err = to_arrow_array(chunk, &array);
        REQUIRE(err.contains_error());
        CHECK(err.type == core::error_code_t::null_value_not_allowed);
        CHECK(err.what == "Arrow doesn't accept NULL keys on Maps");
        CHECK(array.release == nullptr);
    }
}

TEST_CASE("components::vector::to_arrow_array::list_offset_past_int32_is_an_error") {
    auto resource = core::pmr::otterbrix_resource();
    std::pmr::vector<complex_logical_type> types(&resource);
    types.emplace_back(complex_logical_type::create_list(logical_type::BOOLEAN, "l"));
    data_chunk_t chunk(&resource, types, 4);
    chunk.data[0].data<list_entry_t>()[0] = list_entry_t{0, uint64_t{1} << 31};
    chunk.set_cardinality(1);

    ArrowArray array;
    auto err = to_arrow_array(chunk, &array);
    REQUIRE(err.contains_error());
    CHECK(err.type == core::error_code_t::program_limit_exceeded);
    CHECK(err.what == "Arrow Appender: the combined list offset 2147483648 exceeds 2147483647, the maximum of "
                      "regular list buffers");
    CHECK(array.release == nullptr);
}
