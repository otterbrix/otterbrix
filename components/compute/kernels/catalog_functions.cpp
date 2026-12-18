#include "../function.hpp"
#include "../kernel_utils.hpp"

#include <components/vector/vector_buffer.hpp>

#include <algorithm>
#include <cassert>
#include <cctype>
#include <charconv>
#include <cstdint>
#include <initializer_list>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

using namespace components::compute;
using namespace components::types;
using namespace components::vector;

namespace {

    // PostgreSQL's oids of the types format_type spells its own way (format_type.c).
    constexpr uint32_t bool_oid = 16;
    constexpr uint32_t int8_oid = 20;
    constexpr uint32_t int2_oid = 21;
    constexpr uint32_t int4_oid = 23;
    constexpr uint32_t float4_oid = 700;
    constexpr uint32_t float8_oid = 701;
    constexpr uint32_t bpchar_oid = 1042;
    constexpr uint32_t varchar_oid = 1043;
    constexpr uint32_t time_oid = 1083;
    constexpr uint32_t timestamp_oid = 1114;
    constexpr uint32_t timestamptz_oid = 1184;
    constexpr uint32_t interval_oid = 1186;
    constexpr uint32_t timetz_oid = 1266;
    constexpr uint32_t bit_oid = 1560;
    constexpr uint32_t varbit_oid = 1562;
    constexpr uint32_t numeric_oid = 1700;

    constexpr int64_t varhdrsz = 4;

    // numerictypmodout: (precision, scale), the scale an 11-bit signed field.
    std::string numeric_typmod(int64_t typmod) {
        const int64_t value = typmod - varhdrsz;
        const int64_t precision = (value >> 16) & 0xFFFF;
        const int64_t scale = ((value & 0x7FF) ^ 1024) - 1024;
        return "(" + std::to_string(precision) + "," + std::to_string(scale) + ")";
    }

    // intervaltypmodout: the fields of the range, then the precision unless it is the full one.
    std::string interval_typmod(int64_t typmod) {
        constexpr int64_t month = 1 << 1;
        constexpr int64_t year = 1 << 2;
        constexpr int64_t day = 1 << 3;
        constexpr int64_t hour = 1 << 10;
        constexpr int64_t minute = 1 << 11;
        constexpr int64_t second = 1 << 12;
        constexpr int64_t full_range = 0x7FFF;
        constexpr int64_t full_precision = 0xFFFF;
        const int64_t range = (typmod >> 16) & 0x7FFF;
        const int64_t precision = typmod & 0xFFFF;
        std::string fields;
        switch (range) {
            case year:
                fields = " year";
                break;
            case month:
                fields = " month";
                break;
            case day:
                fields = " day";
                break;
            case hour:
                fields = " hour";
                break;
            case minute:
                fields = " minute";
                break;
            case second:
                fields = " second";
                break;
            case year | month:
                fields = " year to month";
                break;
            case day | hour:
                fields = " day to hour";
                break;
            case day | hour | minute:
                fields = " day to minute";
                break;
            case day | hour | minute | second:
                fields = " day to second";
                break;
            case hour | minute:
                fields = " hour to minute";
                break;
            case hour | minute | second:
                fields = " hour to second";
                break;
            case minute | second:
                fields = " minute to second";
                break;
            case full_range:
            default:
                break;
        }
        if (precision != full_precision) {
            fields += "(" + std::to_string(precision) + ")";
        }
        return fields;
    }

    struct named_type_t {
        std::pmr::string name;
        uint32_t element{0};
    };

    // The types the place sees, read from the bound arguments once for the statement.
    struct format_type_state_t final : kernel_state {
        explicit format_type_state_t(std::pmr::memory_resource* resource)
            : types(resource) {}

        std::pmr::unordered_map<uint32_t, named_type_t> types;
        bool loaded{false};
    };

    core::result_wrapper_t<kernel_state_ptr> init_format_type(kernel_context& ctx, kernel_init_args) {
        return kernel_state_ptr{std::make_unique<format_type_state_t>(ctx.exec_context().resource())};
    }

    void load_types(format_type_state_t& state, const data_chunk_t& inputs) {
        const auto& oids = inputs.data[2];
        const auto& names = inputs.data[3];
        const auto& elements = inputs.data[4];
        const auto entry = oids.data<list_entry_t>()[0];
        const auto* oid_values = oids.entry().data<uint32_t>();
        const auto* name_values = names.entry().data<std::string_view>();
        const auto* element_values = elements.entry().data<uint32_t>();
        const auto name_start = names.data<list_entry_t>()[0].offset;
        const auto element_start = elements.data<list_entry_t>()[0].offset;
        for (uint64_t at = 0; at < entry.length; ++at) {
            named_type_t named{std::pmr::string{name_values[name_start + at], state.types.get_allocator().resource()},
                               element_values[element_start + at]};
            state.types.emplace(oid_values[entry.offset + at], std::move(named));
        }
        state.loaded = true;
    }

    // format_type_extended: an array is its element's name and "[]"; a typmod modifies the name only when it was
    // given and is not negative.
    std::string format_type(const format_type_state_t& state, uint32_t oid, int64_t typmod, bool given) {
        const auto found = state.types.find(oid);
        if (found == state.types.end()) {
            return "???";
        }
        if (found->second.element != 0) {
            return format_type(state, found->second.element, typmod, given) + "[]";
        }
        const bool with_typmod = given && typmod >= 0;
        const auto precision = [&]() { return with_typmod ? "(" + std::to_string(typmod) + ")" : std::string{}; };
        switch (oid) {
            case bool_oid:
                return "boolean";
            case int2_oid:
                return "smallint";
            case int4_oid:
                return "integer";
            case int8_oid:
                return "bigint";
            case float4_oid:
                return "real";
            case float8_oid:
                return "double precision";
            case numeric_oid:
                return with_typmod ? "numeric" + numeric_typmod(typmod) : "numeric";
            case interval_oid:
                return with_typmod ? "interval" + interval_typmod(typmod) : "interval";
            case time_oid:
                return "time" + precision() + " without time zone";
            case timetz_oid:
                return "time" + precision() + " with time zone";
            case timestamp_oid:
                return "timestamp" + precision() + " without time zone";
            case timestamptz_oid:
                return "timestamp" + precision() + " with time zone";
            // bpchar / bit with typmod -1 are not CHARACTER / BIT, which mean (1): the type's own name says so.
            case bpchar_oid:
                if (with_typmod) {
                    return "character(" + std::to_string(typmod - varhdrsz) + ")";
                }
                return given ? "bpchar" : "character";
            case varchar_oid:
                return with_typmod ? "character varying(" + std::to_string(typmod - varhdrsz) + ")"
                                   : "character varying";
            case bit_oid:
                if (with_typmod) {
                    return "bit(" + std::to_string(typmod) + ")";
                }
                return given ? "\"bit\"" : "bit";
            case varbit_oid:
                return with_typmod ? "bit varying(" + std::to_string(typmod) + ")" : "bit varying";
            default:
                return std::string{found->second.name} + precision();
        }
    }

    core::error_t vector_format_type(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* state = static_cast<format_type_state_t*>(ctx.state());
        if (!state->loaded) {
            load_types(*state, inputs);
        }
        const auto& oids = inputs.data[0];
        const auto& typmods = inputs.data[1];
        const auto* oid_source = oids.data<uint32_t>();
        const auto* typmod_source = typmods.data<int64_t>();
        auto* heap = static_cast<string_vector_buffer_t*>(output.auxiliary().get());
        auto* rows = output.data<std::string_view>();
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (oids.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            const bool given = !typmods.is_null(row);
            const std::string text = format_type(*state, oid_source[row], given ? typmod_source[row] : -1, given);
            auto* copy = reinterpret_cast<char*>(heap->empty_string(text.size()));
            std::copy(text.begin(), text.end(), copy);
            rows[row] = std::string_view{copy, text.size()};
            output.set_null(row, false);
        }
        return core::error_t::no_error();
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_format_type_func(std::pmr::memory_resource* resource) {
        function_doc doc{resource,
                         "The SQL name of a type",
                         "format_type(type_oid, typmod) -> text: the name PostgreSQL gives the type of pg_type.oid "
                         "type_oid with the modifier typmod (NULL: none given); ??? for an oid with no type",
                         {"type_oid", "typmod"},
                         false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      std::string{format_type_name},
                                                                      arity::fixed_num(5),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::stable);
        const complex_logical_type oid_list =
            complex_logical_type::create_list(complex_logical_type{logical_type::OID});
        const complex_logical_type name_list =
            complex_logical_type::create_list(complex_logical_type{logical_type::TEXT});
        kernel_signature_t sig(function_type_t::vector,
                               {parameter_type::exact(logical_type::OID),
                                parameter_type::exact(logical_type::BIGINT),
                                parameter_type::exact(oid_list),
                                parameter_type::exact(name_list),
                                parameter_type::exact(oid_list)},
                               {output_type::fixed(logical_type::TEXT)});
        vector_kernel k(std::move(sig), vector_format_type, init_format_type);
        [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
        assert(!added.contains_error() && "catalog kernel must fit the declared slots and arity");
        // The type lists.
        fn->set_bound_arguments(3);
        return fn;
    }

    // The catalog a reg* type names the rows of.
    enum class reg_kind : uint8_t
    {
        relation,
        type,
        schema,
        role,
        proc
    };

    // A schema and a role have no schema: their name is one part.
    constexpr bool is_unqualified_kind(reg_kind kind) { return kind == reg_kind::schema || kind == reg_kind::role; }

    // The search path rank of a name's schema: pg_catalog 0, the place's schema 1, any other schema hidden_rank.
    constexpr int32_t hidden_rank = 2;

    struct visible_name_t {
        uint32_t oid{0};
        int32_t rank{0};
    };

    // The names of one catalog the place sees, read from the bound arguments once for the statement: by oid for
    // output, by name for input.
    struct reg_names_state_t final : kernel_state {
        explicit reg_names_state_t(std::pmr::memory_resource* resource)
            : printed(resource)
            , qualified(resource)
            , visible(resource)
            , spelled(resource)
            , overloaded(resource) {}

        std::pmr::unordered_map<uint32_t, std::pmr::string> printed;
        // Keyed by schema, '\0', name.
        std::pmr::unordered_map<std::pmr::string, uint32_t> qualified;
        // An unqualified name: the object of the first schema of the search path that has one.
        std::pmr::unordered_map<std::pmr::string, visible_name_t> visible;
        // regtype: the name format_type gives each type.
        std::pmr::unordered_map<std::pmr::string, uint32_t> spelled;
        // regproc: the qualified keys and the visible names more than one function has, which name none of them.
        std::pmr::unordered_set<std::pmr::string> overloaded;
        bool loaded{false};
    };

    core::result_wrapper_t<kernel_state_ptr> init_reg_names(kernel_context& ctx, kernel_init_args) {
        return kernel_state_ptr{std::make_unique<reg_names_state_t>(ctx.exec_context().resource())};
    }

    template<typename T>
    const T* list_values(const vector_t& list, uint64_t* length) {
        const auto entry = list.data<list_entry_t>()[0];
        *length = entry.length;
        return list.entry().data<T>() + entry.offset;
    }

    std::pmr::string
    qualified_key(std::string_view schema, std::string_view name, std::pmr::memory_resource* resource) {
        std::pmr::string key{schema, resource};
        key.push_back('\0');
        key.append(name);
        return key;
    }

    // The bound arguments from `first` on: oids, names, schema names, search path ranks, array element types.
    void load_reg_names(reg_names_state_t& state, reg_kind kind, const data_chunk_t& inputs, uint64_t first = 1) {
        auto* resource = state.printed.get_allocator().resource();
        uint64_t count = 0;
        uint64_t same_count = 0;
        const auto* oids = list_values<uint32_t>(inputs.data[first], &count);
        const auto* names = list_values<std::string_view>(inputs.data[first + 1], &same_count);
        const auto* schemas = list_values<std::string_view>(inputs.data[first + 2], &same_count);
        const auto* ranks = list_values<int32_t>(inputs.data[first + 3], &same_count);
        const auto* elements = list_values<uint32_t>(inputs.data[first + 4], &same_count);
        format_type_state_t types{resource};
        if (kind == reg_kind::proc) {
            std::pmr::unordered_set<std::pmr::string> seen{resource};
            for (uint64_t at = 0; at < count; ++at) {
                auto key = qualified_key(schemas[at], names[at], resource);
                if (!seen.insert(key).second) {
                    state.overloaded.insert(std::move(key));
                }
                if (ranks[at] != hidden_rank) {
                    std::pmr::string name{names[at], resource};
                    if (!seen.insert(name).second) {
                        state.overloaded.insert(std::move(name));
                    }
                }
            }
        }
        for (uint64_t at = 0; at < count; ++at) {
            std::pmr::string printed{resource};
            // PostgreSQL 18 regprocout: a function the bare name would not find alone prints schema-qualified.
            const bool ambiguous_bare =
                kind == reg_kind::proc && state.overloaded.contains(std::pmr::string{names[at], resource});
            if (ranks[at] == hidden_rank || ambiguous_bare) {
                append_identifier(schemas[at], &printed);
                printed.push_back('.');
            }
            append_identifier(names[at], &printed);
            if (kind == reg_kind::type) {
                types.types.emplace(oids[at], named_type_t{std::move(printed), elements[at]});
            } else {
                state.printed.emplace(oids[at], std::move(printed));
            }
            state.qualified.emplace(qualified_key(schemas[at], names[at], resource), oids[at]);
            if (ranks[at] != hidden_rank) {
                const visible_name_t named{oids[at], ranks[at]};
                auto [found, added] = state.visible.emplace(std::pmr::string{names[at], resource}, named);
                if (!added && named.rank < found->second.rank) {
                    found->second = named;
                }
            }
        }
        if (kind == reg_kind::type) {
            for (const auto& type : types.types) {
                const std::string text = format_type(types, type.first, -1, false);
                state.spelled.emplace(std::pmr::string{text, resource}, type.first);
                state.printed.emplace(type.first, std::pmr::string{text, resource});
            }
        }
        state.loaded = true;
    }

    // PostgreSQL's SplitIdentifierString on '.': an unquoted part is trimmed and folded to lower case, a quoted one
    // keeps its case, "" standing for a quote. False on a malformed name.
    bool split_qualified_name(std::string_view text, std::pmr::vector<std::pmr::string>* parts) {
        auto* resource = parts->get_allocator().resource();
        const auto is_space = [](char symbol) { return std::isspace(static_cast<unsigned char>(symbol)) != 0; };
        uint64_t at = 0;
        const auto skip_spaces = [&]() {
            while (at < text.size() && is_space(text[at])) {
                ++at;
            }
        };
        skip_spaces();
        while (true) {
            std::pmr::string part{resource};
            if (at < text.size() && text[at] == '"') {
                ++at;
                while (true) {
                    if (at >= text.size()) {
                        return false;
                    }
                    if (text[at] == '"') {
                        if (at + 1 < text.size() && text[at + 1] == '"') {
                            part.push_back('"');
                            at += 2;
                            continue;
                        }
                        ++at;
                        break;
                    }
                    part.push_back(text[at++]);
                }
            } else {
                while (at < text.size() && text[at] != '.' && text[at] != '"' && !is_space(text[at])) {
                    const char symbol = text[at++];
                    part.push_back(symbol >= 'A' && symbol <= 'Z' ? static_cast<char>(symbol - 'A' + 'a') : symbol);
                }
            }
            if (part.empty()) {
                return false;
            }
            parts->push_back(std::move(part));
            skip_spaces();
            if (at == text.size()) {
                return true;
            }
            if (text[at] != '.') {
                return false;
            }
            ++at;
            skip_spaces();
        }
    }

    enum class lookup_t : uint8_t
    {
        found,
        missing,
        malformed,
        ambiguous
    };

    // A schema-qualified or search-path name of a relation, a type, a schema, a role or a function.
    lookup_t lookup_object_name(const reg_names_state_t& state,
                                reg_kind kind,
                                std::string_view text,
                                std::pmr::memory_resource* resource,
                                uint32_t* oid) {
        std::pmr::vector<std::pmr::string> parts{resource};
        if (!split_qualified_name(text, &parts) || parts.size() > 2 ||
            (is_unqualified_kind(kind) && parts.size() != 1)) {
            return lookup_t::malformed;
        }
        if (parts.size() == 2) {
            auto key = qualified_key(parts[0], parts[1], resource);
            if (state.overloaded.contains(key)) {
                return lookup_t::ambiguous;
            }
            const auto found = state.qualified.find(key);
            if (found == state.qualified.end()) {
                return lookup_t::missing;
            }
            *oid = found->second;
            return lookup_t::found;
        }
        if (state.overloaded.contains(parts[0])) {
            return lookup_t::ambiguous;
        }
        const auto found = state.visible.find(parts[0]);
        if (found == state.visible.end()) {
            return lookup_t::missing;
        }
        *oid = found->second.oid;
        return lookup_t::found;
    }

    // A type name as the grammar writes it: outside quotes, its modifier "(...)" and array bounds "[...]" set apart
    // and spaces collapsed.
    struct written_type_t {
        std::pmr::string name;
        std::pmr::string modifier;
        bool array{false};
        bool quoted{false};
    };

    bool read_written_type(std::string_view text, written_type_t* written) {
        const auto is_space = [](char symbol) { return std::isspace(static_cast<unsigned char>(symbol)) != 0; };
        bool pending_space = false;
        for (uint64_t at = 0; at < text.size(); ++at) {
            const char symbol = text[at];
            if (symbol == '"') {
                written->quoted = true;
                const auto closing = text.find('"', at + 1);
                if (closing == std::string_view::npos) {
                    return false;
                }
                if (pending_space && !written->name.empty()) {
                    written->name.push_back(' ');
                }
                pending_space = false;
                written->name.append(text.substr(at, closing - at + 1));
                at = closing;
            } else if (symbol == '(' || symbol == '[') {
                const char closer = symbol == '(' ? ')' : ']';
                const auto closing = text.find(closer, at + 1);
                if (closing == std::string_view::npos || (symbol == '(' && !written->modifier.empty())) {
                    return false;
                }
                if (symbol == '(') {
                    written->modifier.append(text.substr(at + 1, closing - at - 1));
                } else {
                    written->array = true;
                }
                pending_space = true;
                at = closing;
            } else if (is_space(symbol)) {
                pending_space = true;
            } else {
                if (written->array) {
                    return false;
                }
                if (pending_space && !written->name.empty()) {
                    written->name.push_back(' ');
                }
                pending_space = false;
                written->name.push_back(symbol);
            }
        }
        return !written->name.empty();
    }

    struct sql_type_name_t {
        std::string_view written;
        std::string_view name;
    };

    // The names a column type is written by that are not its pg_type row: the grammar's SQL names (gram.y
    // SimpleTypename) and the engine's own. Character types are all text here.
    constexpr sql_type_name_t sql_type_names[] = {
        {"int", "int4"},
        {"integer", "int4"},
        {"smallint", "int2"},
        {"bigint", "int8"},
        {"real", "float4"},
        {"float", "float8"},
        {"double precision", "float8"},
        {"decimal", "numeric"},
        {"dec", "numeric"},
        {"boolean", "bool"},
        {"char", "text"},
        {"character", "text"},
        {"nchar", "text"},
        {"national char", "text"},
        {"national character", "text"},
        {"bpchar", "text"},
        {"varchar", "text"},
        {"char varying", "text"},
        {"character varying", "text"},
        {"nchar varying", "text"},
        {"national char varying", "text"},
        {"national character varying", "text"},
        {"timestamp without time zone", "timestamp"},
        {"timestamp with time zone", "timestamptz"},
        {"time without time zone", "time"},
        {"time with time zone", "timetz"},
        {"string", "text"},
        {"blob", "bytea"},
        {"double", "float8"},
        {"tinyint", "int1"},
        {"hugeint", "int16"},
        {"utinyint", "uint1"},
        {"usmallint", "uint2"},
        {"uinteger", "uint4"},
        {"uint", "uint4"},
        {"ubigint", "uint8"},
        {"uhugeint", "uint16"},
    };

    // regtypein: a type written as the grammar reads it, an SQL name, a modifier and array bounds included.
    lookup_t lookup_type_name(const reg_names_state_t& state,
                              std::string_view text,
                              std::pmr::memory_resource* resource,
                              uint32_t* oid) {
        const auto spelled = state.spelled.find(std::pmr::string{text, resource});
        if (spelled != state.spelled.end()) {
            *oid = spelled->second;
            return lookup_t::found;
        }
        written_type_t written{std::pmr::string{resource}, std::pmr::string{resource}};
        if (!read_written_type(text, &written)) {
            return lookup_t::malformed;
        }
        std::string_view name = written.name;
        std::pmr::string folded{resource};
        if (!written.quoted) {
            folded.reserve(written.name.size());
            for (const char symbol : written.name) {
                folded.push_back(symbol >= 'A' && symbol <= 'Z' ? static_cast<char>(symbol - 'A' + 'a') : symbol);
            }
            for (const auto& sql : sql_type_names) {
                if (sql.written == folded) {
                    name = sql.name;
                    break;
                }
            }
            // float(p): a precision of at most 24 bits is real.
            if (folded == "float" && !written.modifier.empty()) {
                int32_t precision = 0;
                const auto* first = written.modifier.data();
                const auto* last = first + written.modifier.size();
                const auto parsed = std::from_chars(first, last, precision);
                if (parsed.ec == std::errc{} && parsed.ptr == last && precision >= 1 && precision <= 24) {
                    name = "float4";
                }
            }
        }
        uint32_t element = 0;
        const auto looked = lookup_object_name(state, reg_kind::type, name, resource, &element);
        if (looked != lookup_t::found || !written.array) {
            *oid = element;
            return looked;
        }
        const auto printed = state.printed.find(element);
        if (printed == state.printed.end()) {
            return lookup_t::missing;
        }
        const auto array = state.spelled.find(printed->second + "[]");
        if (array == state.spelled.end()) {
            return lookup_t::missing;
        }
        *oid = array->second;
        return lookup_t::found;
    }

    // The oid `text` names (regclassin / regtypein / regnamespacein): digits are an oid as they are, "-" is none.
    lookup_t lookup_reg_name(const reg_names_state_t& state,
                             reg_kind kind,
                             std::string_view text,
                             std::pmr::memory_resource* resource,
                             uint32_t* oid) {
        if (text == "-") {
            *oid = 0;
            return lookup_t::found;
        }
        if (!text.empty() &&
            std::all_of(text.begin(), text.end(), [](char symbol) { return symbol >= '0' && symbol <= '9'; })) {
            const auto parsed = std::from_chars(text.data(), text.data() + text.size(), *oid);
            return parsed.ec == std::errc{} ? lookup_t::found : lookup_t::malformed;
        }
        if (kind == reg_kind::type) {
            return lookup_type_name(state, text, resource, oid);
        }
        return lookup_object_name(state, kind, text, resource, oid);
    }

    core::error_t
    refuse_reg_name(reg_kind kind, lookup_t looked, std::string_view text, std::pmr::memory_resource* resource) {
        if (looked == lookup_t::malformed) {
            return core::error_t{core::error_code_t::invalid_parameter,
                                 std::pmr::string{"invalid name syntax: \"", resource} +
                                     std::pmr::string{text, resource} + "\""};
        }
        if (looked == lookup_t::ambiguous) {
            return core::error_t{core::error_code_t::ambiguous_function,
                                 std::pmr::string{"more than one function named \"", resource} +
                                     std::pmr::string{text, resource} + "\""};
        }
        switch (kind) {
            case reg_kind::role:
                return core::error_t{core::error_code_t::undefined_object,
                                     std::pmr::string{"role \"", resource} + std::pmr::string{text, resource} +
                                         "\" does not exist"};
            case reg_kind::proc:
                return core::error_t{core::error_code_t::unrecognized_function,
                                     std::pmr::string{"function \"", resource} + std::pmr::string{text, resource} +
                                         "\" does not exist"};
            case reg_kind::relation:
                return core::error_t{core::error_code_t::table_not_exists,
                                     std::pmr::string{"relation \"", resource} + std::pmr::string{text, resource} +
                                         "\" does not exist"};
            case reg_kind::type:
                return core::error_t{core::error_code_t::undefined_object,
                                     std::pmr::string{"type \"", resource} + std::pmr::string{text, resource} +
                                         "\" does not exist"};
            case reg_kind::schema:
                break;
        }
        return core::error_t{core::error_code_t::schema_not_exists,
                             std::pmr::string{"schema \"", resource} + std::pmr::string{text, resource} +
                                 "\" does not exist"};
    }

    // regclassin and its kin refuse a name that names nothing; to_regclass and its kin answer NULL for it.
    template<reg_kind Kind, bool Soft>
    core::error_t vector_reg_in(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* state = static_cast<reg_names_state_t*>(ctx.state());
        if (!state->loaded) {
            load_reg_names(*state, Kind, inputs);
        }
        auto* resource = ctx.exec_context().resource();
        const auto& texts = inputs.data[0];
        const auto* source = texts.data<std::string_view>();
        auto* rows = output.data<uint32_t>();
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (texts.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            uint32_t oid = 0;
            const auto looked = lookup_reg_name(*state, Kind, source[row], resource, &oid);
            if (looked == lookup_t::found) {
                rows[row] = oid;
                output.set_null(row, false);
            } else if (Soft) {
                output.set_null(row, true);
            } else {
                return refuse_reg_name(Kind, looked, source[row], resource);
            }
        }
        return core::error_t::no_error();
    }

    // An oid the place sees prints as its name, schema-qualified when the search path would not find it; any other
    // as its digits, none as "-".
    template<reg_kind Kind>
    core::error_t vector_reg_out(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* state = static_cast<reg_names_state_t*>(ctx.state());
        if (!state->loaded) {
            load_reg_names(*state, Kind, inputs);
        }
        const auto* source = inputs.data[0].data<uint32_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto oid = source[row];
            const auto found = state->printed.find(oid);
            if (found != state->printed.end()) {
                output.set_value(row, std::string_view{found->second});
            } else if (oid == 0) {
                output.set_value(row, std::string_view{"-"});
            } else {
                const auto digits = std::to_string(oid);
                output.set_value(row, std::string_view{digits});
            }
        });
    }

    // regprocedure's arguments: the value, the function lists, each function's argument count and the argument types
    // of all in a row, then the type lists.
    constexpr uint64_t regprocedure_counts = 6;
    constexpr uint64_t regprocedure_arguments = 7;
    constexpr uint64_t regprocedure_types = 8;
    constexpr uint64_t regprocedure_arity = 13;

    // The functions the place sees by name and argument types, read from the bound arguments once for the statement.
    struct regprocedure_state_t final : kernel_state {
        explicit regprocedure_state_t(std::pmr::memory_resource* resource)
            : types(resource)
            , printed(resource)
            , qualified(resource)
            , visible(resource) {}

        reg_names_state_t types;
        std::pmr::unordered_map<uint32_t, std::pmr::string> printed;
        // Keyed by schema, '\0', name, then the argument types' oids (signature_key).
        std::pmr::unordered_map<std::pmr::string, uint32_t> qualified;
        // Keyed by name, then the argument types' oids: the function of the first schema of the search path that has
        // one.
        std::pmr::unordered_map<std::pmr::string, visible_name_t> visible;
        bool loaded{false};
    };

    core::result_wrapper_t<kernel_state_ptr> init_regprocedure(kernel_context& ctx, kernel_init_args) {
        return kernel_state_ptr{std::make_unique<regprocedure_state_t>(ctx.exec_context().resource())};
    }

    void append_signature(std::span<const uint32_t> arguments, std::pmr::string* key) {
        key->push_back('\0');
        key->append(reinterpret_cast<const char*>(arguments.data()), arguments.size() * sizeof(uint32_t));
    }

    void load_regprocedure(regprocedure_state_t& state, const data_chunk_t& inputs) {
        load_reg_names(state.types, reg_kind::type, inputs, regprocedure_types);
        auto* resource = state.printed.get_allocator().resource();
        uint64_t count = 0;
        uint64_t same_count = 0;
        uint64_t argument_count = 0;
        const auto* oids = list_values<uint32_t>(inputs.data[1], &count);
        const auto* names = list_values<std::string_view>(inputs.data[2], &same_count);
        const auto* schemas = list_values<std::string_view>(inputs.data[3], &same_count);
        const auto* ranks = list_values<int32_t>(inputs.data[4], &same_count);
        const auto* counts = list_values<int32_t>(inputs.data[regprocedure_counts], &same_count);
        const auto* arguments = list_values<uint32_t>(inputs.data[regprocedure_arguments], &argument_count);
        const auto arguments_of = [&](uint64_t at, uint64_t offset) {
            return std::span<const uint32_t>{arguments + offset, static_cast<uint64_t>(counts[at])};
        };
        uint64_t offset = 0;
        for (uint64_t at = 0; at < count; ++at) {
            const auto signature = arguments_of(at, offset);
            offset += signature.size();
            auto key = qualified_key(schemas[at], names[at], resource);
            append_signature(signature, &key);
            state.qualified.emplace(std::move(key), oids[at]);
            if (ranks[at] != hidden_rank) {
                std::pmr::string visible{names[at], resource};
                append_signature(signature, &visible);
                const visible_name_t named{oids[at], ranks[at]};
                auto [found, added] = state.visible.emplace(std::move(visible), named);
                if (!added && named.rank < found->second.rank) {
                    found->second = named;
                }
            }
        }
        // PostgreSQL 18 format_procedure: the name schema-qualified when the search path would find another function
        // of these argument types first, then the argument types as format_type names them.
        offset = 0;
        for (uint64_t at = 0; at < count; ++at) {
            const auto signature = arguments_of(at, offset);
            offset += signature.size();
            std::pmr::string visible{names[at], resource};
            append_signature(signature, &visible);
            const auto found = state.visible.find(visible);
            std::pmr::string printed{resource};
            if (found == state.visible.end() || found->second.oid != oids[at]) {
                append_identifier(schemas[at], &printed);
                printed.push_back('.');
            }
            append_identifier(names[at], &printed);
            printed.push_back('(');
            for (uint64_t position = 0; position < signature.size(); ++position) {
                if (position != 0) {
                    printed.append(",");
                }
                const auto type = state.types.printed.find(signature[position]);
                if (type != state.types.printed.end()) {
                    printed.append(type->second);
                } else {
                    printed.append(std::to_string(signature[position]));
                }
            }
            printed.push_back(')');
            state.printed.emplace(oids[at], std::move(printed));
        }
        state.loaded = true;
    }

    // The argument types between a function name's parentheses: split at the commas outside double quotes and nested
    // parentheses, none for blank text. False on a malformed list.
    bool split_argument_types(std::string_view text, std::pmr::vector<std::string_view>* parts) {
        const auto trimmed = [](std::string_view part) {
            while (!part.empty() && std::isspace(static_cast<unsigned char>(part.front())) != 0) {
                part.remove_prefix(1);
            }
            while (!part.empty() && std::isspace(static_cast<unsigned char>(part.back())) != 0) {
                part.remove_suffix(1);
            }
            return part;
        };
        if (trimmed(text).empty()) {
            return true;
        }
        bool quoted = false;
        int32_t depth = 0;
        uint64_t start = 0;
        for (uint64_t at = 0; at <= text.size(); ++at) {
            if (at < text.size()) {
                const char symbol = text[at];
                if (symbol == '"') {
                    quoted = !quoted;
                }
                if (quoted) {
                    continue;
                }
                if (symbol == '(') {
                    ++depth;
                } else if (symbol == ')') {
                    --depth;
                }
                if (symbol != ',' || depth != 0) {
                    continue;
                }
            }
            const auto part = trimmed(text.substr(start, at - start));
            if (part.empty()) {
                return false;
            }
            parts->push_back(part);
            start = at + 1;
        }
        return !quoted && depth == 0;
    }

    // PostgreSQL 18 parseNameAndArgTypes: a function name, then its argument types in parentheses, which find the one
    // function of that name and those argument types. Digits are an oid as they are, "-" is none. A type the
    // arguments name that no type is is `missing_type`.
    lookup_t lookup_regprocedure(const regprocedure_state_t& state,
                                 std::string_view text,
                                 std::pmr::memory_resource* resource,
                                 uint32_t* oid,
                                 std::string_view* missing_type) {
        if (text == "-") {
            *oid = 0;
            return lookup_t::found;
        }
        if (!text.empty() &&
            std::all_of(text.begin(), text.end(), [](char symbol) { return symbol >= '0' && symbol <= '9'; })) {
            const auto parsed = std::from_chars(text.data(), text.data() + text.size(), *oid);
            return parsed.ec == std::errc{} ? lookup_t::found : lookup_t::malformed;
        }
        uint64_t open = 0;
        bool quoted = false;
        while (open < text.size() && (quoted || text[open] != '(')) {
            quoted = text[open] == '"' ? !quoted : quoted;
            ++open;
        }
        auto rest = text.substr(std::min<uint64_t>(open + 1, text.size()));
        while (!rest.empty() && std::isspace(static_cast<unsigned char>(rest.back())) != 0) {
            rest.remove_suffix(1);
        }
        if (open == text.size() || rest.empty() || rest.back() != ')') {
            return lookup_t::malformed;
        }
        rest.remove_suffix(1);
        std::pmr::vector<std::pmr::string> parts{resource};
        std::pmr::vector<std::string_view> written{resource};
        if (!split_qualified_name(text.substr(0, open), &parts) || parts.size() > 2 ||
            !split_argument_types(rest, &written)) {
            return lookup_t::malformed;
        }
        std::pmr::vector<uint32_t> signature{resource};
        signature.reserve(written.size());
        for (const auto type : written) {
            uint32_t type_oid = 0;
            const auto looked = lookup_type_name(state.types, type, resource, &type_oid);
            if (looked == lookup_t::missing) {
                *missing_type = type;
            }
            if (looked != lookup_t::found) {
                return looked;
            }
            signature.push_back(type_oid);
        }
        if (parts.size() == 2) {
            auto key = qualified_key(parts[0], parts[1], resource);
            append_signature(signature, &key);
            const auto found = state.qualified.find(key);
            if (found == state.qualified.end()) {
                return lookup_t::missing;
            }
            *oid = found->second;
            return lookup_t::found;
        }
        std::pmr::string key{parts[0], resource};
        append_signature(signature, &key);
        const auto found = state.visible.find(key);
        if (found == state.visible.end()) {
            return lookup_t::missing;
        }
        *oid = found->second.oid;
        return lookup_t::found;
    }

    // regprocedurein refuses text that names no function; to_regprocedure answers NULL for it.
    template<bool Soft>
    core::error_t vector_regprocedure_in(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* state = static_cast<regprocedure_state_t*>(ctx.state());
        if (!state->loaded) {
            load_regprocedure(*state, inputs);
        }
        auto* resource = ctx.exec_context().resource();
        const auto& texts = inputs.data[0];
        const auto* source = texts.data<std::string_view>();
        auto* rows = output.data<uint32_t>();
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (texts.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            uint32_t oid = 0;
            std::string_view missing_type;
            const auto looked = lookup_regprocedure(*state, source[row], resource, &oid, &missing_type);
            if (looked == lookup_t::found) {
                rows[row] = oid;
                output.set_null(row, false);
            } else if (Soft) {
                output.set_null(row, true);
            } else if (!missing_type.empty()) {
                return refuse_reg_name(reg_kind::type, looked, missing_type, resource);
            } else {
                return refuse_reg_name(reg_kind::proc, looked, source[row], resource);
            }
        }
        return core::error_t::no_error();
    }

    core::error_t vector_regprocedure_out(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* state = static_cast<regprocedure_state_t*>(ctx.state());
        if (!state->loaded) {
            load_regprocedure(*state, inputs);
        }
        const auto* source = inputs.data[0].data<uint32_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto oid = source[row];
            const auto found = state->printed.find(oid);
            if (found != state->printed.end()) {
                output.set_value(row, std::string_view{found->second});
            } else if (oid == 0) {
                output.set_value(row, std::string_view{"-"});
            } else {
                const auto digits = std::to_string(oid);
                output.set_value(row, std::string_view{digits});
            }
        });
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_regprocedure_func(std::pmr::memory_resource* resource,
                                                                              std::string_view name,
                                                                              std::string_view description,
                                                                              logical_type input,
                                                                              logical_type output,
                                                                              vector_exec_fn kernel) {
        function_doc doc{resource, description, description, {"value"}, false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      std::string{name},
                                                                      arity::fixed_num(regprocedure_arity),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::stable);
        const complex_logical_type oid_list =
            complex_logical_type::create_list(complex_logical_type{logical_type::OID});
        const complex_logical_type name_list =
            complex_logical_type::create_list(complex_logical_type{logical_type::TEXT});
        const complex_logical_type rank_list =
            complex_logical_type::create_list(complex_logical_type{logical_type::INTEGER});
        kernel_signature_t sig(function_type_t::vector,
                               {parameter_type::exact(input),
                                parameter_type::exact(oid_list),
                                parameter_type::exact(name_list),
                                parameter_type::exact(name_list),
                                parameter_type::exact(rank_list),
                                parameter_type::exact(oid_list),
                                parameter_type::exact(rank_list),
                                parameter_type::exact(oid_list),
                                parameter_type::exact(oid_list),
                                parameter_type::exact(name_list),
                                parameter_type::exact(name_list),
                                parameter_type::exact(rank_list),
                                parameter_type::exact(oid_list)},
                               {output_type::fixed(output)});
        vector_kernel k(std::move(sig), kernel, init_regprocedure);
        [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
        assert(!added.contains_error() && "catalog kernel must fit the declared slots and arity");
        fn->set_bound_arguments(regprocedure_arity - 1);
        return fn;
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_reg_func(std::pmr::memory_resource* resource,
                                                                     std::string_view name,
                                                                     std::string_view description,
                                                                     logical_type input,
                                                                     logical_type output,
                                                                     vector_exec_fn kernel) {
        function_doc doc{resource, description, description, {"value"}, false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      std::string{name},
                                                                      arity::fixed_num(6),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::stable);
        const complex_logical_type oid_list =
            complex_logical_type::create_list(complex_logical_type{logical_type::OID});
        const complex_logical_type name_list =
            complex_logical_type::create_list(complex_logical_type{logical_type::TEXT});
        const complex_logical_type rank_list =
            complex_logical_type::create_list(complex_logical_type{logical_type::INTEGER});
        kernel_signature_t sig(function_type_t::vector,
                               {parameter_type::exact(input),
                                parameter_type::exact(oid_list),
                                parameter_type::exact(name_list),
                                parameter_type::exact(name_list),
                                parameter_type::exact(rank_list),
                                parameter_type::exact(oid_list)},
                               {output_type::fixed(output)});
        vector_kernel k(std::move(sig), kernel, init_reg_names);
        [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
        assert(!added.contains_error() && "catalog kernel must fit the declared slots and arity");
        // The name lists.
        fn->set_bound_arguments(5);
        return fn;
    }

    // pg_typeof(value, type): the type of its argument, which validation finds and the executor binds as `type`.
    core::error_t vector_pg_typeof(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto type_oid = inputs.data[1].data<uint32_t>()[0];
        auto* rows = output.data<uint32_t>();
        for (uint64_t row = 0; row < inputs.size(); row++) {
            rows[row] = type_oid;
            output.set_null(row, false);
        }
        return core::error_t::no_error();
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_pg_typeof_func(std::pmr::memory_resource* resource) {
        constexpr std::string_view description = "pg_typeof(any) -> regtype: the type of the value";
        function_doc doc{resource, description, description, {"value"}, false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      std::string{pg_typeof_name},
                                                                      arity::fixed_num(2),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::stable);
        kernel_signature_t sig(
            function_type_t::vector,
            {parameter_type::variable(0), parameter_type::exact(complex_logical_type{logical_type::REGTYPE})},
            {output_type::fixed(complex_logical_type{logical_type::REGTYPE})});
        vector_kernel k(std::move(sig), vector_pg_typeof);
        [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
        assert(!added.contains_error() && "catalog kernel must fit the declared slots and arity");
        // The argument's type.
        fn->set_bound_arguments(1);
        return fn;
    }

} // namespace

namespace components::compute {

    // WARNING: the uid must mirror DEFAULT_FUNCTIONS entry 29 in function.hpp — a uid is the registration order.
    void register_catalog_functions(function_registry_t& r) { r.add_builtin(make_format_type_func(r.resource())); }

    // WARNING: uids must mirror the DEFAULT_FUNCTIONS entries regclassin (216) .. to_regprocedure (234);
    // this stage runs last, after register_pg_compat_functions.
    void register_reg_type_functions(function_registry_t& r) {
        const auto add = [&r](std::string_view name,
                              std::string_view description,
                              logical_type input,
                              logical_type output,
                              vector_exec_fn kernel) {
            r.add_builtin(make_reg_func(r.resource(), name, description, input, output, kernel));
        };
        constexpr auto text = logical_type::TEXT;
        add(regclassin_name,
            "regclassin(text) -> regclass: the relation the name finds",
            text,
            logical_type::REGCLASS,
            vector_reg_in<reg_kind::relation, false>);
        add(regclassout_name,
            "regclassout(regclass) -> text: the relation's name",
            logical_type::REGCLASS,
            text,
            vector_reg_out<reg_kind::relation>);
        add(regtypein_name,
            "regtypein(text) -> regtype: the type the name finds",
            text,
            logical_type::REGTYPE,
            vector_reg_in<reg_kind::type, false>);
        add(regtypeout_name,
            "regtypeout(regtype) -> text: the type's name",
            logical_type::REGTYPE,
            text,
            vector_reg_out<reg_kind::type>);
        add(regnamespacein_name,
            "regnamespacein(text) -> regnamespace: the schema the name finds",
            text,
            logical_type::REGNAMESPACE,
            vector_reg_in<reg_kind::schema, false>);
        add(regnamespaceout_name,
            "regnamespaceout(regnamespace) -> text: the schema's name",
            logical_type::REGNAMESPACE,
            text,
            vector_reg_out<reg_kind::schema>);
        add(to_regclass_name,
            "to_regclass(text) -> regclass: the relation the name finds, NULL for none",
            text,
            logical_type::REGCLASS,
            vector_reg_in<reg_kind::relation, true>);
        add(to_regtype_name,
            "to_regtype(text) -> regtype: the type the name finds, NULL for none",
            text,
            logical_type::REGTYPE,
            vector_reg_in<reg_kind::type, true>);
        add(to_regnamespace_name,
            "to_regnamespace(text) -> regnamespace: the schema the name finds, NULL for none",
            text,
            logical_type::REGNAMESPACE,
            vector_reg_in<reg_kind::schema, true>);
        r.add_builtin(make_pg_typeof_func(r.resource()));
        add(regrolein_name,
            "regrolein(text) -> regrole: the role the name finds",
            text,
            logical_type::REGROLE,
            vector_reg_in<reg_kind::role, false>);
        add(regroleout_name,
            "regroleout(regrole) -> text: the role's name",
            logical_type::REGROLE,
            text,
            vector_reg_out<reg_kind::role>);
        add(to_regrole_name,
            "to_regrole(text) -> regrole: the role the name finds, NULL for none",
            text,
            logical_type::REGROLE,
            vector_reg_in<reg_kind::role, true>);
        add(regprocin_name,
            "regprocin(text) -> regproc: the one function the name finds",
            text,
            logical_type::REGPROC,
            vector_reg_in<reg_kind::proc, false>);
        add(regprocout_name,
            "regprocout(regproc) -> text: the function's name",
            logical_type::REGPROC,
            text,
            vector_reg_out<reg_kind::proc>);
        add(to_regproc_name,
            "to_regproc(text) -> regproc: the one function the name finds, NULL for none or several",
            text,
            logical_type::REGPROC,
            vector_reg_in<reg_kind::proc, true>);
        const auto add_regprocedure = [&r](std::string_view name,
                                           std::string_view description,
                                           logical_type input,
                                           logical_type output,
                                           vector_exec_fn kernel) {
            r.add_builtin(make_regprocedure_func(r.resource(), name, description, input, output, kernel));
        };
        add_regprocedure(regprocedurein_name,
                         "regprocedurein(text) -> regprocedure: the function of the name and argument types",
                         text,
                         logical_type::REGPROCEDURE,
                         vector_regprocedure_in<false>);
        add_regprocedure(regprocedureout_name,
                         "regprocedureout(regprocedure) -> text: the function's name and argument types",
                         logical_type::REGPROCEDURE,
                         text,
                         vector_regprocedure_out);
        add_regprocedure(to_regprocedure_name,
                         "to_regprocedure(text) -> regprocedure: the function of the name and argument types, NULL "
                         "for none",
                         text,
                         logical_type::REGPROCEDURE,
                         vector_regprocedure_in<true>);
    }

} // namespace components::compute
namespace {

    // The bound definitions, read from the arguments once for the statement: an oid's text, and an index's key
    // column names as a run of `columns`.
    struct definition_t {
        std::pmr::string text;
        uint64_t first_column{0};
        uint64_t column_count{0};
    };

    struct definitions_state_t final : kernel_state {
        explicit definitions_state_t(std::pmr::memory_resource* resource)
            : definitions(resource)
            , columns(resource) {}

        std::pmr::unordered_map<uint32_t, definition_t> definitions;
        std::pmr::vector<std::pmr::string> columns;
        bool loaded{false};
    };

    core::result_wrapper_t<kernel_state_ptr> init_definitions(kernel_context& ctx, kernel_init_args) {
        return kernel_state_ptr{std::make_unique<definitions_state_t>(ctx.exec_context().resource())};
    }

    // `oids` and `texts` are lists of one entry each; `counts` and `names`, when given, the key column count of each
    // oid and the column names of all in a row.
    void load_definitions(definitions_state_t& state,
                          const vector_t& oids,
                          const vector_t& texts,
                          const vector_t* counts,
                          const vector_t* names) {
        auto* resource = state.definitions.get_allocator().resource();
        const auto oid_entry = oids.data<list_entry_t>()[0];
        const auto text_start = texts.data<list_entry_t>()[0].offset;
        const auto* oid_values = oids.entry().data<uint32_t>();
        const auto* text_values = texts.entry().data<std::string_view>();
        if (names != nullptr) {
            const auto name_entry = names->data<list_entry_t>()[0];
            const auto* name_values = names->entry().data<std::string_view>();
            state.columns.reserve(name_entry.length);
            for (uint64_t at = 0; at < name_entry.length; ++at) {
                state.columns.emplace_back(name_values[name_entry.offset + at]);
            }
        }
        uint64_t first_column = 0;
        for (uint64_t at = 0; at < oid_entry.length; ++at) {
            definition_t definition{std::pmr::string{text_values[text_start + at], resource}, first_column, 0};
            if (counts != nullptr) {
                const auto count_start = counts->data<list_entry_t>()[0].offset;
                definition.column_count = static_cast<uint64_t>(counts->entry().data<int32_t>()[count_start + at]);
                first_column += definition.column_count;
            }
            state.definitions.emplace(oid_values[oid_entry.offset + at], std::move(definition));
        }
        state.loaded = true;
    }

    void set_text(vector_t& output, uint64_t row, std::string_view text) {
        auto* heap = static_cast<string_vector_buffer_t*>(output.auxiliary().get());
        auto* copy = reinterpret_cast<char*>(heap->empty_string(text.size()));
        std::copy(text.begin(), text.end(), copy);
        output.data<std::string_view>()[row] = std::string_view{copy, text.size()};
        output.set_null(row, false);
    }

    // pg_get_constraintdef(oid, pretty, oids, texts) and pg_get_viewdef(oid, pretty, oids, texts): NULL for an oid
    // with no such object, as PostgreSQL answers. `pretty` changes nothing: a CHECK and a view's query print as
    // written either way.
    core::error_t vector_definition_of_oid(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* state = static_cast<definitions_state_t*>(ctx.state());
        if (!state->loaded) {
            load_definitions(*state, inputs.data[2], inputs.data[3], nullptr, nullptr);
        }
        const auto* oid_source = inputs.data[0].data<uint32_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto found = state->definitions.find(oid_source[row]);
            if (found == state->definitions.end()) {
                output.set_null(row, true);
                return;
            }
            set_text(output, row, found->second.text);
        });
    }

    // pg_get_indexdef(oid, column, pretty, oids, texts, column counts, column names): column 0 is the whole
    // definition, column k the name of the k-th key column, and a column past the last the empty text. NULL for an oid
    // with no index.
    core::error_t vector_pg_get_indexdef(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* state = static_cast<definitions_state_t*>(ctx.state());
        if (!state->loaded) {
            load_definitions(*state, inputs.data[3], inputs.data[4], &inputs.data[5], &inputs.data[6]);
        }
        const auto* oid_source = inputs.data[0].data<uint32_t>();
        const auto* column_source = inputs.data[1].data<int64_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto found = state->definitions.find(oid_source[row]);
            if (found == state->definitions.end()) {
                output.set_null(row, true);
                return;
            }
            const auto column = column_source[row];
            if (column == 0) {
                set_text(output, row, found->second.text);
                return;
            }
            if (column < 0 || static_cast<uint64_t>(column) > found->second.column_count) {
                set_text(output, row, std::string_view{});
                return;
            }
            set_text(output, row, state->columns[found->second.first_column + static_cast<uint64_t>(column) - 1]);
        });
    }

    core::pmr::polymorphic_unique_ptr<vector_function>
    make_definition_func(std::pmr::memory_resource* resource,
                         std::string_view name,
                         std::string_view description,
                         std::initializer_list<parameter_type> written,
                         std::initializer_list<parameter_type> bound,
                         vector_exec_fn kernel) {
        function_doc doc{resource, "The SQL text that defines a catalog object", std::string{description}, {}, false};
        std::pmr::vector<parameter_type> inputs(written, resource);
        inputs.insert(inputs.end(), bound.begin(), bound.end());
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      std::string{name},
                                                                      arity::fixed_num(inputs.size()),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::stable);
        kernel_signature_t sig(function_type_t::vector, std::move(inputs), {output_type::fixed(logical_type::TEXT)});
        vector_kernel k(std::move(sig), kernel, init_definitions);
        [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
        assert(!added.contains_error() && "definition kernel must fit the declared slots and arity");
        fn->set_bound_arguments(bound.size());
        return fn;
    }

} // namespace

namespace components::compute {

    // WARNING: uids must mirror the DEFAULT_FUNCTIONS entries pg_get_constraintdef (235) .. pg_get_viewdef (237);
    // this stage runs last, after register_reg_type_functions.
    void register_definition_functions(function_registry_t& r) {
        const complex_logical_type oid_list =
            complex_logical_type::create_list(complex_logical_type{logical_type::OID});
        const complex_logical_type text_list =
            complex_logical_type::create_list(complex_logical_type{logical_type::TEXT});
        const complex_logical_type count_list =
            complex_logical_type::create_list(complex_logical_type{logical_type::INTEGER});
        r.add_builtin(make_definition_func(
            r.resource(),
            pg_get_constraintdef_name,
            "pg_get_constraintdef(constraint_oid, pretty) -> text: the constraint as ALTER TABLE ADD CONSTRAINT "
            "writes it; NULL for an oid with no constraint",
            {parameter_type::exact(logical_type::OID), parameter_type::exact(logical_type::BOOLEAN)},
            {parameter_type::exact(oid_list), parameter_type::exact(text_list)},
            vector_definition_of_oid));
        r.add_builtin(make_definition_func(
            r.resource(),
            pg_get_indexdef_name,
            "pg_get_indexdef(index_oid, column, pretty) -> text: the CREATE INDEX command of the index (column 0), "
            "or the name of its key column number column; NULL for an oid with no index",
            {parameter_type::exact(logical_type::OID),
             parameter_type::exact(logical_type::BIGINT),
             parameter_type::exact(logical_type::BOOLEAN)},
            {parameter_type::exact(oid_list),
             parameter_type::exact(text_list),
             parameter_type::exact(count_list),
             parameter_type::exact(text_list)},
            vector_pg_get_indexdef));
        r.add_builtin(make_definition_func(
            r.resource(),
            pg_get_viewdef_name,
            "pg_get_viewdef(view_oid, pretty) -> text: the query of the view or materialized view as it was written; "
            "NULL for an oid with no view",
            {parameter_type::exact(logical_type::OID), parameter_type::exact(logical_type::BOOLEAN)},
            {parameter_type::exact(oid_list), parameter_type::exact(text_list)},
            vector_definition_of_oid));
    }

    namespace {
        // The transaction's id, which the executor binds as the one argument.
        core::error_t vector_transaction_id(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
            const auto* ids = inputs.data.front().data<int64_t>();
            std::copy_n(ids, inputs.size(), output.data<int64_t>());
            return core::error_t::no_error();
        }

        core::pmr::polymorphic_unique_ptr<vector_function> make_transaction_id_func(std::pmr::memory_resource* resource,
                                                                                    std::string_view name) {
            function_doc doc{resource,
                             "The id of the current transaction",
                             std::string{name} + "() -> bigint: the id of the transaction the statement runs in",
                             {},
                             false};
            auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                          std::string{name},
                                                                          arity::unary(),
                                                                          doc,
                                                                          /*available_kernel_slots=*/size_t{1},
                                                                          volatility_t::stable);
            kernel_signature_t sig(function_type_t::vector,
                                   {parameter_type::exact(logical_type::BIGINT)},
                                   {output_type::fixed(logical_type::BIGINT)});
            vector_kernel k(std::move(sig), vector_transaction_id);
            [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
            assert(!added.contains_error() && "transaction kernel must fit the declared slots and arity");
            fn->set_bound_arguments(1);
            return fn;
        }

        // The bound answers of one function, read from its arguments once for the statement.
        struct usage_state_t final : kernel_state {
            explicit usage_state_t(std::pmr::memory_resource* resource)
                : values(resource) {}

            std::pmr::unordered_map<uint32_t, int64_t> values;
            bool loaded{false};
        };

        core::result_wrapper_t<kernel_state_ptr> init_usage(kernel_context& ctx, kernel_init_args) {
            return kernel_state_ptr{std::make_unique<usage_state_t>(ctx.exec_context().resource())};
        }

        // (relation, oids, values): the value bound for the relation. A relation with none is NULL for a size, as
        // PostgreSQL answers an oid with no relation, and 0 for a row count, as it answers one with no statistics.
        template<bool zero_when_missing>
        core::error_t vector_usage_of(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
            auto* state = static_cast<usage_state_t*>(ctx.state());
            if (!state->loaded) {
                const auto oid_entry = inputs.data[1].data<list_entry_t>()[0];
                const auto value_start = inputs.data[2].data<list_entry_t>()[0].offset;
                const auto* oid_values = inputs.data[1].entry().data<uint32_t>();
                const auto* values = inputs.data[2].entry().data<int64_t>();
                state->values.reserve(oid_entry.length);
                for (uint64_t at = 0; at < oid_entry.length; ++at) {
                    state->values.emplace(oid_values[oid_entry.offset + at], values[value_start + at]);
                }
                state->loaded = true;
            }
            const auto* oid_source = inputs.data[0].data<uint32_t>();
            auto* destination = output.data<int64_t>();
            return for_each_strict(inputs, output, [&](uint64_t row) {
                const auto found = state->values.find(oid_source[row]);
                if (found != state->values.end()) {
                    destination[row] = found->second;
                } else if constexpr (zero_when_missing) {
                    destination[row] = 0;
                } else {
                    output.set_null(row, true);
                }
            });
        }

        core::pmr::polymorphic_unique_ptr<vector_function> make_usage_func(std::pmr::memory_resource* resource,
                                                                           std::string_view name,
                                                                           std::string_view description,
                                                                           vector_exec_fn kernel) {
            function_doc doc{resource, "The engine's state of a relation", std::string{description}, {}, false};
            auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                          std::string{name},
                                                                          arity::fixed_num(3),
                                                                          doc,
                                                                          /*available_kernel_slots=*/size_t{1},
                                                                          volatility_t::stable);
            kernel_signature_t sig(
                function_type_t::vector,
                {parameter_type::exact(logical_type::OID),
                 parameter_type::exact(complex_logical_type::create_list(complex_logical_type{logical_type::OID})),
                 parameter_type::exact(complex_logical_type::create_list(complex_logical_type{logical_type::BIGINT}))},
                {output_type::fixed(logical_type::BIGINT)});
            vector_kernel k(std::move(sig), kernel, init_usage);
            [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
            assert(!added.contains_error() && "usage kernel must fit the declared slots and arity");
            fn->set_bound_arguments(2);
            return fn;
        }

        // PostgreSQL 18's pg_size_pretty: bytes below 10240, then each unit while the value stays below 20480 of it,
        // halves rounded away from zero.
        struct size_unit_t {
            std::string_view name;
            uint64_t limit;
            bool round;
            uint8_t bits;
        };

        constexpr size_unit_t size_units[] = {{"bytes", 10 * 1024, false, 0},
                                              {"kB", 20 * 1024 - 1, true, 10},
                                              {"MB", 20 * 1024 - 1, true, 20},
                                              {"GB", 20 * 1024 - 1, true, 30},
                                              {"TB", 20 * 1024 - 1, true, 40},
                                              {"PB", 20 * 1024 - 1, true, 50}};

        core::error_t vector_size_pretty(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
            const auto* sizes = inputs.data[0].data<int64_t>();
            constexpr auto unit_count = std::size(size_units);
            return for_each_strict(inputs, output, [&](uint64_t row) {
                int64_t size = sizes[row];
                for (std::size_t unit = 0; unit < unit_count; ++unit) {
                    const auto& current = size_units[unit];
                    const uint64_t magnitude =
                        size < 0 ? uint64_t{0} - static_cast<uint64_t>(size) : static_cast<uint64_t>(size);
                    if (unit + 1 == unit_count || magnitude < current.limit) {
                        if (current.round) {
                            size = (size + (size < 0 ? -1 : 1)) / 2;
                        }
                        std::string text = std::to_string(size);
                        text += ' ';
                        text += current.name;
                        set_text(output, row, text);
                        return;
                    }
                    const auto& next = size_units[unit + 1];
                    const int shift = next.bits - current.bits - (next.round ? 1 : 0) + (current.round ? 1 : 0);
                    size /= int64_t{1} << shift;
                }
            });
        }
    } // namespace

    // WARNING: uids must mirror the DEFAULT_FUNCTIONS entries pg_current_xact_id (238) .. pg_stat_get_dead_tuples
    // (246); this stage runs last, after register_definition_functions.
    void register_engine_state_functions(function_registry_t& r) {
        auto* resource = r.resource();
        r.add_builtin(make_transaction_id_func(resource, pg_current_xact_id_name));
        r.add_builtin(make_transaction_id_func(resource, txid_current_name));
        r.add_builtin(make_usage_func(resource,
                                      pg_relation_size_name,
                                      "pg_relation_size(oid) -> bigint: the bytes of the relation's own file",
                                      vector_usage_of<false>));
        r.add_builtin(make_usage_func(resource,
                                      pg_table_size_name,
                                      "pg_table_size(oid) -> bigint: the bytes of the relation without its "
                                      "indexes",
                                      vector_usage_of<false>));
        r.add_builtin(make_usage_func(resource,
                                      pg_indexes_size_name,
                                      "pg_indexes_size(oid) -> bigint: the bytes of the table's indexes",
                                      vector_usage_of<false>));
        r.add_builtin(make_usage_func(resource,
                                      pg_total_relation_size_name,
                                      "pg_total_relation_size(oid) -> bigint: the bytes of the table and its "
                                      "indexes",
                                      vector_usage_of<false>));
        {
            function_doc doc{resource,
                             "A size in bytes as a person reads it",
                             "pg_size_pretty(bigint) -> text: the size in bytes, kB, MB, GB, TB or PB",
                             {"size"},
                             false};
            auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                          std::string{pg_size_pretty_name},
                                                                          arity::unary(),
                                                                          doc,
                                                                          /*available_kernel_slots=*/size_t{1},
                                                                          volatility_t::immutable);
            kernel_signature_t sig(function_type_t::vector,
                                   {parameter_type::exact(logical_type::BIGINT)},
                                   {output_type::fixed(logical_type::TEXT)});
            vector_kernel k(std::move(sig), vector_size_pretty);
            [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
            assert(!added.contains_error() && "pg_size_pretty must fit the declared slots and arity");
            r.add_builtin(std::move(fn));
        }
        r.add_builtin(make_usage_func(resource,
                                      pg_stat_get_live_tuples_name,
                                      "pg_stat_get_live_tuples(oid) -> bigint: the table's rows no committed delete "
                                      "took",
                                      vector_usage_of<true>));
        r.add_builtin(make_usage_func(resource,
                                      pg_stat_get_dead_tuples_name,
                                      "pg_stat_get_dead_tuples(oid) -> bigint: the table's rows a committed delete "
                                      "took that VACUUM has not removed",
                                      vector_usage_of<true>));
    }

} // namespace components::compute
