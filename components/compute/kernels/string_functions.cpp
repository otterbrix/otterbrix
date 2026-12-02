#include "../function.hpp"
#include <components/vector/operations/apply_quantified.hpp>
#include <components/vector/vector_buffer.hpp>

#include <core/regex/like_to_regex.hpp>
#include <core/regex/regex.hpp>
#include <core/date/date_to_string.hpp>

#include <algorithm>
#include <cassert>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <charconv>
#include <initializer_list>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

using namespace components::compute;
using namespace components::types;
using namespace components::vector;

namespace {

    // SQL semantics: start <= 0 is clamped to 1 (begin); start > length => empty.
    inline std::string_view substring_from(std::string_view s, int64_t start_1based) {
        const int64_t start_idx = start_1based <= 0 ? 0 : start_1based - 1;
        if (static_cast<size_t>(start_idx) >= s.size()) {
            return std::string_view{};
        }
        return s.substr(static_cast<size_t>(start_idx));
    }

    // SUBSTRING(s, start[, len]): both 1-based; start out-of-range or len <= 0 => empty; clipped to bounds.
    core::error_t vector_substring_2(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& strings = inputs.data[0];
        const auto* source = strings.data<std::string_view>();
        const auto* starts = inputs.data[1].data<int64_t>();
        const bool all_valid = all_inputs_valid(inputs);
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && row_contains_null(inputs, row)) {
                output.set_null(row, true);
                continue;
            }
            output.set_value(row, substring_from(source[row], starts[row]));
        }
        return core::error_t::no_error();
    }

    core::error_t vector_substring_3(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& strings = inputs.data[0];
        const auto* source = strings.data<std::string_view>();
        const auto* starts = inputs.data[1].data<int64_t>();
        const auto* lengths = inputs.data[2].data<int64_t>();
        const bool all_valid = all_inputs_valid(inputs);
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && row_contains_null(inputs, row)) {
                output.set_null(row, true);
                continue;
            }
            const auto requested = lengths[row];
            if (requested <= 0) {
                output.set_value(row, std::string_view{});
                continue;
            }
            const auto tail = substring_from(source[row], starts[row]);
            const auto take =
                static_cast<size_t>(requested) < tail.size() ? static_cast<size_t>(requested) : tail.size();
            output.set_value(row, tail.substr(0, take));
        }
        return core::error_t::no_error();
    }

    // LENGTH(s) returns byte length (BIGINT), not codepoint length.
    core::error_t vector_length(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& strings = inputs.data.front();
        const auto* source = strings.data<std::string_view>();
        auto* destination = output.data<int64_t>();
        const bool all_valid = all_inputs_valid(inputs);
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && strings.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            destination[row] = static_cast<int64_t>(source[row].size());
        }
        return core::error_t::no_error();
    }

    template<bool to_upper>
    core::error_t vector_case_fold(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& strings = inputs.data.front();
        const auto* source = strings.data<std::string_view>();
        const bool all_valid = all_inputs_valid(inputs);
        // output will not use more memory than input
        auto* heap = static_cast<string_vector_buffer_t*>(output.auxiliary().get());
        auto* rows = output.data<std::string_view>();
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && strings.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            const auto text = source[row];
            auto* folded = reinterpret_cast<char*>(heap->empty_string(text.size()));
            std::transform(text.begin(), text.end(), folded, [](unsigned char symbol) {
                if constexpr (to_upper) {
                    return static_cast<char>(std::toupper(symbol));
                } else {
                    return static_cast<char>(std::tolower(symbol));
                }
            });
            rows[row] = std::string_view{folded, text.size()};
            output.set_null(row, false);
        }
        return core::error_t::no_error();
    }

    struct pg_regex_flags_t {
        core::regex_options_t options{.dot_matches_newline = true, .postgres_escapes = true};
        bool global{false};
    };

    // PostgreSQL's pg_utf_mblen
    size_t utf8_sequence_length(unsigned char lead) noexcept {
        if (lead < 0x80) {
            return 1;
        }
        if ((lead & 0xE0) == 0xC0) {
            return 2;
        }
        if ((lead & 0xF0) == 0xE0) {
            return 3;
        }
        if ((lead & 0xF8) == 0xF0) {
            return 4;
        }
        return 1;
    }

    size_t character_length_at(std::string_view text, size_t at) noexcept {
        return std::min(utf8_sequence_length(static_cast<unsigned char>(text[at])), text.size() - at);
    }

    size_t byte_offset_of(std::string_view text, int64_t characters) noexcept {
        size_t at = 0;
        for (int64_t skipped = 0; skipped < characters; ++skipped) {
            if (at == text.size()) {
                return text.size() + 1;
            }
            at += character_length_at(text, at);
        }
        return at;
    }

    // PostgreSQL's 'x' (expanded syntax), 'b' (BRE) and 'e' (ERE) are refused like an unknown letter: RE2 has no
    // counterpart for them.
    core::error_t
    parse_pg_regex_flags(std::pmr::memory_resource* resource, std::string_view letters, pg_regex_flags_t* flags) {
        auto& options = flags->options;
        for (size_t at = 0; at < letters.size(); ++at) {
            switch (letters[at]) {
                case 'g':
                    flags->global = true;
                    break;
                case 'i':
                    options.case_insensitive = true;
                    break;
                case 'c':
                    options.case_insensitive = false;
                    break;
                case 'm':
                case 'n':
                    options.dot_matches_newline = false;
                    options.multiline = true;
                    break;
                case 'p':
                    options.dot_matches_newline = false;
                    options.multiline = false;
                    break;
                case 's':
                    options.dot_matches_newline = true;
                    options.multiline = false;
                    break;
                case 'w':
                    options.dot_matches_newline = true;
                    options.multiline = true;
                    break;
                case 'q':
                    options.literal = true;
                    break;
                case 't':
                    break;
                default: {
                    std::pmr::string message{"invalid regular expression option: \"", resource};
                    message.append(letters.substr(at, character_length_at(letters, at)));
                    message.push_back('"');
                    return core::error_t(core::error_code_t::invalid_parameter, std::move(message));
                }
            }
        }
        return core::error_t::no_error();
    }

    struct replacement_piece_t {
        static constexpr size_t literal = SIZE_MAX;
        size_t group{literal};
        size_t offset{0};
        size_t length{0};
    };

    // Answers the number of groups a match has to report
    size_t
    parse_replacement(std::string_view replacement, size_t groups, std::pmr::vector<replacement_piece_t>* pieces) {
        pieces->clear();
        size_t needed = 1;
        size_t at = 0;
        while (at < replacement.size()) {
            const auto escape = replacement.find('\\', at);
            if (escape == std::string_view::npos) {
                pieces->push_back({replacement_piece_t::literal, at, replacement.size() - at});
                break;
            }
            if (escape > at) {
                pieces->push_back({replacement_piece_t::literal, at, escape - at});
            }
            at = escape + 1;
            if (at == replacement.size()) {
                pieces->push_back({replacement_piece_t::literal, escape, 1});
                break;
            }
            const char next = replacement[at];
            if (next >= '1' && next <= '9') {
                const auto group = static_cast<size_t>(next - '0');
                if (group <= groups) {
                    pieces->push_back({group, 0, 0});
                    needed = std::max(needed, group + 1);
                }
                ++at;
            } else if (next == '&') {
                pieces->push_back({0, 0, 0});
                ++at;
            } else if (next == '\\') {
                pieces->push_back({replacement_piece_t::literal, escape, 1});
                ++at;
            } else {
                pieces->push_back({replacement_piece_t::literal, escape, 1});
            }
        }
        return needed;
    }

    class regexp_replace_state_t final : public kernel_state {
    public:
        explicit regexp_replace_state_t(std::pmr::memory_resource* resource)
            : pattern(resource)
            , replacement(resource)
            , pieces(resource)
            , groups(resource)
            , result(resource) {}

        std::optional<core::regex_t> compiled;
        std::pmr::string pattern;
        core::regex_options_t options;
        bool parsed{false};
        std::pmr::string replacement;
        std::pmr::vector<replacement_piece_t> pieces;
        std::pmr::vector<std::string_view> groups;
        std::pmr::string result;
    };

    core::result_wrapper_t<kernel_state_ptr> init_regexp_replace(kernel_context& ctx, kernel_init_args) {
        return kernel_state_ptr{std::make_unique<regexp_replace_state_t>(ctx.exec_context().resource())};
    }

    void
    replace_matches(regexp_replace_state_t& state, std::string_view subject, size_t search_start, int64_t occurrence) {
        auto& result = state.result;
        result.clear();
        const std::string_view replacement{state.replacement};
        const std::span<std::string_view> groups{state.groups};
        size_t copied = 0;
        int64_t found = 0;
        while (search_start <= subject.size() && state.compiled->find(subject, search_start, groups)) {
            const auto begin = static_cast<size_t>(groups[0].data() - subject.data());
            const auto end = begin + groups[0].size();
            auto next = end;
            if (begin == end) {
                next = end < subject.size() ? end + character_length_at(subject, end) : end + 1;
            }
            ++found;
            if (occurrence > 0 && found != occurrence) {
                search_start = next;
                continue;
            }
            result.append(subject.substr(copied, begin - copied));
            for (const auto& piece : state.pieces) {
                const auto text = piece.group == replacement_piece_t::literal
                                      ? replacement.substr(piece.offset, piece.length)
                                      : groups[piece.group];
                if (!text.empty()) {
                    result.append(text);
                }
            }
            copied = end;
            if (occurrence > 0) {
                break;
            }
            search_start = next;
        }
        result.append(subject.substr(copied));
    }

    enum class replace_form_t
    {
        plain,
        flags,
        start,
        start_occurrence,
        start_occurrence_flags
    };

    core::error_t invalid_value(std::pmr::memory_resource* resource, std::string_view parameter, int64_t value) {
        std::pmr::string message{"invalid value for parameter \"", resource};
        message.append(parameter);
        message.append("\": ");
        message.append(std::to_string(value));
        return core::error_t(core::error_code_t::invalid_parameter, std::move(message));
    }

    template<replace_form_t form>
    core::error_t vector_regexp_replace(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        constexpr bool has_start = form == replace_form_t::start || form == replace_form_t::start_occurrence ||
                                   form == replace_form_t::start_occurrence_flags;
        constexpr bool has_occurrence =
            form == replace_form_t::start_occurrence || form == replace_form_t::start_occurrence_flags;
        constexpr size_t flags_column = form == replace_form_t::flags ? 3 : 5;
        constexpr bool has_flags = form == replace_form_t::flags || form == replace_form_t::start_occurrence_flags;

        auto* resource = ctx.exec_context().resource();
        const auto* subjects = inputs.data[0].data<std::string_view>();
        const auto* patterns = inputs.data[1].data<std::string_view>();
        const auto* replacements = inputs.data[2].data<std::string_view>();
        const int64_t* starts = has_start ? inputs.data[3].data<int64_t>() : nullptr;
        const int64_t* occurrences = has_occurrence ? inputs.data[4].data<int64_t>() : nullptr;
        const std::string_view* flag_values = has_flags ? inputs.data[flags_column].data<std::string_view>() : nullptr;
        const bool all_valid = all_inputs_valid(inputs);

        auto* state = static_cast<regexp_replace_state_t*>(ctx.state());
        assert(state && "regexp_replace kernel was not initialized");

        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && row_contains_null(inputs, row)) {
                output.set_null(row, true);
                continue;
            }
            int64_t start = 1;
            if constexpr (has_start) {
                start = starts[row];
                if (start <= 0) {
                    return invalid_value(resource, "start", start);
                }
            }
            int64_t occurrence = 1;
            if constexpr (has_occurrence) {
                occurrence = occurrences[row];
                if (occurrence < 0) {
                    return invalid_value(resource, "n", occurrence);
                }
            }
            pg_regex_flags_t flags;
            if constexpr (has_flags) {
                if (auto error = parse_pg_regex_flags(resource, flag_values[row], &flags); error.contains_error()) {
                    return error;
                }
            }
            if constexpr (!has_occurrence) {
                occurrence = flags.global ? 0 : 1;
            }

            const auto pattern = patterns[row];
            if (!state->compiled.has_value() || state->options != flags.options || state->pattern != pattern) {
                auto compiled = core::regex_t::compile(resource, pattern, flags.options);
                if (compiled.has_error()) {
                    return compiled.error();
                }
                state->compiled.emplace(std::move(compiled.value()));
                state->pattern.assign(pattern);
                state->options = flags.options;
                state->parsed = false;
            }
            const auto replacement = replacements[row];
            if (!state->parsed || state->replacement != replacement) {
                state->replacement.assign(replacement);
                state->groups.resize(
                    parse_replacement(state->replacement, state->compiled->capturing_groups(), &state->pieces));
                state->parsed = true;
            }
            const auto subject = subjects[row];
            replace_matches(*state, subject, byte_offset_of(subject, start - 1), occurrence);
            output.set_value(row, std::string_view{state->result});
        }
        return core::error_t::no_error();
    }

    class regexp_like_state_t final : public kernel_state {
    public:
        explicit regexp_like_state_t(std::pmr::memory_resource* resource)
            : pattern(resource) {}

        std::optional<core::regex_t> compiled;
        std::pmr::string pattern;
        bool glob = false;
        core::regex_options_t options;
    };

    core::result_wrapper_t<kernel_state_ptr> init_regexp_like(kernel_context& ctx, kernel_init_args) {
        return kernel_state_ptr{std::make_unique<regexp_like_state_t>(ctx.exec_context().resource())};
    }

    // regexp_like(subject, pattern [, flags]) -> BOOL, PostgreSQL's, and like_match(subject, pattern, mode), what
    // SQL LIKE / ILIKE / NOT LIKE lower to: a match is a function over two strings, not a comparison operator, so it
    // builds a function node the execution graph can run like any other.
    //
    // Uses core::regex_t (RE2): it reports a bad pattern as an error, and takes case-insensitivity
    // as a compile option, which is exactly what ILIKE needs. regexp_like parses `flags` as PostgreSQL does and
    // matches characters; like_match takes a mode (match_mode_of) and matches bytes.
    template<bool like_mode>
    core::error_t vector_regexp_like(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* subjects = inputs.data[0].data<std::string_view>();
        const auto* patterns = inputs.data[1].data<std::string_view>();
        const std::string_view* flag_values =
            !like_mode && inputs.column_count() > 2 ? inputs.data[2].data<std::string_view>() : nullptr;
        const uint8_t* modes = like_mode ? inputs.data[2].data<uint8_t>() : nullptr;
        auto* destination = output.data<bool>();
        const bool all_valid = all_inputs_valid(inputs);

        // Compiling per row would dominate the match, so the compiled pattern lives in the kernel
        // state, which belongs to the call site: one regexp_like node sees one pattern, and a LIKE
        // ANY fold gives each of its N patterns a node of its own.
        auto* state = static_cast<regexp_like_state_t*>(ctx.state());
        assert(state && "regexp_like kernel was not initialized");

        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && row_contains_null(inputs, row)) {
                output.set_null(row, true);
                continue;
            }
            const auto pattern = patterns[row];
            bool glob = false;
            bool negate = false;
            core::regex_options_t options;
            if constexpr (like_mode) {
                const auto match = operations::match_flags_of(modes[row]);
                glob = match.glob;
                negate = match.negate;
                options.case_insensitive = match.case_insensitive;
            } else {
                pg_regex_flags_t flags;
                if (flag_values != nullptr) {
                    if (auto error = parse_pg_regex_flags(resource, flag_values[row], &flags); error.contains_error()) {
                        return error;
                    }
                    if (flags.global) {
                        return core::error_t(
                            core::error_code_t::invalid_parameter,
                            std::pmr::string{"regexp_like() does not support the \"global\" option", resource});
                    }
                }
                options = flags.options;
            }

            if (!state->compiled.has_value() || state->glob != glob || state->options != options ||
                state->pattern != pattern) {
                // LIKE ANY over a sub-query binds its patterns raw, so nothing upstream of the match can
                // convert them.
                const std::pmr::string source =
                    glob ? core::like_to_regex(resource, pattern) : std::pmr::string{pattern, resource};
                auto compiled = core::regex_t::compile(resource, source, options);
                if (compiled.has_error()) {
                    return compiled.error();
                }
                state->compiled.emplace(std::move(compiled.value()));
                state->pattern.assign(pattern);
                state->glob = glob;
                state->options = options;
            }
            // NOT LIKE inverts the match here rather than through a node of its own. A NULL subject
            // already produced NULL above, so the inversion never turns UNKNOWN into a match.
            const bool matched = state->compiled->match(subjects[row]);
            destination[row] = negate ? !matched : matched;
        }
        return core::error_t::no_error();
    }

    // Mirrors make_sum_func style from aggregate.cpp.
    core::pmr::polymorphic_unique_ptr<vector_function> make_substring_func(std::pmr::memory_resource* resource,
                                                                           const std::string& name,
                                                                           const std::string& short_doc,
                                                                           const std::string& full_doc) {
        function_doc doc{resource, short_doc, full_doc, {"string", "start", "length"}, false};

        // arity::var_args(2) — accept 2 or 3 args; two kernel slots for the overloads.
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      name,
                                                                      arity::var_args(2),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{2},
                                                                      volatility_t::immutable);

        // NULL-aware: a null argument is accepted at signature-match time by the string/integer
        // matchers (kernel_signature.cpp); the kernel body propagates it through the validity mask.
        kernel_signature_t sig2(
            function_type_t::vector,
            {parameter_type::exact(logical_type::TEXT), parameter_type::exact(logical_type::BIGINT)},
            {output_type::fixed(logical_type::TEXT)});
        vector_kernel k2(std::move(sig2), vector_substring_2);
        // Bound, not (void)-cast, which is banned: add_kernel only refuses on a full slot
        // table or an arity mismatch, both compile-time constants at these registration sites, so
        // the assert states a file invariant rather than screening runtime input.
        [[maybe_unused]] const auto added_k2 = fn->add_kernel(resource, std::move(k2));
        assert(!added_k2.contains_error() && "string kernel must fit the declared slots and arity");

        kernel_signature_t sig3(function_type_t::vector,
                                {parameter_type::exact(logical_type::TEXT),
                                 parameter_type::exact(logical_type::BIGINT),
                                 parameter_type::exact(logical_type::BIGINT)},
                                {output_type::fixed(logical_type::TEXT)});
        vector_kernel k3(std::move(sig3), vector_substring_3);
        [[maybe_unused]] const auto added_k3 = fn->add_kernel(resource, std::move(k3));
        assert(!added_k3.contains_error() && "string kernel must fit the declared slots and arity");

        return fn;
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_length_func(std::pmr::memory_resource* resource,
                                                                        const std::string& name,
                                                                        const std::string& short_doc,
                                                                        const std::string& full_doc) {
        function_doc doc{resource, short_doc, full_doc, {"string"}, false};

        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      name,
                                                                      arity::unary(),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::immutable);

        kernel_signature_t sig(function_type_t::vector,
                               {parameter_type::exact(logical_type::TEXT)},
                               {output_type::fixed(logical_type::BIGINT)});
        vector_kernel k(std::move(sig), vector_length);
        [[maybe_unused]] const auto added_k = fn->add_kernel(resource, std::move(k));
        assert(!added_k.contains_error() && "string kernel must fit the declared slots and arity");

        return fn;
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_case_fold_func(std::pmr::memory_resource* resource,
                                                                           const std::string& name,
                                                                           const std::string& short_doc,
                                                                           const std::string& full_doc,
                                                                           vector_exec_fn fold) {
        function_doc doc{resource, short_doc, full_doc, {"string"}, false};

        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      name,
                                                                      arity::unary(),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::immutable);

        kernel_signature_t sig(function_type_t::vector,
                               {parameter_type::exact(logical_type::TEXT)},
                               {output_type::fixed(logical_type::TEXT)});
        vector_kernel k(std::move(sig), fold);
        [[maybe_unused]] const auto added_k = fn->add_kernel(resource, std::move(k));
        assert(!added_k.contains_error() && "string kernel must fit the declared slots and arity");

        return fn;
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_regexp_replace_func(std::pmr::memory_resource* resource,
                                                                                const std::string& name,
                                                                                const std::string& short_doc,
                                                                                const std::string& full_doc) {
        function_doc doc{resource,
                         short_doc,
                         full_doc,
                         {"string", "pattern", "replacement", "start", "N", "flags"},
                         false};

        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      name,
                                                                      arity::var_args(3),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{5},
                                                                      volatility_t::immutable);

        const auto text = parameter_type::exact(logical_type::TEXT);
        const auto integer = parameter_type::exact(logical_type::BIGINT);
        auto add = [&](std::initializer_list<parameter_type> inputs, vector_exec_fn exec) {
            kernel_signature_t sig(function_type_t::vector,
                                   std::pmr::vector<parameter_type>(inputs, resource),
                                   std::pmr::vector<output_type>({output_type::fixed(logical_type::TEXT)}, resource));
            vector_kernel k(std::move(sig), exec, init_regexp_replace);
            [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
            assert(!added.contains_error() && "string kernel must fit the declared slots and arity");
        };
        add({text, text, text}, vector_regexp_replace<replace_form_t::plain>);
        add({text, text, text, text}, vector_regexp_replace<replace_form_t::flags>);
        add({text, text, text, integer}, vector_regexp_replace<replace_form_t::start>);
        add({text, text, text, integer, integer}, vector_regexp_replace<replace_form_t::start_occurrence>);
        add({text, text, text, integer, integer, text}, vector_regexp_replace<replace_form_t::start_occurrence_flags>);

        return fn;
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_regexp_like_func(std::pmr::memory_resource* resource,
                                                                             const std::string& name,
                                                                             const std::string& short_doc,
                                                                             const std::string& full_doc) {
        function_doc doc{resource, short_doc, full_doc, {"string", "pattern", "flags"}, false};

        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      name,
                                                                      arity::var_args(2),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{2},
                                                                      volatility_t::immutable);

        kernel_signature_t sig2(function_type_t::vector,
                                {parameter_type::exact(logical_type::TEXT), parameter_type::exact(logical_type::TEXT)},
                                {output_type::fixed(logical_type::BOOLEAN)});
        vector_kernel k2(std::move(sig2), vector_regexp_like<false>, init_regexp_like);
        [[maybe_unused]] const auto added_k2 = fn->add_kernel(resource, std::move(k2));
        assert(!added_k2.contains_error() && "string kernel must fit the declared slots and arity");

        kernel_signature_t sig3(function_type_t::vector,
                                {parameter_type::exact(logical_type::TEXT),
                                 parameter_type::exact(logical_type::TEXT),
                                 parameter_type::exact(logical_type::TEXT)},
                                {output_type::fixed(logical_type::BOOLEAN)});
        vector_kernel k3(std::move(sig3), vector_regexp_like<false>, init_regexp_like);
        [[maybe_unused]] const auto added_k3 = fn->add_kernel(resource, std::move(k3));
        assert(!added_k3.contains_error() && "string kernel must fit the declared slots and arity");

        return fn;
    }

    // The name the executor bound, copied into the output.
    core::error_t vector_place_name(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& names = inputs.data.front();
        const auto* source = names.data<std::string_view>();
        auto* heap = static_cast<string_vector_buffer_t*>(output.auxiliary().get());
        auto* rows = output.data<std::string_view>();
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (names.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            const auto text = source[row];
            auto* copy = reinterpret_cast<char*>(heap->empty_string(text.size()));
            std::copy(text.begin(), text.end(), copy);
            rows[row] = std::string_view{copy, text.size()};
            output.set_null(row, false);
        }
        return core::error_t::no_error();
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_place_name_func(std::pmr::memory_resource* resource,
                                                                            std::string_view name) {
        function_doc doc{
            resource,
            "The session's current place",
            "current_database() / current_schema() / current_connection() -> text; NULL when the place is gone",
            {"place"},
            false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      name,
                                                                      arity::unary(),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::stable);
        kernel_signature_t sig(function_type_t::vector,
                               {parameter_type::exact(logical_type::TEXT)},
                               {output_type::fixed(logical_type::TEXT)});
        vector_kernel k(std::move(sig), vector_place_name);
        [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
        assert(!added.contains_error() && "string kernel must fit the declared slots and arity");
        return fn;
    }

    // The setting's value is the one argument the executor binds; the kernel answers it, as a place function's does.
    core::pmr::polymorphic_unique_ptr<vector_function>
    make_setting_func(std::pmr::memory_resource* resource, std::string_view name, const char* syntax) {
        function_doc doc{resource, "A setting of the session", syntax, {"value"}, false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      name,
                                                                      arity::unary(),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::stable);
        kernel_signature_t sig(function_type_t::vector,
                               {parameter_type::exact(logical_type::TEXT)},
                               {output_type::fixed(logical_type::TEXT)});
        vector_kernel k(std::move(sig), vector_place_name);
        [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
        assert(!added.contains_error() && "string kernel must fit the declared slots and arity");
        return fn;
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_like_match_func(std::pmr::memory_resource* resource) {
        function_doc doc{resource,
                         "LIKE match",
                         "LIKE_MATCH(s, pattern, mode) -> bool; internal: what [NOT] LIKE / ILIKE lower to",
                         {"string", "pattern", "mode"},
                         false};

        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      like_match_name,
                                                                      arity::ternary(),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::immutable);

        kernel_signature_t sig(function_type_t::vector,
                               {parameter_type::exact(logical_type::TEXT),
                                parameter_type::exact(logical_type::TEXT),
                                parameter_type::exact(logical_type::UTINYINT)},
                               {output_type::fixed(logical_type::BOOLEAN)});
        vector_kernel k(std::move(sig), vector_regexp_like<true>, init_regexp_like);
        [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
        assert(!added.contains_error() && "string kernel must fit the declared slots and arity");

        return fn;
    }

    // PostgreSQL 18 ExecEvalBooleanTest: the answer is never NULL; a NULL value is unknown.
    core::error_t vector_boolean_test(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& values = inputs.data[0];
        const auto* truths = values.data<bool>();
        const auto* tests = inputs.data[1].data<uint8_t>();
        auto* answers = output.data<bool>();
        for (uint64_t row = 0; row < inputs.size(); row++) {
            const bool known = !values.is_null(row);
            const bool is_true = known && truths[row];
            const bool is_false = known && !truths[row];
            switch (static_cast<boolean_test_t>(tests[row])) {
                case boolean_test_t::is_true:
                    answers[row] = is_true;
                    break;
                case boolean_test_t::is_not_true:
                    answers[row] = !is_true;
                    break;
                case boolean_test_t::is_false:
                    answers[row] = is_false;
                    break;
                case boolean_test_t::is_not_false:
                    answers[row] = !is_false;
                    break;
                case boolean_test_t::is_unknown:
                    answers[row] = !known;
                    break;
                case boolean_test_t::is_not_unknown:
                    answers[row] = known;
                    break;
            }
            output.set_null(row, false);
        }
        return core::error_t::no_error();
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_boolean_test_func(std::pmr::memory_resource* resource) {
        function_doc doc{resource,
                         "Boolean test",
                         "BOOLEAN_TEST(value, test) -> bool; internal: what IS [NOT] TRUE / FALSE / UNKNOWN lower to",
                         {"value", "test"},
                         false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      boolean_test_name,
                                                                      arity::binary(),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::immutable);
        kernel_signature_t sig(
            function_type_t::vector,
            {parameter_type::exact(logical_type::BOOLEAN), parameter_type::exact(logical_type::UTINYINT)},
            {output_type::fixed(logical_type::BOOLEAN)});
        vector_kernel k(std::move(sig), vector_boolean_test);
        [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
        assert(!added.contains_error() && "boolean_test kernel must fit the declared slots and arity");
        return fn;
    }

} // namespace

namespace components::compute {

    // WARNING: uids and signatures must mirror DEFAULT_FUNCTIONS entries 5..10 in function.hpp —
    // a uid is the registration order, so inserting here shifts everything registered after it.
    void register_string_functions(function_registry_t& r) {
        r.add_builtin(make_substring_func(r.resource(),
                                          "substring",
                                          "Returns substring",
                                          "SUBSTRING(s, start[, len]) — 1-based; out-of-range -> empty"));
        r.add_builtin(
            make_length_func(r.resource(), "length", "Returns byte length", "LENGTH(s) -> int64 (bytes, not chars)"));
        r.add_builtin(make_regexp_replace_func(r.resource(),
                                               "regexp_replace",
                                               "Regex substitution",
                                               "REGEXP_REPLACE(s, pattern, replacement[, flags]) or "
                                               "(s, pattern, replacement, start[, N[, flags]]) -> text; "
                                               "PostgreSQL's: the first match unless 'g' or N = 0"));
        r.add_builtin(make_regexp_like_func(r.resource(),
                                            "regexp_like",
                                            "Regex match test",
                                            "REGEXP_LIKE(s, pattern[, flags]) -> bool; PostgreSQL's flags"));
        r.add_builtin(make_case_fold_func(r.resource(),
                                          "upper",
                                          "Upper case",
                                          "UPPER(s) -> text; folded per byte, per LC_CTYPE",
                                          vector_case_fold<true>));
        r.add_builtin(make_case_fold_func(r.resource(),
                                          "lower",
                                          "Lower case",
                                          "LOWER(s) -> text; folded per byte, per LC_CTYPE",
                                          vector_case_fold<false>));
    }

    void register_internal_functions(function_registry_t& r) { r.add_builtin(make_like_match_func(r.resource())); }

    // WARNING: uids must mirror the DEFAULT_FUNCTIONS entries current_database (18), current_schema (19) and
    // current_connection (20).
    void register_place_functions(function_registry_t& r) {
        r.add_builtin(make_place_name_func(r.resource(), current_database_name));
        r.add_builtin(make_place_name_func(r.resource(), current_schema_name));
        r.add_builtin(make_place_name_func(r.resource(), current_connection_name));
    }

    // WARNING: uids must mirror the DEFAULT_FUNCTIONS entries current_setting (21) and set_config (22).
    void register_setting_functions(function_registry_t& r) {
        r.add_builtin(make_setting_func(r.resource(),
                                        current_setting_name,
                                        "current_setting(name [, missing_ok]) -> text; the setting as SHOW shows it"));
        r.add_builtin(make_setting_func(r.resource(),
                                        set_config_name,
                                        "set_config(name, value, is_local) -> text; SET [LOCAL], answering the value"));
    }

    // WARNING: the uid must mirror the DEFAULT_FUNCTIONS entry boolean_test (23).
    void register_boolean_test_function(function_registry_t& r) { r.add_builtin(make_boolean_test_func(r.resource())); }


    // ── concat / concat_op / md5 (E5) ─────────────────────────────────────────

    // MD5 (RFC 1321), self-contained: the lane packs the engines' libs only, and OpenSSL is not a dependency of them.
    struct md5_state_t {
        std::uint32_t a{0x67452301u};
        std::uint32_t b{0xefcdab89u};
        std::uint32_t c{0x98badcfeu};
        std::uint32_t d{0x10325476u};
        std::uint64_t length{0};
        unsigned char block[64]{};
        std::size_t used{0};
    };

    std::uint32_t md5_rotl(std::uint32_t x, int c) { return (x << c) | (x >> (32 - c)); }

    void md5_transform(md5_state_t& state, const unsigned char* block) {
        static constexpr std::uint32_t k[64] = {
            0xd76aa478u, 0xe8c7b756u, 0x242070dbu, 0xc1bdceeeu, 0xf57c0fafu, 0x4787c62au, 0xa8304613u,
            0xfd469501u, 0x698098d8u, 0x8b44f7afu, 0xffff5bb1u, 0x895cd7beu, 0x6b901122u, 0xfd987193u,
            0xa679438eu, 0x49b40821u, 0xf61e2562u, 0xc040b340u, 0x265e5a51u, 0xe9b6c7aau, 0xd62f105du,
            0x02441453u, 0xd8a1e681u, 0xe7d3fbc8u, 0x21e1cde6u, 0xc33707d6u, 0xf4d50d87u, 0x455a14edu,
            0xa9e3e905u, 0xfcefa3f8u, 0x676f02d9u, 0x8d2a4c8au, 0xfffa3942u, 0x8771f681u, 0x6d9d6122u,
            0xfde5380cu, 0xa4beea44u, 0x4bdecfa9u, 0xf6bb4b60u, 0xbebfbc70u, 0x289b7ec6u, 0xeaa127fau,
            0xd4ef3085u, 0x04881d05u, 0xd9d4d039u, 0xe6db99e5u, 0x1fa27cf8u, 0xc4ac5665u, 0xf4292244u,
            0x432aff97u, 0xab9423a7u, 0xfc93a039u, 0x655b59c3u, 0x8f0ccc92u, 0xffeff47du, 0x85845dd1u,
            0x6fa87e4fu, 0xfe2ce6e0u, 0xa3014314u, 0x4e0811a1u, 0xf7537e82u, 0xbd3af235u, 0x2ad7d2bbu,
            0xeb86d391u};
        static constexpr int r[64] = {7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22,
                                      5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20,
                                      4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23,
                                      6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21};
        std::uint32_t m[16];
        for (int i = 0; i < 16; ++i) {
            m[i] = static_cast<std::uint32_t>(block[i * 4]) | (static_cast<std::uint32_t>(block[i * 4 + 1]) << 8) |
                   (static_cast<std::uint32_t>(block[i * 4 + 2]) << 16) |
                   (static_cast<std::uint32_t>(block[i * 4 + 3]) << 24);
        }
        std::uint32_t a = state.a, b = state.b, c = state.c, d = state.d;
        for (int i = 0; i < 64; ++i) {
            std::uint32_t f;
            int g;
            if (i < 16) {
                f = (b & c) | (~b & d);
                g = i;
            } else if (i < 32) {
                f = (d & b) | (~d & c);
                g = (5 * i + 1) % 16;
            } else if (i < 48) {
                f = b ^ c ^ d;
                g = (3 * i + 5) % 16;
            } else {
                f = c ^ (b | ~d);
                g = (7 * i) % 16;
            }
            const std::uint32_t tmp = d;
            d = c;
            c = b;
            b = b + md5_rotl(a + f + k[i] + m[g], r[i]);
            a = tmp;
        }
        state.a += a;
        state.b += b;
        state.c += c;
        state.d += d;
    }

    void md5_update(md5_state_t& state, const unsigned char* data, std::size_t size) {
        state.length += size;
        while (size > 0) {
            const std::size_t take = std::min<std::size_t>(size, 64 - state.used);
            std::memcpy(state.block + state.used, data, take);
            state.used += take;
            data += take;
            size -= take;
            if (state.used == 64) {
                md5_transform(state, state.block);
                state.used = 0;
            }
        }
    }

    std::string md5_hex(std::string_view text) {
        md5_state_t state;
        md5_update(state, reinterpret_cast<const unsigned char*>(text.data()), text.size());
        const std::uint64_t bits = state.length * 8;
        const unsigned char pad = 0x80;
        md5_update(state, &pad, 1);
        const unsigned char zero = 0;
        while (state.used != 56) {
            md5_update(state, &zero, 1);
        }
        unsigned char length[8];
        for (int i = 0; i < 8; ++i) {
            length[i] = static_cast<unsigned char>((bits >> (8 * i)) & 0xFF);
        }
        md5_update(state, length, 8);
        static constexpr char hex[] = "0123456789abcdef";
        std::string out(32, '0');
        const std::uint32_t words[4] = {state.a, state.b, state.c, state.d};
        for (int w = 0; w < 4; ++w) {
            for (int i = 0; i < 4; ++i) {
                const auto byte = static_cast<unsigned char>((words[w] >> (8 * i)) & 0xFF);
                const auto at = static_cast<std::size_t>(w * 4 + i) * 2;
                out[at] = hex[byte >> 4];
                out[at + 1] = hex[byte & 0x0F];
            }
        }
        return out;
    }

    core::error_t vector_md5(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& strings = inputs.data.front();
        const auto* source = strings.data<std::string_view>();
        auto* heap = static_cast<string_vector_buffer_t*>(output.auxiliary().get());
        auto* rows = output.data<std::string_view>();
        for (uint64_t row = 0; row < inputs.size(); ++row) {
            if (strings.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            const std::string digest = md5_hex(source[row]);
            auto* copy = reinterpret_cast<char*>(heap->empty_string(digest.size()));
            std::copy(digest.begin(), digest.end(), copy);
            rows[row] = std::string_view{copy, digest.size()};
            output.set_null(row, false);
        }
        return core::error_t::no_error();
    }

    // A value of any scalar type as text: PostgreSQL's concat() takes every type.
    template<typename T>
    std::string number_text(T value) {
        char buffer[64];
        const auto [end, error] = std::to_chars(buffer, buffer + sizeof(buffer), value);
        (void) error;
        return std::string{buffer, static_cast<std::size_t>(end - buffer)};
    }

    std::string value_text(const vector_t& column, uint64_t row) {
        switch (column.type().type()) {
            case logical_type::BOOLEAN:
                return column.get_value<bool>(row) ? std::string{"true"} : std::string{"false"};
            case logical_type::TINYINT:
                return number_text(column.get_value<int8_t>(row));
            case logical_type::SMALLINT:
                return number_text(column.get_value<int16_t>(row));
            case logical_type::INTEGER:
            case logical_type::INTEGER_LITERAL:
                return number_text(column.get_value<int32_t>(row));
            case logical_type::BIGINT:
                return number_text(column.get_value<int64_t>(row));
            case logical_type::UTINYINT:
                return number_text(column.get_value<uint8_t>(row));
            case logical_type::USMALLINT:
                return number_text(column.get_value<uint16_t>(row));
            case logical_type::UINTEGER:
                return number_text(column.get_value<uint32_t>(row));
            case logical_type::UBIGINT:
                return number_text(column.get_value<uint64_t>(row));
            case logical_type::FLOAT:
                return number_text(column.get_value<float>(row));
            case logical_type::DOUBLE:
                return number_text(column.get_value<double>(row));
            case logical_type::DATE:
                return core::date::to_string(column.get_value<core::date::date_t>(row));
            case logical_type::TIME:
                return core::date::to_string(column.get_value<core::date::time_t>(row));
            case logical_type::TIME_TZ:
                return core::date::to_string(column.get_value<core::date::timetz_t>(row));
            case logical_type::TIMESTAMP:
                return core::date::to_string(column.get_value<core::date::timestamp_t>(row));
            case logical_type::TIMESTAMP_TZ:
                return core::date::to_string(column.get_value<core::date::timestamptz_t>(row));
            case logical_type::INTERVAL:
                return core::date::to_string(column.get_value<core::date::interval_t>(row));
            case logical_type::TEXT:
            case logical_type::STRING_LITERAL:
            case logical_type::BLOB:
                return std::string{column.get_value<std::string_view>(row)};
            default:
                return std::string{};
        }
    }

    core::error_t vector_current_user(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        for (uint64_t row = 0; row < inputs.size(); ++row) {
            output.set_value(row, std::string_view{"otterstax"});
        }
        return core::error_t::no_error();
    }

    core::error_t vector_privilege(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const bool all_valid = all_inputs_valid(inputs);
        for (uint64_t row = 0; row < inputs.size(); ++row) {
            if (!all_valid && row_contains_null(inputs, row)) {
                output.set_null(row, true);
                continue;
            }
            output.set_value(row, true);
        }
        return core::error_t::no_error();
    }

    core::error_t vector_null_text(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        for (uint64_t row = 0; row < inputs.size(); ++row) {
            output.set_null(row, true);
        }
        return core::error_t::no_error();
    }

    core::pmr::polymorphic_unique_ptr<vector_function>
    make_current_user_func(std::pmr::memory_resource* resource) {
        function_doc doc{resource, "Current user", "current_user -> text", {}, false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      "current_user",
                                                                      arity::var_args(0),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::stable);
        kernel_signature_t sig(function_type_t::vector, {}, {output_type::fixed(logical_type::TEXT)});
        vector_kernel k(std::move(sig), vector_current_user);
        [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
        assert(!added.contains_error() && "current_user kernel must fit the declared slots and arity");
        return fn;
    }

    core::pmr::polymorphic_unique_ptr<vector_function>
    make_privilege_func(std::pmr::memory_resource* resource, const std::string& name) {
        function_doc doc{resource, "Privilege check", "has_*_privilege(...) -> bool; no roles, always true", {"arg"}, false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      name,
                                                                      arity::var_args(2),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{2},
                                                                      volatility_t::stable);
        for (std::size_t n = 2; n <= 3; ++n) {
            std::pmr::vector<parameter_type> inputs(resource);
            for (std::size_t i = 0; i < n; ++i) {
                inputs.push_back(parameter_type::variable(static_cast<parameter_type::variable_id>(i + 1)));
            }
            kernel_signature_t sig(function_type_t::vector,
                                   std::move(inputs),
                                   {output_type::fixed(logical_type::BOOLEAN)});
            vector_kernel k(std::move(sig), vector_privilege);
            [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
            assert(!added.contains_error() && "privilege kernel must fit the declared slots and arity");
        }
        return fn;
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_pg_get_expr_func(std::pmr::memory_resource* resource) {
        function_doc doc{resource, "pg_get_expr", "pg_get_expr(expr, relid) -> text; NULL in this engine", {"expr", "relid"}, false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      "pg_get_expr",
                                                                      arity::binary(),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::stable);
        kernel_signature_t sig(function_type_t::vector,
                               {parameter_type::variable(1), parameter_type::variable(2)},
                               {output_type::fixed(logical_type::TEXT)});
        vector_kernel k(std::move(sig), vector_null_text);
        [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
        assert(!added.contains_error() && "pg_get_expr kernel must fit the declared slots and arity");
        return fn;
    }

    // concat_op (`||`): NULL when either operand is NULL.
    core::error_t vector_concat_op(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& left = inputs.data[0];
        const auto& right = inputs.data[1];
        std::string combined;
        for (uint64_t row = 0; row < inputs.size(); ++row) {
            if (left.is_null(row) || right.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            combined = value_text(left, row);
            combined += value_text(right, row);
            output.set_value(row, std::string_view{combined});
            output.set_null(row, false);
        }
        return core::error_t::no_error();
    }

    // concat(...): NULL arguments skipped (PostgreSQL's concat); all-NULL answers the empty string.
    core::error_t vector_concat(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        std::string combined;
        for (uint64_t row = 0; row < inputs.size(); ++row) {
            combined.clear();
            for (const auto& column : inputs.data) {
                if (!column.is_null(row)) {
                    combined += value_text(column, row);
                }
            }
            output.set_value(row, std::string_view{combined});
            output.set_null(row, false);
        }
        return core::error_t::no_error();
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_concat_func(std::pmr::memory_resource* resource,
                                                                       bool null_propagating) {
        function_doc doc{resource,
                         null_propagating ? "String concatenation (`||`)" : "String concatenation",
                         null_propagating ? "a || b -> text; NULL when either operand is NULL"
                                          : "concat(a, b[, ...]) -> text; NULL arguments are skipped",
                         {"value"},
                         false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      std::string{null_propagating ? "concat_op"
                                                                                                   : "concat"},
                                                                      null_propagating ? arity::binary()
                                                                                       : arity::var_args(1),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{100},
                                                                      volatility_t::immutable);
        std::pmr::vector<complex_logical_type> admitted(resource);
        for (auto type : {logical_type::BOOLEAN,     logical_type::TINYINT,     logical_type::SMALLINT,
                          logical_type::INTEGER,     logical_type::INTEGER_LITERAL, logical_type::BIGINT,
                          logical_type::UTINYINT,    logical_type::USMALLINT,   logical_type::UINTEGER,
                          logical_type::UBIGINT,     logical_type::FLOAT,       logical_type::DOUBLE,
                          logical_type::DATE,        logical_type::TIME,        logical_type::TIME_TZ,
                          logical_type::TIMESTAMP,   logical_type::TIMESTAMP_TZ, logical_type::INTERVAL,
                          logical_type::TEXT,        logical_type::STRING_LITERAL, logical_type::BLOB}) {
            admitted.emplace_back(type);
        }
        auto add = [&](std::size_t arity_count) {
            std::pmr::vector<parameter_type> inputs(resource);
            inputs.reserve(arity_count);
            for (std::size_t i = 0; i < arity_count; ++i) {
                // A distinct variable per position, limited to the types value_text formats.
                auto types = admitted;
                inputs.push_back(parameter_type::variable(static_cast<parameter_type::variable_id>(i + 1),
                                                          std::move(types)));
            }
            kernel_signature_t sig(function_type_t::vector,
                                   std::move(inputs),
                                   std::pmr::vector<output_type>({output_type::fixed(logical_type::TEXT)}, resource));
            vector_kernel k(std::move(sig), null_propagating ? vector_concat_op : vector_concat);
            [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
            assert(!added.contains_error() && "concat kernel must fit the declared slots and arity");
        };
        if (null_propagating) {
            add(2);
        } else {
            for (std::size_t n = 1; n <= 100; ++n) {
                add(n);
            }
        }
        return fn;
    }

    // replace(subject, from, to): PostgreSQL's; an empty `from` leaves the subject unchanged.
    core::error_t vector_replace(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& subjects = inputs.data[0];
        const auto& froms = inputs.data[1];
        const auto& tos = inputs.data[2];
        const auto* subject = subjects.data<std::string_view>();
        const auto* from = froms.data<std::string_view>();
        const auto* to = tos.data<std::string_view>();
        std::string result;
        for (uint64_t row = 0; row < inputs.size(); ++row) {
            if (subjects.is_null(row) || froms.is_null(row) || tos.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            result.assign(subject[row]);
            if (!from[row].empty()) {
                std::size_t at = 0;
                while ((at = result.find(from[row], at)) != std::string::npos) {
                    result.replace(at, from[row].size(), to[row]);
                    at += to[row].size();
                }
            }
            output.set_value(row, std::string_view{result});
            output.set_null(row, false);
        }
        return core::error_t::no_error();
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_replace_func(std::pmr::memory_resource* resource) {
        function_doc doc{resource,
                         "String replacement",
                         "replace(string, from, to) -> text; every occurrence of from",
                         {"string", "from", "to"},
                         false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      "replace",
                                                                      arity::ternary(),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::immutable);
        kernel_signature_t sig(function_type_t::vector,
                               {parameter_type::exact(logical_type::TEXT),
                                parameter_type::exact(logical_type::TEXT),
                                parameter_type::exact(logical_type::TEXT)},
                               {output_type::fixed(logical_type::TEXT)});
        vector_kernel k(std::move(sig), vector_replace);
        [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
        assert(!added.contains_error() && "replace kernel must fit the declared slots and arity");
        return fn;
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_md5_func(std::pmr::memory_resource* resource) {
        function_doc doc{resource, "MD5 hash", "md5(text) -> text; 32 lower-case hex characters", {"text"}, false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      "md5",
                                                                      arity::unary(),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::immutable);
        kernel_signature_t sig(function_type_t::vector,
                               {parameter_type::exact(logical_type::TEXT)},
                               {output_type::fixed(logical_type::TEXT)});
        vector_kernel k(std::move(sig), vector_md5);
        [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
        assert(!added.contains_error() && "md5 kernel must fit the declared slots and arity");
        return fn;
    }

    void register_semantic_string_functions(function_registry_t& r) {
        r.add_builtin(make_concat_func(r.resource(), false));
        r.add_builtin(make_concat_func(r.resource(), true));
        r.add_builtin(make_md5_func(r.resource()));
        r.add_builtin(make_replace_func(r.resource()));
        r.add_builtin(make_current_user_func(r.resource()));
        r.add_builtin(make_privilege_func(r.resource(), "has_schema_privilege"));
        r.add_builtin(make_privilege_func(r.resource(), "has_table_privilege"));
        r.add_builtin(make_privilege_func(r.resource(), "has_any_column_privilege"));
        r.add_builtin(make_pg_get_expr_func(r.resource()));
    }

} // namespace components::compute
