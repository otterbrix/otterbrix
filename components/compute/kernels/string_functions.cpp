#include "../function.hpp"
#include <components/catalog/catalog_oids.hpp>
#include <components/vector/operations/apply_quantified.hpp>
#include <components/vector/vector_buffer.hpp>

#include <core/regex/like_to_regex.hpp>
#include <core/regex/regex.hpp>

#include <boost/uuid/detail/md5.hpp>

#include <algorithm>
#include <array>
#include <cassert>
#include <cctype>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

using namespace components::compute;
using namespace components::types;
using namespace components::vector;

namespace {

    int64_t character_count(std::string_view text) noexcept;

    core::error_t vector_substr(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output);

    // Characters, as char_length(), but a BIGINT.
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
            destination[row] = character_count(source[row]);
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
        core::regex_options_t options{core::postgres_regex_options};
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
    // SQL [NOT] [I]LIKE and [!]~[*] lower to: a match is a function over two strings, not a comparison operator, so it
    // builds a function node the execution graph can run like any other.
    //
    // Uses core::regex_t (RE2): it reports a bad pattern as an error, and takes case-insensitivity
    // as a compile option, which is exactly what ILIKE needs. regexp_like parses `flags` as PostgreSQL does and
    // matches characters; like_match takes a mode (match_mode_of), compiled as regex_options_of says.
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
                options = operations::regex_options_of(match);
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
        vector_kernel k2(std::move(sig2), vector_substr);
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
        vector_kernel k3(std::move(sig3), vector_substr);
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

    // PostgreSQL's MaxAllocSize
    constexpr size_t max_text_size = 0x3fffffff;

    int64_t character_count(std::string_view text) noexcept {
        int64_t count = 0;
        for (size_t at = 0; at < text.size();) {
            uint64_t word = 0;
            if (text.size() - at >= sizeof(word)) {
                std::memcpy(&word, text.data() + at, sizeof(word));
                // eight ASCII characters
                if ((word & 0x8080808080808080U) == 0) {
                    at += sizeof(word);
                    count += static_cast<int64_t>(sizeof(word));
                    continue;
                }
            }
            at += character_length_at(text, at);
            ++count;
        }
        return count;
    }

    std::string_view first_characters(std::string_view text, int64_t characters) noexcept {
        return text.substr(0, byte_offset_of(text, characters));
    }

    std::string_view skip_characters(std::string_view text, int64_t characters) noexcept {
        return text.substr(std::min(byte_offset_of(text, characters), text.size()));
    }

    bool contains_character(std::string_view set, std::string_view character) noexcept {
        for (size_t at = 0; at < set.size();) {
            const auto length = character_length_at(set, at);
            if (set.substr(at, length) == character) {
                return true;
            }
            at += length;
        }
        return false;
    }

    // The character position of the byte `offset`, 1-based.
    int32_t position_of(std::string_view text, size_t offset) noexcept {
        return static_cast<int32_t>(character_count(text.substr(0, offset))) + 1;
    }

    template<bool leading, bool trailing>
    std::string_view trim_characters(std::string_view text, std::string_view set) noexcept {
        if constexpr (leading) {
            while (!text.empty()) {
                const auto length = character_length_at(text, 0);
                if (!contains_character(set, text.substr(0, length))) {
                    break;
                }
                text.remove_prefix(length);
            }
        }
        if constexpr (trailing) {
            while (!text.empty()) {
                size_t begin = text.size() - 1;
                while (begin > 0 && (static_cast<unsigned char>(text[begin]) & 0xC0) == 0x80) {
                    --begin;
                }
                if (!contains_character(set, text.substr(begin))) {
                    break;
                }
                text = text.substr(0, begin);
            }
        }
        return text;
    }

    template<bool leading, bool trailing>
    core::error_t vector_trim(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto* source = inputs.data[0].data<std::string_view>();
        const std::string_view* sets = inputs.column_count() > 1 ? inputs.data[1].data<std::string_view>() : nullptr;
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto set = sets != nullptr ? sets[row] : std::string_view{" "};
            output.set_value(row, trim_characters<leading, trailing>(source[row], set));
        });
    }

    template<bool left>
    core::error_t vector_pad(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* source = inputs.data[0].data<std::string_view>();
        const auto* lengths = inputs.data[1].data<int64_t>();
        const std::string_view* fills = inputs.column_count() > 2 ? inputs.data[2].data<std::string_view>() : nullptr;
        std::pmr::string padded{resource};
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const auto text = source[row];
            const auto fill = fills != nullptr ? fills[row] : std::string_view{" "};
            const auto length = std::max<int64_t>(lengths[row], 0);
            const auto present = character_count(text);
            if (present >= length || fill.empty()) {
                output.set_value(row, first_characters(text, length));
                return core::error_t::no_error();
            }
            const auto missing = length - present;
            const auto fill_characters = character_count(fill);
            const auto whole = missing / fill_characters;
            const auto partial = first_characters(fill, missing % fill_characters);
            if (whole > static_cast<int64_t>(max_text_size / fill.size()) ||
                text.size() + partial.size() + static_cast<size_t>(whole) * fill.size() > max_text_size) {
                return core::error_t(core::error_code_t::program_limit_exceeded,
                                     std::pmr::string{"requested length too large", resource});
            }
            padded.clear();
            if constexpr (!left) {
                padded.append(text);
            }
            for (int64_t count = 0; count < whole; ++count) {
                padded.append(fill);
            }
            padded.append(partial);
            if constexpr (left) {
                padded.append(text);
            }
            output.set_value(row, std::string_view{padded});
            return core::error_t::no_error();
        });
    }

    core::error_t vector_repeat(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* source = inputs.data[0].data<std::string_view>();
        const auto* counts = inputs.data[1].data<int64_t>();
        std::pmr::string repeated{resource};
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const auto text = source[row];
            const auto count = text.empty() ? int64_t{0} : std::max<int64_t>(counts[row], 0);
            if (count > 0 && count > static_cast<int64_t>(max_text_size / text.size())) {
                return core::error_t(core::error_code_t::program_limit_exceeded,
                                     std::pmr::string{"requested length too large", resource});
            }
            repeated.clear();
            for (int64_t done = 0; done < count; ++done) {
                repeated.append(text);
            }
            output.set_value(row, std::string_view{repeated});
            return core::error_t::no_error();
        });
    }

    core::error_t vector_replace(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* source = inputs.data[0].data<std::string_view>();
        const auto* wanted = inputs.data[1].data<std::string_view>();
        const auto* replacements = inputs.data[2].data<std::string_view>();
        std::pmr::string replaced{resource};
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const auto text = source[row];
            const auto from = wanted[row];
            if (from.empty()) {
                output.set_value(row, std::string_view{text});
                return core::error_t::no_error();
            }
            replaced.clear();
            size_t copied = 0;
            for (auto at = text.find(from); at != std::string_view::npos; at = text.find(from, copied)) {
                replaced.append(text.substr(copied, at - copied));
                replaced.append(replacements[row]);
                copied = at + from.size();
                if (replaced.size() > max_text_size) {
                    return core::error_t(core::error_code_t::program_limit_exceeded,
                                         std::pmr::string{"requested length too large", resource});
                }
            }
            replaced.append(text.substr(copied));
            output.set_value(row, std::string_view{replaced});
            return core::error_t::no_error();
        });
    }

    core::error_t vector_reverse(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto* source = inputs.data[0].data<std::string_view>();
        std::pmr::string reversed{ctx.exec_context().resource()};
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto text = source[row];
            reversed.resize(text.size());
            for (size_t at = 0; at < text.size();) {
                const auto length = character_length_at(text, at);
                std::copy_n(text.data() + at, length, reversed.data() + (text.size() - at - length));
                at += length;
            }
            output.set_value(row, std::string_view{reversed});
        });
    }

    core::error_t vector_translate(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* source = inputs.data[0].data<std::string_view>();
        const auto* from_source = inputs.data[1].data<std::string_view>();
        const auto* to_source = inputs.data[2].data<std::string_view>();
        std::pmr::string translated{resource};
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const auto text = source[row];
            const auto from = from_source[row];
            const auto to = to_source[row];
            translated.clear();
            for (size_t at = 0; at < text.size();) {
                const auto character = text.substr(at, character_length_at(text, at));
                at += character.size();
                // A character of `from` past the end of `to` is deleted.
                auto answer = character;
                size_t to_at = 0;
                for (size_t from_at = 0; from_at < from.size();) {
                    const auto candidate = from.substr(from_at, character_length_at(from, from_at));
                    const auto mapped =
                        to_at < to.size() ? to.substr(to_at, character_length_at(to, to_at)) : std::string_view{};
                    if (candidate == character) {
                        answer = mapped;
                        break;
                    }
                    from_at += candidate.size();
                    to_at += mapped.size();
                }
                translated.append(answer);
            }
            if (translated.size() > max_text_size) {
                return core::error_t(core::error_code_t::program_limit_exceeded,
                                     std::pmr::string{"requested length too large", resource});
            }
            output.set_value(row, std::string_view{translated});
            return core::error_t::no_error();
        });
    }

    core::error_t vector_overlay(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* source = inputs.data[0].data<std::string_view>();
        const auto* replacements = inputs.data[1].data<std::string_view>();
        const auto* starts = inputs.data[2].data<int64_t>();
        const int64_t* counts = inputs.column_count() > 3 ? inputs.data[3].data<int64_t>() : nullptr;
        std::pmr::string overlaid{resource};
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const auto text = source[row];
            const auto replacement = replacements[row];
            const auto start = starts[row];
            const auto count = counts != nullptr ? counts[row] : character_count(replacement);
            if (start <= 0) {
                return core::error_t(core::error_code_t::invalid_parameter,
                                     std::pmr::string{"negative substring length not allowed", resource});
            }
            if (count > std::numeric_limits<int64_t>::max() - start) {
                return core::error_t(core::error_code_t::numeric_value_out_of_range,
                                     std::pmr::string{"integer out of range", resource});
            }
            const auto head = first_characters(text, start - 1);
            const auto tail = skip_characters(text, start + count - 1);
            if (head.size() + replacement.size() + tail.size() > max_text_size) {
                return core::error_t(core::error_code_t::program_limit_exceeded,
                                     std::pmr::string{"requested length too large", resource});
            }
            overlaid.assign(head);
            overlaid.append(replacement);
            overlaid.append(tail);
            output.set_value(row, std::string_view{overlaid});
            return core::error_t::no_error();
        });
    }

    // A byte of a multi-byte character belongs to a word and keeps its case, as in upper() and lower().
    core::error_t vector_initcap(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto* source = inputs.data[0].data<std::string_view>();
        std::pmr::string capitalized{ctx.exec_context().resource()};
        return for_each_strict(inputs, output, [&](uint64_t row) {
            capitalized.assign(source[row]);
            bool in_word = false;
            for (auto& symbol : capitalized) {
                const auto byte = static_cast<unsigned char>(symbol);
                symbol = static_cast<char>(in_word ? std::tolower(byte) : std::toupper(byte));
                in_word = byte >= 0x80 || std::isalnum(byte) != 0;
            }
            output.set_value(row, std::string_view{capitalized});
        });
    }

    core::error_t vector_substr(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* source = inputs.data[0].data<std::string_view>();
        const auto* starts = inputs.data[1].data<int64_t>();
        const int64_t* lengths = inputs.column_count() > 2 ? inputs.data[2].data<int64_t>() : nullptr;
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const auto start = starts[row];
            const auto first = std::max<int64_t>(start, 1);
            auto tail = skip_characters(source[row], first - 1);
            if (lengths != nullptr) {
                const auto length = lengths[row];
                if (length < 0) {
                    return core::error_t(core::error_code_t::invalid_parameter,
                                         std::pmr::string{"negative substring length not allowed", resource});
                }
                // A start before the text takes its characters off the length.
                const auto taken = start >= 1 ? length : std::max<int64_t>(start + length, 1) - 1;
                tail = first_characters(tail, taken);
            }
            output.set_value(row, std::string_view{tail});
            return core::error_t::no_error();
        });
    }

    // A negative count leaves out that many characters of the other end.
    core::error_t vector_left(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto* source = inputs.data[0].data<std::string_view>();
        const auto* counts = inputs.data[1].data<int64_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto text = source[row];
            const auto count = counts[row];
            const auto taken = count >= 0 ? count : character_count(text) + count;
            output.set_value(row, first_characters(text, taken));
        });
    }

    core::error_t vector_right(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto* source = inputs.data[0].data<std::string_view>();
        const auto* counts = inputs.data[1].data<int64_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto text = source[row];
            const auto count = counts[row];
            const auto total = character_count(text);
            const auto skipped = count >= 0 ? total - count : -std::max(count, -total);
            output.set_value(row, skip_characters(text, skipped));
        });
    }

    core::error_t vector_strpos(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto* source = inputs.data[0].data<std::string_view>();
        const auto* wanted = inputs.data[1].data<std::string_view>();
        auto* destination = output.data<int32_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto at = source[row].find(wanted[row]);
            destination[row] = at == std::string_view::npos ? 0 : position_of(source[row], at);
        });
    }

    std::string_view nth_field(std::string_view text, std::string_view delimiter, int64_t field) noexcept {
        if (delimiter.empty()) {
            return field == 1 || field == -1 ? text : std::string_view{};
        }
        if (field < 0) {
            int64_t fields = 1;
            for (auto at = text.find(delimiter); at != std::string_view::npos;
                 at = text.find(delimiter, at + delimiter.size())) {
                ++fields;
            }
            field += fields + 1;
            if (field <= 0) {
                return {};
            }
        }
        size_t begin = 0;
        for (int64_t current = 1;; ++current) {
            const auto end = text.find(delimiter, begin);
            if (current == field) {
                return text.substr(begin, end == std::string_view::npos ? end : end - begin);
            }
            if (end == std::string_view::npos) {
                return {};
            }
            begin = end + delimiter.size();
        }
    }

    core::error_t vector_split_part(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto* source = inputs.data[0].data<std::string_view>();
        const auto* delimiters = inputs.data[1].data<std::string_view>();
        const auto* fields = inputs.data[2].data<int64_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            if (fields[row] == 0) {
                return core::error_t(
                    core::error_code_t::invalid_parameter,
                    std::pmr::string{"field position must not be zero", ctx.exec_context().resource()});
            }
            output.set_value(row, nth_field(source[row], delimiters[row], fields[row]));
            return core::error_t::no_error();
        });
    }

    core::error_t vector_starts_with(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto* source = inputs.data[0].data<std::string_view>();
        const auto* prefixes = inputs.data[1].data<std::string_view>();
        auto* destination = output.data<bool>();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            destination[row] = source[row].starts_with(prefixes[row]);
        });
    }

    core::error_t vector_char_length(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto* source = inputs.data[0].data<std::string_view>();
        auto* destination = output.data<int32_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            destination[row] = static_cast<int32_t>(character_count(source[row]));
        });
    }

    core::error_t vector_octet_length(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto* source = inputs.data[0].data<std::string_view>();
        auto* destination = output.data<int32_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            destination[row] = static_cast<int32_t>(source[row].size());
        });
    }

    core::error_t vector_bit_length(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto* source = inputs.data[0].data<std::string_view>();
        auto* destination = output.data<int32_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const auto size = source[row].size();
            if (size > static_cast<size_t>(std::numeric_limits<int32_t>::max() / 8)) {
                return core::error_t(core::error_code_t::numeric_value_out_of_range,
                                     std::pmr::string{"integer out of range", ctx.exec_context().resource()});
            }
            destination[row] = static_cast<int32_t>(size * 8);
            return core::error_t::no_error();
        });
    }

    constexpr uint32_t max_code_point = 0x10FFFF;
    constexpr bool is_high_surrogate(uint32_t code_point) noexcept {
        return code_point >= 0xD800 && code_point <= 0xDBFF;
    }
    constexpr bool is_low_surrogate(uint32_t code_point) noexcept {
        return code_point >= 0xDC00 && code_point <= 0xDFFF;
    }

    void append_code_point(uint32_t code_point, std::pmr::string* text) {
        const auto continuation = [&](unsigned shift) {
            text->push_back(static_cast<char>(0x80 | ((code_point >> shift) & 0x3F)));
        };
        if (code_point < 0x80) {
            text->push_back(static_cast<char>(code_point));
        } else if (code_point < 0x800) {
            text->push_back(static_cast<char>(0xC0 | (code_point >> 6)));
            continuation(0);
        } else if (code_point < 0x10000) {
            text->push_back(static_cast<char>(0xE0 | (code_point >> 12)));
            continuation(6);
            continuation(0);
        } else {
            text->push_back(static_cast<char>(0xF0 | (code_point >> 18)));
            continuation(12);
            continuation(6);
            continuation(0);
        }
    }

    core::error_t vector_ascii(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto* source = inputs.data[0].data<std::string_view>();
        auto* destination = output.data<int32_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto text = source[row];
            if (text.empty()) {
                destination[row] = 0;
                return;
            }
            const auto length = character_length_at(text, 0);
            auto code_point = static_cast<uint32_t>(static_cast<unsigned char>(text[0]));
            if (length > 1) {
                code_point &= 0xFFu >> (length + 1);
            }
            for (size_t at = 1; at < length; ++at) {
                code_point = (code_point << 6) | (static_cast<unsigned char>(text[at]) & 0x3Fu);
            }
            destination[row] = static_cast<int32_t>(code_point);
        });
    }

    core::error_t vector_chr(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* source = inputs.data[0].data<int64_t>();
        std::pmr::string character{resource};
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const auto value = source[row];
            if (value < 0) {
                return core::error_t(core::error_code_t::invalid_parameter,
                                     std::pmr::string{"character number must be positive", resource});
            }
            if (value == 0) {
                return core::error_t(core::error_code_t::program_limit_exceeded,
                                     std::pmr::string{"null character not permitted", resource});
            }
            if (value > max_code_point) {
                return core::error_t(core::error_code_t::program_limit_exceeded,
                                     std::pmr::string{"requested character too large for encoding", resource});
            }
            const auto code_point = static_cast<uint32_t>(value);
            if (is_high_surrogate(code_point) || is_low_surrogate(code_point)) {
                return core::error_t(core::error_code_t::program_limit_exceeded,
                                     std::pmr::string{"requested character not valid for encoding", resource});
            }
            character.clear();
            append_code_point(code_point, &character);
            output.set_value(row, std::string_view{character});
            return core::error_t::no_error();
        });
    }

    // Reads the escape that follows the backslash at `*at` and moves past it: XXXX, +XXXXXX, uXXXX or UXXXXXXXX.
    bool read_unicode_escape(std::string_view text, size_t* at, uint32_t* code_point) noexcept {
        size_t begin = *at + 1;
        size_t digits = 4;
        if (begin < text.size() && text[begin] == '+') {
            ++begin;
            digits = 6;
        } else if (begin < text.size() && text[begin] == 'u') {
            ++begin;
        } else if (begin < text.size() && text[begin] == 'U') {
            ++begin;
            digits = 8;
        }
        if (text.size() < begin + digits) {
            return false;
        }
        const auto* first = text.data() + begin;
        const auto parsed = std::from_chars(first, first + digits, *code_point, 16);
        if (parsed.ec != std::errc{} || parsed.ptr != first + digits) {
            return false;
        }
        *at = begin + digits;
        return true;
    }

    core::error_t vector_unistr(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* source = inputs.data[0].data<std::string_view>();
        std::pmr::string decoded{resource};
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const auto text = source[row];
            decoded.clear();
            for (size_t at = 0; at < text.size();) {
                if (text[at] != '\\') {
                    decoded.push_back(text[at]);
                    ++at;
                    continue;
                }
                if (at + 1 < text.size() && text[at + 1] == '\\') {
                    decoded.push_back('\\');
                    at += 2;
                    continue;
                }
                uint32_t code_point = 0;
                if (!read_unicode_escape(text, &at, &code_point)) {
                    return core::error_t(core::error_code_t::invalid_parameter,
                                         std::pmr::string{"invalid Unicode escape", resource});
                }
                if (code_point == 0 || code_point > max_code_point) {
                    return core::error_t(core::error_code_t::invalid_parameter,
                                         std::pmr::string{"invalid Unicode code point", resource});
                }
                if (is_high_surrogate(code_point)) {
                    uint32_t low = 0;
                    if (at >= text.size() || text[at] != '\\' || !read_unicode_escape(text, &at, &low) ||
                        !is_low_surrogate(low)) {
                        return core::error_t(core::error_code_t::invalid_parameter,
                                             std::pmr::string{"invalid Unicode surrogate pair", resource});
                    }
                    code_point = 0x10000 + ((code_point - 0xD800) << 10) + (low - 0xDC00);
                } else if (is_low_surrogate(code_point)) {
                    return core::error_t(core::error_code_t::invalid_parameter,
                                         std::pmr::string{"invalid Unicode surrogate pair", resource});
                }
                append_code_point(code_point, &decoded);
            }
            output.set_value(row, std::string_view{decoded});
            return core::error_t::no_error();
        });
    }

    core::error_t vector_md5(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        constexpr std::string_view digits = "0123456789abcdef";
        const auto* source = inputs.data[0].data<std::string_view>();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            boost::uuids::detail::md5 hash;
            hash.process_bytes(source[row].data(), source[row].size());
            boost::uuids::detail::md5::digest_type digest;
            hash.get_digest(digest);
            std::array<char, 32> hex;
            for (size_t at = 0; at < hex.size() / 2; ++at) {
                hex[at * 2] = digits[digest[at] >> 4];
                hex[at * 2 + 1] = digits[digest[at] & 0x0F];
            }
            output.set_value(row, std::string_view{hex.data(), hex.size()});
        });
    }

    // The digits of the two's complement of the argument's own width.
    template<typename Integer, int base>
    core::error_t vector_to_base(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        using unsigned_t = std::make_unsigned_t<Integer>;
        const auto* source = inputs.data[0].data<Integer>();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            std::array<char, sizeof(Integer) * 8> digits;
            const auto written =
                std::to_chars(digits.data(), digits.data() + digits.size(), static_cast<unsigned_t>(source[row]), base);
            assert(written.ec == std::errc{});
            output.set_value(row, std::string_view{digits.data(), static_cast<size_t>(written.ptr - digits.data())});
        });
    }

    void quote_literal(std::string_view text, std::pmr::string* quoted) {
        quoted->clear();
        if (text.find('\\') != std::string_view::npos) {
            quoted->push_back('E');
        }
        quoted->push_back('\'');
        for (const char symbol : text) {
            if (symbol == '\'' || symbol == '\\') {
                quoted->push_back(symbol);
            }
            quoted->push_back(symbol);
        }
        quoted->push_back('\'');
    }

    template<bool nullable>
    core::error_t vector_quote(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto& strings = inputs.data[0];
        const auto* source = strings.data<std::string_view>();
        std::pmr::string quoted{ctx.exec_context().resource()};
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!strings.is_null(row)) {
                quote_literal(source[row], &quoted);
                output.set_value(row, std::string_view{quoted});
            } else if constexpr (nullable) {
                output.set_value(row, std::string_view{"NULL"});
            } else {
                output.set_null(row, true);
            }
        }
        return core::error_t::no_error();
    }

    class regexp_search_state_t final : public kernel_state {
    public:
        explicit regexp_search_state_t(std::pmr::memory_resource* resource)
            : pattern(resource)
            , groups(resource) {}

        core::error_t load(std::pmr::memory_resource* resource,
                           std::string_view wanted,
                           const core::regex_options_t& wanted_options) {
            if (compiled.has_value() && options == wanted_options && pattern == wanted) {
                return core::error_t::no_error();
            }
            auto result = core::regex_t::compile(resource, wanted, wanted_options);
            if (result.has_error()) {
                return result.error();
            }
            compiled.emplace(std::move(result.value()));
            pattern.assign(wanted);
            options = wanted_options;
            return core::error_t::no_error();
        }

        // The next match at `*start` or later, left in `groups`; moves `*start` past it.
        bool next(std::string_view subject, size_t* start) {
            if (*start > subject.size() || !compiled->find(subject, *start, groups)) {
                return false;
            }
            const auto begin = static_cast<size_t>(groups[0].data() - subject.data());
            const auto end = begin + groups[0].size();
            *start = end;
            if (begin == end) {
                *start += end < subject.size() ? character_length_at(subject, end) : 1;
            }
            return true;
        }

        std::optional<core::regex_t> compiled;
        std::pmr::string pattern;
        core::regex_options_t options;
        std::pmr::vector<std::string_view> groups;
    };

    core::result_wrapper_t<kernel_state_ptr> init_regexp_search(kernel_context& ctx, kernel_init_args) {
        return kernel_state_ptr{std::make_unique<regexp_search_state_t>(ctx.exec_context().resource())};
    }

    enum class regexp_search_t
    {
        count,
        instr,
        substr
    };

    // regexp_count(string, pattern [, start [, flags]])
    // regexp_instr(string, pattern [, start [, N [, endoption [, flags [, subexpr]]]]])
    // regexp_substr(string, pattern [, start [, N [, flags [, subexpr]]]])
    template<regexp_search_t search>
    core::error_t vector_regexp_search(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        constexpr size_t absent = SIZE_MAX;
        constexpr size_t occurrence_column = search == regexp_search_t::count ? absent : 3;
        constexpr size_t end_column = search == regexp_search_t::instr ? 4 : absent;
        constexpr size_t flags_column = search == regexp_search_t::count ? 3 : search == regexp_search_t::instr ? 5 : 4;
        constexpr size_t group_column = search == regexp_search_t::count ? absent : flags_column + 1;

        auto* resource = ctx.exec_context().resource();
        const auto integers = [&inputs](size_t column) -> const int64_t* {
            return column < inputs.column_count() ? inputs.data[column].data<int64_t>() : nullptr;
        };
        const auto* subjects = inputs.data[0].data<std::string_view>();
        const auto* patterns = inputs.data[1].data<std::string_view>();
        const auto* starts = integers(2);
        const auto* occurrences = integers(occurrence_column);
        const auto* end_options = integers(end_column);
        const auto* group_numbers = integers(group_column);
        const std::string_view* flag_values =
            flags_column < inputs.column_count() ? inputs.data[flags_column].data<std::string_view>() : nullptr;

        auto* state = static_cast<regexp_search_state_t*>(ctx.state());
        assert(state && "regexp search kernel was not initialized");

        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const int64_t start = starts != nullptr ? starts[row] : 1;
            const int64_t occurrence = occurrences != nullptr ? occurrences[row] : 1;
            const int64_t end_option = end_options != nullptr ? end_options[row] : 0;
            const int64_t group = group_numbers != nullptr ? group_numbers[row] : 0;
            if (start <= 0) {
                return invalid_value(resource, "start", start);
            }
            if (occurrence <= 0) {
                return invalid_value(resource, "n", occurrence);
            }
            if (end_option != 0 && end_option != 1) {
                return invalid_value(resource, "endoption", end_option);
            }
            if (group < 0) {
                return invalid_value(resource, "subexpr", group);
            }
            pg_regex_flags_t flags;
            if (flag_values != nullptr) {
                RETURN_IF_ERROR(parse_pg_regex_flags(resource, flag_values[row], &flags));
                if (flags.global) {
                    return core::error_t(
                        core::error_code_t::invalid_parameter,
                        std::pmr::string{"a regexp search function does not support the \"global\" option", resource});
                }
            }
            RETURN_IF_ERROR(state->load(resource, patterns[row], flags.options));

            const auto subject = subjects[row];
            auto from = byte_offset_of(subject, start - 1);
            if constexpr (search == regexp_search_t::count) {
                state->groups.resize(1);
                int32_t matches = 0;
                while (state->next(subject, &from)) {
                    ++matches;
                }
                output.data<int32_t>()[row] = matches;
            } else {
                bool found = static_cast<uint64_t>(group) <= state->compiled->capturing_groups();
                const auto index = found ? static_cast<size_t>(group) : size_t{0};
                state->groups.resize(index + 1);
                for (int64_t seen = 0; found && seen < occurrence; ++seen) {
                    found = state->next(subject, &from);
                }
                const auto match = found ? state->groups[index] : std::string_view{};
                found = found && (index == 0 || match.data() != nullptr);
                if constexpr (search == regexp_search_t::substr) {
                    if (found) {
                        output.set_value(row, std::string_view{match});
                    } else {
                        output.set_null(row, true);
                    }
                } else {
                    int32_t position = 0;
                    if (found) {
                        const auto begin = static_cast<size_t>(match.data() - subject.data());
                        position = position_of(subject, end_option == 1 ? begin + match.size() : begin);
                    }
                    output.data<int32_t>()[row] = position;
                }
            }
            return core::error_t::no_error();
        });
    }

    // NULL arguments are left out.
    core::error_t vector_concat(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        std::pmr::string joined{resource};
        for (uint64_t row = 0; row < inputs.size(); row++) {
            joined.clear();
            for (const auto& column : inputs.data) {
                if (!column.is_null(row)) {
                    joined.append(column.data<std::string_view>()[row]);
                }
            }
            if (joined.size() > max_text_size) {
                return core::error_t(core::error_code_t::program_limit_exceeded,
                                     std::pmr::string{"requested length too large", resource});
            }
            output.set_value(row, std::string_view{joined});
        }
        return core::error_t::no_error();
    }

    core::error_t vector_textcat(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* heads = inputs.data[0].data<std::string_view>();
        const auto* tails = inputs.data[1].data<std::string_view>();
        auto* heap = static_cast<string_vector_buffer_t*>(output.auxiliary().get());
        auto* rows = output.data<std::string_view>();
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const auto head = heads[row];
            const auto tail = tails[row];
            const auto size = head.size() + tail.size();
            if (size > max_text_size) {
                return core::error_t(core::error_code_t::program_limit_exceeded,
                                     std::pmr::string{"requested length too large", resource});
            }
            auto* joined = reinterpret_cast<char*>(heap->empty_string(size));
            std::copy(tail.begin(), tail.end(), std::copy(head.begin(), head.end(), joined));
            rows[row] = std::string_view{joined, size};
            output.set_null(row, false);
            return core::error_t::no_error();
        });
    }

    // NULL arguments are left out with their separator; a NULL separator answers NULL.
    core::error_t vector_concat_ws(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto& separators = inputs.data[0];
        std::pmr::string joined{resource};
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (separators.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            const auto separator = separators.data<std::string_view>()[row];
            joined.clear();
            bool first = true;
            for (size_t column = 1; column < inputs.column_count(); ++column) {
                if (inputs.data[column].is_null(row)) {
                    continue;
                }
                if (!first) {
                    joined.append(separator);
                }
                first = false;
                joined.append(inputs.data[column].data<std::string_view>()[row]);
            }
            if (joined.size() > max_text_size) {
                return core::error_t(core::error_code_t::program_limit_exceeded,
                                     std::pmr::string{"requested length too large", resource});
            }
            output.set_value(row, std::string_view{joined});
        }
        return core::error_t::no_error();
    }

    // PostgreSQL's quote_identifier: lower-case letters, digits and underscores need no quotes, unless they spell a
    // keyword that is reserved to some extent.
    bool is_quoted_keyword(std::string_view name) {
        constexpr int UNRESERVED_KEYWORD = 0;
        constexpr int COL_NAME_KEYWORD = 1;
        constexpr int TYPE_FUNC_NAME_KEYWORD = 2;
        constexpr int RESERVED_KEYWORD = 3;
        struct keyword_t {
            std::string_view name;
            int category;
        };
        static constexpr keyword_t keywords[] = {
#define PG_KEYWORD(word, value, category) {word, category},
#include <components/sql/parser/kwlist.h>
#undef PG_KEYWORD
        };
        return std::any_of(std::begin(keywords), std::end(keywords), [name](const keyword_t& keyword) {
            return keyword.category != UNRESERVED_KEYWORD && keyword.name == name;
        });
    }

    void append_identifier(std::string_view name, std::pmr::string* text) {
        bool safe = !name.empty() && ((name.front() >= 'a' && name.front() <= 'z') || name.front() == '_');
        for (const char symbol : name) {
            safe = safe && ((symbol >= 'a' && symbol <= 'z') || (symbol >= '0' && symbol <= '9') || symbol == '_');
        }
        if (safe && !is_quoted_keyword(name)) {
            text->append(name);
            return;
        }
        text->push_back('"');
        for (const char symbol : name) {
            if (symbol == '"') {
                text->push_back(symbol);
            }
            text->push_back(symbol);
        }
        text->push_back('"');
    }

    core::error_t vector_quote_ident(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto* source = inputs.data[0].data<std::string_view>();
        std::pmr::string quoted{ctx.exec_context().resource()};
        return for_each_strict(inputs, output, [&](uint64_t row) {
            quoted.clear();
            append_identifier(source[row], &quoted);
            output.set_value(row, std::string_view{quoted});
        });
    }

    // One %[position$][-][width]type of a format string. A negative position takes the next argument.
    struct format_specifier_t {
        int64_t position{-1};
        int64_t width{0};
        // The argument the width is read from: the next one when 0, no argument when negative
        int64_t width_position{-1};
        bool left{false};
        char type{0};
    };

    // The digits at `*at`, moved past; -1 when there is none.
    bool read_number(std::string_view text, size_t* at, int64_t* number) noexcept {
        *number = -1;
        if (*at >= text.size() || text[*at] < '0' || text[*at] > '9') {
            return true;
        }
        int32_t parsed = 0;
        const auto result = std::from_chars(text.data() + *at, text.data() + text.size(), parsed);
        if (result.ec != std::errc{}) {
            return false;
        }
        *at = static_cast<size_t>(result.ptr - text.data());
        *number = parsed;
        return true;
    }

    // Reads the specifier after the '%' at `*at` and moves past it.
    core::error_t read_specifier(std::pmr::memory_resource* resource,
                                 std::string_view text,
                                 size_t* at,
                                 format_specifier_t* specifier) {
        ++*at;
        int64_t number = -1;
        bool in_range = read_number(text, at, &number);
        bool has_width = false;
        if (number >= 0) {
            if (*at < text.size() && text[*at] == '$') {
                ++*at;
                specifier->position = number;
            } else {
                specifier->width = number;
                has_width = true;
            }
        }
        if (!has_width && in_range) {
            while (*at < text.size() && text[*at] == '-') {
                specifier->left = true;
                ++*at;
            }
            if (*at < text.size() && text[*at] == '*') {
                ++*at;
                in_range = read_number(text, at, &number);
                specifier->width_position = 0;
                if (number >= 0) {
                    if (*at >= text.size() || text[*at] != '$') {
                        return core::error_t(
                            core::error_code_t::invalid_parameter,
                            std::pmr::string{"width argument position must be ended by \"$\"", resource});
                    }
                    ++*at;
                    specifier->width_position = number;
                }
                if (number == 0) {
                    specifier->position = 0;
                }
            } else {
                in_range = read_number(text, at, &number);
                specifier->width = std::max<int64_t>(number, 0);
            }
        }
        if (!in_range) {
            return core::error_t(core::error_code_t::numeric_value_out_of_range,
                                 std::pmr::string{"number is out of range", resource});
        }
        if (specifier->position == 0) {
            return core::error_t(
                core::error_code_t::invalid_parameter,
                std::pmr::string{"format specifies argument 0, but arguments are numbered from 1", resource});
        }
        if (*at >= text.size()) {
            return core::error_t(core::error_code_t::invalid_parameter,
                                 std::pmr::string{"unterminated format() type specifier", resource});
        }
        specifier->type = text[*at];
        ++*at;
        if (specifier->type != 's' && specifier->type != 'I' && specifier->type != 'L') {
            std::pmr::string message{"unrecognized format() type specifier \"", resource};
            message.push_back(specifier->type);
            message.push_back('"');
            return core::error_t(core::error_code_t::invalid_parameter, std::move(message));
        }
        return core::error_t::no_error();
    }

    void append_padded(std::string_view value, int64_t width, bool left, std::pmr::string* text) {
        const auto missing = std::max<int64_t>(width - character_count(value), 0);
        if (!left) {
            text->append(static_cast<size_t>(missing), ' ');
        }
        text->append(value);
        if (left) {
            text->append(static_cast<size_t>(missing), ' ');
        }
    }

    core::error_t vector_format(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto& formats = inputs.data[0];
        std::pmr::string formatted{resource};
        std::pmr::string rendered{resource};
        const auto argument_count = static_cast<int64_t>(inputs.column_count()) - 1;
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (formats.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            const auto text = formats.data<std::string_view>()[row];
            formatted.clear();
            int64_t argument = 0;
            for (size_t at = 0; at < text.size();) {
                if (text[at] != '%') {
                    formatted.push_back(text[at]);
                    ++at;
                    continue;
                }
                if (at + 1 < text.size() && text[at + 1] == '%') {
                    formatted.push_back('%');
                    at += 2;
                    continue;
                }
                format_specifier_t specifier;
                RETURN_IF_ERROR(read_specifier(resource, text, &at, &specifier));
                if (specifier.width_position >= 0) {
                    argument = specifier.width_position > 0 ? specifier.width_position : argument + 1;
                    if (argument > argument_count) {
                        return core::error_t(core::error_code_t::invalid_parameter,
                                             std::pmr::string{"too few arguments for format()", resource});
                    }
                    const auto& widths = inputs.data[static_cast<size_t>(argument)];
                    if (!widths.is_null(row)) {
                        const auto written = widths.data<std::string_view>()[row];
                        int32_t width = 0;
                        const auto parsed = std::from_chars(written.data(), written.data() + written.size(), width);
                        if (parsed.ec != std::errc{} || parsed.ptr != written.data() + written.size()) {
                            std::pmr::string message{"invalid width for format(): \"", resource};
                            message.append(written);
                            message.push_back('"');
                            return core::error_t(core::error_code_t::invalid_text_representation, std::move(message));
                        }
                        specifier.width = width;
                        if (specifier.width < 0) {
                            specifier.left = true;
                            specifier.width = -specifier.width;
                        }
                    }
                }
                argument = specifier.position > 0 ? specifier.position : argument + 1;
                if (argument > argument_count) {
                    return core::error_t(core::error_code_t::invalid_parameter,
                                         std::pmr::string{"too few arguments for format()", resource});
                }
                if (specifier.width > static_cast<int64_t>(max_text_size)) {
                    return core::error_t(core::error_code_t::program_limit_exceeded,
                                         std::pmr::string{"requested length too large", resource});
                }
                const auto& values = inputs.data[static_cast<size_t>(argument)];
                const bool is_null = values.is_null(row);
                const auto value = is_null ? std::string_view{} : values.data<std::string_view>()[row];
                rendered.clear();
                if (specifier.type == 's') {
                    append_padded(value, specifier.width, specifier.left, &formatted);
                } else if (specifier.type == 'L') {
                    if (is_null) {
                        rendered.append("NULL");
                    } else {
                        quote_literal(value, &rendered);
                    }
                    append_padded(rendered, specifier.width, specifier.left, &formatted);
                } else {
                    if (is_null) {
                        return core::error_t(
                            core::error_code_t::null_value_not_allowed,
                            std::pmr::string{"null values cannot be formatted as an SQL identifier", resource});
                    }
                    append_identifier(value, &rendered);
                    append_padded(rendered, specifier.width, specifier.left, &formatted);
                }
                if (formatted.size() > max_text_size) {
                    return core::error_t(core::error_code_t::program_limit_exceeded,
                                         std::pmr::string{"requested length too large", resource});
                }
            }
            output.set_value(row, std::string_view{formatted});
        }
        return core::error_t::no_error();
    }

    core::error_t vector_client_encoding(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        for (uint64_t row = 0; row < inputs.size(); row++) {
            output.set_value(row, std::string_view{"UTF8"});
        }
        return core::error_t::no_error();
    }

    // The elements of one text[]: a list of a vector.
    class list_writer_t {
    public:
        list_writer_t(vector_t* output, uint64_t row)
            : output_(output)
            , row_(row)
            , buffer_(static_cast<list_vector_buffer_t*>(output->auxiliary().get()))
            , offset_(buffer_->size()) {}

        void append(std::string_view element) {
            grow();
            output_->entry().set_value(offset_ + length_, element);
            ++length_;
        }

        void append_null() {
            grow();
            output_->entry().set_null(offset_ + length_, true);
            ++length_;
        }

        void finish() {
            buffer_->set_size(offset_ + length_);
            output_->data<list_entry_t>()[row_] = list_entry_t{offset_, length_};
            output_->set_null(row_, false);
        }

    private:
        void grow() {
            const auto needed = offset_ + length_ + 1;
            if (needed > buffer_->capacity()) {
                buffer_->reserve(std::max(needed, buffer_->capacity() * 2));
            }
        }

        vector_t* output_;
        uint64_t row_;
        list_vector_buffer_t* buffer_;
        uint64_t offset_;
        uint64_t length_{0};
    };

    // Calls `append` for every field of `text`; `delimiter` null: every character is a field.
    template<typename Append>
    void split_fields(std::string_view text, const std::string_view* delimiter, Append&& append) {
        if (text.empty()) {
            return;
        }
        if (delimiter == nullptr) {
            for (size_t at = 0; at < text.size();) {
                const auto length = character_length_at(text, at);
                append(text.substr(at, length));
                at += length;
            }
            return;
        }
        if (delimiter->empty()) {
            append(text);
            return;
        }
        size_t begin = 0;
        for (auto end = text.find(*delimiter); end != std::string_view::npos; end = text.find(*delimiter, begin)) {
            append(text.substr(begin, end - begin));
            begin = end + delimiter->size();
        }
        append(text.substr(begin));
    }

    // string_to_array(string, delimiter [, null_string]): a NULL delimiter splits into characters.
    core::error_t vector_string_to_array(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& strings = inputs.data[0];
        const auto& delimiters = inputs.data[1];
        const bool has_null_string = inputs.column_count() > 2;
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (strings.is_null(row)) {
                output.set_null(row, true);
                continue;
            }
            const auto* delimiter = delimiters.is_null(row) ? nullptr : delimiters.data<std::string_view>() + row;
            const auto* null_string = has_null_string && !inputs.data[2].is_null(row)
                                          ? inputs.data[2].data<std::string_view>() + row
                                          : nullptr;
            list_writer_t writer(&output, row);
            split_fields(strings.data<std::string_view>()[row], delimiter, [&](std::string_view field) {
                if (null_string != nullptr && field == *null_string) {
                    writer.append_null();
                } else {
                    writer.append(field);
                }
            });
            writer.finish();
        }
        return core::error_t::no_error();
    }

    bool is_identifier_start(char symbol) noexcept {
        const auto byte = static_cast<unsigned char>(symbol);
        return (byte >= 'a' && byte <= 'z') || (byte >= 'A' && byte <= 'Z') || byte == '_' || byte >= 0x80;
    }

    bool is_identifier_part(char symbol) noexcept {
        return is_identifier_start(symbol) || (symbol >= '0' && symbol <= '9') || symbol == '$';
    }

    // parse_ident(string [, strict]): PostgreSQL's; an unquoted name is folded to lower case.
    core::error_t vector_parse_ident(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        constexpr std::string_view spaces = " \t\n\r\f\v";
        auto* resource = ctx.exec_context().resource();
        const auto* source = inputs.data[0].data<std::string_view>();
        const bool* stricts = inputs.column_count() > 1 ? inputs.data[1].data<bool>() : nullptr;
        std::pmr::string name{resource};
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const auto text = source[row];
            const bool strict = stricts == nullptr || stricts[row];
            const auto skip_spaces = [&](size_t at) {
                return std::min(text.find_first_not_of(spaces, at), text.size());
            };
            const auto invalid = [&]() {
                std::pmr::string message{"string is not a valid identifier: \"", resource};
                message.append(text);
                message.push_back('"');
                return message;
            };
            list_writer_t writer(&output, row);
            size_t at = skip_spaces(0);
            while (true) {
                name.clear();
                if (at < text.size() && text[at] == '"') {
                    ++at;
                    bool closed = false;
                    while (at < text.size() && !closed) {
                        if (text[at] != '"') {
                            name.push_back(text[at]);
                        } else if (at + 1 < text.size() && text[at + 1] == '"') {
                            name.push_back('"');
                            ++at;
                        } else {
                            closed = true;
                        }
                        ++at;
                    }
                    if (!closed || name.empty()) {
                        return core::error_t(core::error_code_t::invalid_parameter, invalid());
                    }
                } else if (at < text.size() && is_identifier_start(text[at])) {
                    while (at < text.size() && is_identifier_part(text[at])) {
                        const char symbol = text[at];
                        name.push_back(symbol >= 'A' && symbol <= 'Z' ? static_cast<char>(symbol - 'A' + 'a') : symbol);
                        ++at;
                    }
                } else {
                    return core::error_t(core::error_code_t::invalid_parameter, invalid());
                }
                writer.append(name);
                at = skip_spaces(at);
                if (at < text.size() && text[at] == '.') {
                    at = skip_spaces(at + 1);
                    continue;
                }
                if (at < text.size() && strict) {
                    return core::error_t(core::error_code_t::invalid_parameter, invalid());
                }
                break;
            }
            writer.finish();
            return core::error_t::no_error();
        });
    }

    // The flags of the functions of one match or of every match: those that take no 'g' refuse it.
    core::error_t load_pattern(std::pmr::memory_resource* resource,
                               std::string_view pattern,
                               const std::string_view* letters,
                               bool global_allowed,
                               regexp_search_state_t* state,
                               bool* global) {
        pg_regex_flags_t flags;
        if (letters != nullptr) {
            RETURN_IF_ERROR(parse_pg_regex_flags(resource, *letters, &flags));
        }
        if (flags.global && !global_allowed) {
            return core::error_t(core::error_code_t::invalid_parameter,
                                 std::pmr::string{"the function does not support the \"global\" option", resource});
        }
        *global = flags.global;
        return state->load(resource, pattern, flags.options);
    }

    // The groups of the match `state` found, or the match itself when the pattern has none.
    void append_groups(const regexp_search_state_t& state, vector_t* output, uint64_t row) {
        list_writer_t writer(output, row);
        if (state.groups.size() == 1) {
            writer.append(state.groups[0]);
        }
        for (size_t group = 1; group < state.groups.size(); ++group) {
            if (state.groups[group].data() == nullptr) {
                writer.append_null();
            } else {
                writer.append(state.groups[group]);
            }
        }
        writer.finish();
    }

    core::error_t vector_regexp_match(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* subjects = inputs.data[0].data<std::string_view>();
        const auto* patterns = inputs.data[1].data<std::string_view>();
        const std::string_view* flags = inputs.column_count() > 2 ? inputs.data[2].data<std::string_view>() : nullptr;
        auto* state = static_cast<regexp_search_state_t*>(ctx.state());
        assert(state && "regexp_match kernel was not initialized");
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            bool global = false;
            RETURN_IF_ERROR(
                load_pattern(resource, patterns[row], flags != nullptr ? flags + row : nullptr, false, state, &global));
            state->groups.resize(state->compiled->capturing_groups() + 1);
            size_t from = 0;
            if (state->next(subjects[row], &from)) {
                append_groups(*state, &output, row);
            } else {
                output.set_null(row, true);
            }
            return core::error_t::no_error();
        });
    }

    // Calls `append` for every piece of `subject` between two matches. An empty match at either end of the subject,
    // or right after the previous match, splits nothing.
    template<typename Append>
    void split_matches(regexp_search_state_t& state, std::string_view subject, Append&& append) {
        state.groups.resize(1);
        size_t from = 0;
        size_t begin = 0;
        size_t previous_end = 0;
        while (state.next(subject, &from)) {
            const auto match_begin = static_cast<size_t>(state.groups[0].data() - subject.data());
            const auto match_end = match_begin + state.groups[0].size();
            if (match_begin < subject.size() && match_end > previous_end) {
                append(subject.substr(begin, match_begin - begin));
                begin = match_end;
            }
            previous_end = match_end;
        }
        append(subject.substr(begin));
    }

    core::error_t vector_regexp_split_to_array(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* subjects = inputs.data[0].data<std::string_view>();
        const auto* patterns = inputs.data[1].data<std::string_view>();
        const std::string_view* flags = inputs.column_count() > 2 ? inputs.data[2].data<std::string_view>() : nullptr;
        auto* state = static_cast<regexp_search_state_t*>(ctx.state());
        assert(state && "regexp_split_to_array kernel was not initialized");
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            bool global = false;
            RETURN_IF_ERROR(
                load_pattern(resource, patterns[row], flags != nullptr ? flags + row : nullptr, false, state, &global));
            list_writer_t writer(&output, row);
            split_matches(*state, subjects[row], [&](std::string_view piece) { writer.append(piece); });
            writer.finish();
            return core::error_t::no_error();
        });
    }

    // The rows an expand kernel answers, packed into chunks of one column.
    class row_writer_t {
    public:
        row_writer_t(std::pmr::memory_resource* resource,
                     const complex_logical_type& type,
                     std::pmr::vector<data_chunk_t>* outputs)
            : resource_(resource)
            , types_(resource)
            , outputs_(outputs) {
            types_.push_back(type);
        }

        template<typename Write>
        void append(Write&& write) {
            if (outputs_->empty() || outputs_->back().size() == DEFAULT_VECTOR_CAPACITY) {
                outputs_->emplace_back(resource_, types_, DEFAULT_VECTOR_CAPACITY);
                outputs_->back().set_cardinality(0);
            }
            auto& chunk = outputs_->back();
            const auto row = chunk.size();
            write(chunk.data[0], row);
            chunk.set_cardinality(row + 1);
        }

        void append_text(std::string_view value) {
            append([value](vector_t& output, uint64_t row) { output.set_value(row, std::string_view{value}); });
        }

    private:
        std::pmr::memory_resource* resource_;
        std::pmr::vector<complex_logical_type> types_;
        std::pmr::vector<data_chunk_t>* outputs_;
    };

    core::error_t
    expand_string_to_table(kernel_context& ctx, const data_chunk_t& inputs, std::pmr::vector<data_chunk_t>& outputs) {
        const auto& strings = inputs.data[0];
        const auto& delimiters = inputs.data[1];
        if (strings.is_null(0)) {
            return core::error_t::no_error();
        }
        const auto* delimiter = delimiters.is_null(0) ? nullptr : delimiters.data<std::string_view>();
        const auto* null_string =
            inputs.column_count() > 2 && !inputs.data[2].is_null(0) ? inputs.data[2].data<std::string_view>() : nullptr;
        row_writer_t rows(ctx.exec_context().resource(), logical_type::TEXT, &outputs);
        split_fields(strings.data<std::string_view>()[0], delimiter, [&](std::string_view field) {
            if (null_string != nullptr && field == *null_string) {
                rows.append([](vector_t& output, uint64_t row) { output.set_null(row, true); });
            } else {
                rows.append_text(field);
            }
        });
        return core::error_t::no_error();
    }

    core::error_t expand_regexp_split_to_table(kernel_context& ctx,
                                               const data_chunk_t& inputs,
                                               std::pmr::vector<data_chunk_t>& outputs) {
        auto* resource = ctx.exec_context().resource();
        if (row_contains_null(inputs, 0)) {
            return core::error_t::no_error();
        }
        const auto* flags = inputs.column_count() > 2 ? inputs.data[2].data<std::string_view>() : nullptr;
        regexp_search_state_t state{resource};
        bool global = false;
        RETURN_IF_ERROR(
            load_pattern(resource, inputs.data[1].data<std::string_view>()[0], flags, false, &state, &global));
        row_writer_t rows(resource, logical_type::TEXT, &outputs);
        split_matches(state, inputs.data[0].data<std::string_view>()[0], [&](std::string_view piece) {
            rows.append_text(piece);
        });
        return core::error_t::no_error();
    }

    core::error_t
    expand_regexp_matches(kernel_context& ctx, const data_chunk_t& inputs, std::pmr::vector<data_chunk_t>& outputs) {
        auto* resource = ctx.exec_context().resource();
        if (row_contains_null(inputs, 0)) {
            return core::error_t::no_error();
        }
        const auto* flags = inputs.column_count() > 2 ? inputs.data[2].data<std::string_view>() : nullptr;
        regexp_search_state_t state{resource};
        bool global = false;
        RETURN_IF_ERROR(
            load_pattern(resource, inputs.data[1].data<std::string_view>()[0], flags, true, &state, &global));
        state.groups.resize(state.compiled->capturing_groups() + 1);
        row_writer_t rows(resource, complex_logical_type::create_list(logical_type::TEXT), &outputs);
        const auto subject = inputs.data[0].data<std::string_view>()[0];
        size_t from = 0;
        while (state.next(subject, &from)) {
            rows.append([&state](vector_t& output, uint64_t row) { append_groups(state, &output, row); });
            if (!global) {
                break;
            }
        }
        return core::error_t::no_error();
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_text_func(std::pmr::memory_resource* resource,
                                                                      std::string_view name,
                                                                      arity arguments,
                                                                      size_t kernels,
                                                                      std::string_view short_doc,
                                                                      std::string_view syntax,
                                                                      std::initializer_list<std::string_view> names) {
        function_doc doc{resource, short_doc, syntax, names, false};
        return core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                   name,
                                                                   arguments,
                                                                   doc,
                                                                   /*available_kernel_slots=*/kernels,
                                                                   volatility_t::immutable);
    }

    void add_text_kernel(std::pmr::memory_resource* resource,
                         vector_function& fn,
                         std::initializer_list<logical_type> inputs,
                         complex_logical_type result,
                         vector_exec_fn exec,
                         kernel_init_fn init = nullptr) {
        std::pmr::vector<parameter_type> parameters(resource);
        parameters.reserve(inputs.size());
        for (const auto input : inputs) {
            parameters.push_back(parameter_type::exact(input));
        }
        kernel_signature_t sig(function_type_t::vector,
                               std::move(parameters),
                               std::pmr::vector<output_type>({output_type::fixed(result)}, resource));
        [[maybe_unused]] const auto added = fn.add_kernel(resource, vector_kernel{std::move(sig), exec, init});
        assert(!added.contains_error() && "string kernel must fit the declared slots and arity");
    }

    // `leading` text parameters, then one argument or more of any type that has a text form.
    void add_variadic_text_kernel(std::pmr::memory_resource* resource,
                                  vector_function& fn,
                                  size_t leading,
                                  vector_exec_fn exec) {
        std::pmr::vector<parameter_type> parameters(resource);
        parameters.reserve(leading + 1);
        for (size_t index = 0; index < leading; ++index) {
            parameters.push_back(parameter_type::exact(logical_type::TEXT));
        }
        parameters.push_back(parameter_type::converted(logical_type::TEXT));
        kernel_signature_t sig(function_type_t::vector,
                               std::move(parameters),
                               std::pmr::vector<output_type>({output_type::fixed(logical_type::TEXT)}, resource),
                               /*variadic=*/true);
        [[maybe_unused]] const auto added = fn.add_kernel(resource, vector_kernel{std::move(sig), exec});
        assert(!added.contains_error() && "string kernel must fit the declared slots and arity");
    }

    // A set-returning function of two texts and an optional third.
    core::pmr::polymorphic_unique_ptr<expand_function>
    make_text_table_func(std::pmr::memory_resource* resource,
                         std::string_view name,
                         std::string_view short_doc,
                         std::string_view syntax,
                         std::initializer_list<std::string_view> names,
                         const complex_logical_type& result,
                         expand_exec_fn exec) {
        function_doc doc{resource, short_doc, syntax, names, false};
        auto fn = core::pmr::make_polymorphic_unique<expand_function>(resource,
                                                                      name,
                                                                      arity::var_args(2),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{2},
                                                                      volatility_t::immutable);
        for (size_t count = 2; count <= 3; ++count) {
            std::pmr::vector<parameter_type> parameters(resource);
            parameters.reserve(count);
            for (size_t index = 0; index < count; ++index) {
                parameters.push_back(parameter_type::exact(logical_type::TEXT));
            }
            kernel_signature_t sig(function_type_t::expand,
                                   std::move(parameters),
                                   std::pmr::vector<output_type>({output_type::fixed(result)}, resource));
            [[maybe_unused]] const auto added = fn->add_kernel(resource, expand_kernel{std::move(sig), exec});
            assert(!added.contains_error() && "expand kernel must fit the declared slots and arity");
        }
        return fn;
    }

    core::error_t vector_current_user(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        for (uint64_t row = 0; row < inputs.size(); ++row) {
            output.set_value(row, std::string_view{components::catalog::well_known_oid::default_role_name});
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

    // pg_get_expr answers the SQL text a stored expression carries. pg_attrdef.adbin is "<value>|<SQL text>"
    // (catalog::encode_adbin), the text rendered when the DEFAULT was set; relid names no column here, since a
    // DEFAULT is a constant. Text in no such form is not a stored expression and is refused.
    core::error_t vector_pg_get_expr(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto& stored = inputs.data[0];
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const auto adbin = stored.data<std::string_view>()[row];
            const auto separator = adbin.find('|');
            if (separator == std::string_view::npos) {
                return core::error_t(core::error_code_t::invalid_parameter,
                                     std::pmr::string{"pg_get_expr: the argument is not a stored expression",
                                                      ctx.exec_context().resource()});
            }
            output.set_value(row, adbin.substr(separator + 1));
            return core::error_t::no_error();
        });
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_current_user_func(std::pmr::memory_resource* resource) {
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

    core::pmr::polymorphic_unique_ptr<vector_function> make_privilege_func(std::pmr::memory_resource* resource,
                                                                           const std::string& name) {
        function_doc doc{resource,
                         "Privilege check",
                         "has_*_privilege(...) -> bool; no roles, always true",
                         {"arg"},
                         false};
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
        function_doc doc{resource,
                         "pg_get_expr",
                         "pg_get_expr(expr, relid) -> text; the SQL text of a stored expression",
                         {"expr", "relid"},
                         false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      "pg_get_expr",
                                                                      arity::binary(),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::stable);
        kernel_signature_t sig(function_type_t::vector,
                               {parameter_type::exact(logical_type::TEXT), parameter_type::variable(1)},
                               {output_type::fixed(logical_type::TEXT)});
        vector_kernel k(std::move(sig), vector_pg_get_expr);
        [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
        assert(!added.contains_error() && "pg_get_expr kernel must fit the declared slots and arity");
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

    // WARNING: uids must mirror the DEFAULT_FUNCTIONS entries btrim (30) .. textcat (76).
    void register_text_functions(function_registry_t& r) {
        constexpr auto text = logical_type::TEXT;
        constexpr auto integer = logical_type::INTEGER;
        constexpr auto bigint = logical_type::BIGINT;
        constexpr auto boolean = logical_type::BOOLEAN;
        auto* resource = r.resource();

        const auto unary = [&](std::string_view name,
                               std::string_view short_doc,
                               std::string_view syntax,
                               logical_type input,
                               logical_type result,
                               vector_exec_fn exec) {
            auto fn = make_text_func(resource, name, arity::unary(), 1, short_doc, syntax, {"value"});
            add_text_kernel(resource, *fn, {input}, result, exec);
            r.add_builtin(std::move(fn));
        };
        const auto trim =
            [&](std::string_view name, std::string_view short_doc, std::string_view syntax, vector_exec_fn exec) {
                auto fn =
                    make_text_func(resource, name, arity::var_args(1), 2, short_doc, syntax, {"string", "characters"});
                add_text_kernel(resource, *fn, {text}, text, exec);
                add_text_kernel(resource, *fn, {text, text}, text, exec);
                r.add_builtin(std::move(fn));
            };
        const auto pad = [&](std::string_view name,
                             std::string_view short_doc,
                             std::string_view syntax,
                             vector_exec_fn exec) {
            auto fn =
                make_text_func(resource, name, arity::var_args(2), 2, short_doc, syntax, {"string", "length", "fill"});
            add_text_kernel(resource, *fn, {text, bigint}, text, exec);
            add_text_kernel(resource, *fn, {text, bigint, text}, text, exec);
            r.add_builtin(std::move(fn));
        };
        const auto text_and_count =
            [&](std::string_view name, std::string_view short_doc, std::string_view syntax, vector_exec_fn exec) {
                auto fn = make_text_func(resource, name, arity::binary(), 1, short_doc, syntax, {"string", "n"});
                add_text_kernel(resource, *fn, {text, bigint}, text, exec);
                r.add_builtin(std::move(fn));
            };
        const auto two_texts = [&](std::string_view name,
                                   std::string_view short_doc,
                                   std::string_view syntax,
                                   logical_type result,
                                   vector_exec_fn exec) {
            auto fn = make_text_func(resource, name, arity::binary(), 1, short_doc, syntax, {"string", "substring"});
            add_text_kernel(resource, *fn, {text, text}, result, exec);
            r.add_builtin(std::move(fn));
        };
        const auto three_texts = [&](std::string_view name,
                                     std::string_view short_doc,
                                     std::string_view syntax,
                                     vector_exec_fn exec) {
            auto fn = make_text_func(resource, name, arity::ternary(), 1, short_doc, syntax, {"string", "from", "to"});
            add_text_kernel(resource, *fn, {text, text, text}, text, exec);
            r.add_builtin(std::move(fn));
        };
        const auto to_base = [&](std::string_view name,
                                 std::string_view short_doc,
                                 std::string_view syntax,
                                 vector_exec_fn of_integer,
                                 vector_exec_fn of_bigint) {
            auto fn = make_text_func(resource, name, arity::unary(), 2, short_doc, syntax, {"value"});
            add_text_kernel(resource, *fn, {integer}, text, of_integer);
            add_text_kernel(resource, *fn, {bigint}, text, of_bigint);
            r.add_builtin(std::move(fn));
        };

        trim("btrim", "Trims both ends", "btrim(string [, characters]) -> text", vector_trim<true, true>);
        trim("ltrim", "Trims the start", "ltrim(string [, characters]) -> text", vector_trim<true, false>);
        trim("rtrim", "Trims the end", "rtrim(string [, characters]) -> text", vector_trim<false, true>);
        pad("lpad", "Pads the start", "lpad(string, length [, fill]) -> text", vector_pad<true>);
        pad("rpad", "Pads the end", "rpad(string, length [, fill]) -> text", vector_pad<false>);
        text_and_count("repeat", "Repeats a string", "repeat(string, n) -> text", vector_repeat);
        three_texts("replace", "Replaces every occurrence", "replace(string, from, to) -> text", vector_replace);
        unary("reverse", "Reverses the characters", "reverse(string) -> text", text, text, vector_reverse);
        three_texts("translate",
                    "Replaces characters one by one",
                    "translate(string, from, to) -> text",
                    vector_translate);
        {
            auto fn = make_text_func(resource,
                                     "overlay",
                                     arity::var_args(3),
                                     2,
                                     "Replaces a substring by position",
                                     "overlay(string PLACING newsubstring FROM start [FOR count]) -> text",
                                     {"string", "newsubstring", "start", "count"});
            add_text_kernel(resource, *fn, {text, text, bigint}, text, vector_overlay);
            add_text_kernel(resource, *fn, {text, text, bigint, bigint}, text, vector_overlay);
            r.add_builtin(std::move(fn));
        }
        unary("initcap", "Capitalizes each word", "initcap(string) -> text", text, text, vector_initcap);
        {
            auto fn = make_text_func(resource,
                                     "substr",
                                     arity::var_args(2),
                                     2,
                                     "Substring, in characters",
                                     "substr(string, start [, count]) -> text",
                                     {"string", "start", "count"});
            add_text_kernel(resource, *fn, {text, bigint}, text, vector_substr);
            add_text_kernel(resource, *fn, {text, bigint, bigint}, text, vector_substr);
            r.add_builtin(std::move(fn));
        }
        text_and_count("left", "First characters", "left(string, n) -> text", vector_left);
        text_and_count("right", "Last characters", "right(string, n) -> text", vector_right);
        two_texts("position",
                  "Position of a substring",
                  "position(substring IN string) -> integer, 0 when absent; the call takes (string, substring)",
                  integer,
                  vector_strpos);
        two_texts("strpos",
                  "Position of a substring",
                  "strpos(string, substring) -> integer, 0 when absent",
                  integer,
                  vector_strpos);
        {
            auto fn = make_text_func(resource,
                                     "split_part",
                                     arity::ternary(),
                                     1,
                                     "The n-th field; a negative n counts from the end",
                                     "split_part(string, delimiter, n) -> text",
                                     {"string", "delimiter", "n"});
            add_text_kernel(resource, *fn, {text, text, bigint}, text, vector_split_part);
            r.add_builtin(std::move(fn));
        }
        two_texts("starts_with",
                  "Whether a string starts with another",
                  "starts_with(string, prefix) -> boolean",
                  boolean,
                  vector_starts_with);
        unary("char_length", "Characters", "char_length(string) -> integer", text, integer, vector_char_length);
        unary("character_length",
              "Characters",
              "character_length(string) -> integer",
              text,
              integer,
              vector_char_length);
        unary("octet_length", "Bytes", "octet_length(string) -> integer", text, integer, vector_octet_length);
        unary("bit_length", "Bits", "bit_length(string) -> integer", text, integer, vector_bit_length);
        unary("ascii", "Code point of the first character", "ascii(string) -> integer", text, integer, vector_ascii);
        unary("chr", "The character of a code point", "chr(code_point) -> text", bigint, text, vector_chr);
        unary("unistr", "Decodes Unicode escapes", "unistr(string) -> text", text, text, vector_unistr);
        unary("md5", "MD5 hash, in hexadecimal", "md5(string) -> text", text, text, vector_md5);
        to_base("to_hex",
                "Hexadecimal digits",
                "to_hex(integer | bigint) -> text",
                vector_to_base<int32_t, 16>,
                vector_to_base<int64_t, 16>);
        to_base("to_oct",
                "Octal digits",
                "to_oct(integer | bigint) -> text",
                vector_to_base<int32_t, 8>,
                vector_to_base<int64_t, 8>);
        to_base("to_bin",
                "Binary digits",
                "to_bin(integer | bigint) -> text",
                vector_to_base<int32_t, 2>,
                vector_to_base<int64_t, 2>);
        unary("quote_literal", "Quotes a literal", "quote_literal(string) -> text", text, text, vector_quote<false>);
        unary("quote_nullable",
              "Quotes a literal; NULL as NULL unquoted",
              "quote_nullable(string) -> text",
              text,
              text,
              vector_quote<true>);
        {
            auto fn = make_text_func(resource,
                                     "regexp_count",
                                     arity::var_args(2),
                                     3,
                                     "Number of matches",
                                     "regexp_count(string, pattern [, start [, flags]]) -> integer",
                                     {"string", "pattern", "start", "flags"});
            constexpr auto exec = vector_regexp_search<regexp_search_t::count>;
            add_text_kernel(resource, *fn, {text, text}, integer, exec, init_regexp_search);
            add_text_kernel(resource, *fn, {text, text, bigint}, integer, exec, init_regexp_search);
            add_text_kernel(resource, *fn, {text, text, bigint, text}, integer, exec, init_regexp_search);
            r.add_builtin(std::move(fn));
        }
        {
            auto fn = make_text_func(
                resource,
                "regexp_instr",
                arity::var_args(2),
                6,
                "Position of a match",
                "regexp_instr(string, pattern [, start [, N [, endoption [, flags [, subexpr]]]]]) -> integer",
                {"string", "pattern", "start", "N", "endoption", "flags", "subexpr"});
            constexpr auto exec = vector_regexp_search<regexp_search_t::instr>;
            constexpr auto init = init_regexp_search;
            add_text_kernel(resource, *fn, {text, text}, integer, exec, init);
            add_text_kernel(resource, *fn, {text, text, bigint}, integer, exec, init);
            add_text_kernel(resource, *fn, {text, text, bigint, bigint}, integer, exec, init);
            add_text_kernel(resource, *fn, {text, text, bigint, bigint, bigint}, integer, exec, init);
            add_text_kernel(resource, *fn, {text, text, bigint, bigint, bigint, text}, integer, exec, init);
            add_text_kernel(resource, *fn, {text, text, bigint, bigint, bigint, text, bigint}, integer, exec, init);
            r.add_builtin(std::move(fn));
        }
        {
            auto fn = make_text_func(resource,
                                     "regexp_substr",
                                     arity::var_args(2),
                                     5,
                                     "The text of a match, NULL when there is none",
                                     "regexp_substr(string, pattern [, start [, N [, flags [, subexpr]]]]) -> text",
                                     {"string", "pattern", "start", "N", "flags", "subexpr"});
            constexpr auto exec = vector_regexp_search<regexp_search_t::substr>;
            constexpr auto init = init_regexp_search;
            add_text_kernel(resource, *fn, {text, text}, text, exec, init);
            add_text_kernel(resource, *fn, {text, text, bigint}, text, exec, init);
            add_text_kernel(resource, *fn, {text, text, bigint, bigint}, text, exec, init);
            add_text_kernel(resource, *fn, {text, text, bigint, bigint, text}, text, exec, init);
            add_text_kernel(resource, *fn, {text, text, bigint, bigint, text, bigint}, text, exec, init);
            r.add_builtin(std::move(fn));
        }

        const auto text_list = complex_logical_type::create_list(text);
        {
            // stable: the text form of an argument follows the session's settings
            function_doc doc{resource,
                             "Joins the arguments, leaving NULL ones out",
                             "concat(value [, ...]) -> text",
                             {"value"},
                             false};
            auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                          "concat",
                                                                          arity::var_args(1),
                                                                          doc,
                                                                          /*available_kernel_slots=*/size_t{1},
                                                                          volatility_t::stable);
            add_variadic_text_kernel(resource, *fn, 0, vector_concat);
            r.add_builtin(std::move(fn));
        }
        {
            function_doc doc{resource,
                             "Joins the arguments with a separator, leaving NULL ones out",
                             "concat_ws(separator, value [, ...]) -> text",
                             {"separator", "value"},
                             false};
            auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                          "concat_ws",
                                                                          arity::var_args(2),
                                                                          doc,
                                                                          /*available_kernel_slots=*/size_t{1},
                                                                          volatility_t::stable);
            add_variadic_text_kernel(resource, *fn, 1, vector_concat_ws);
            r.add_builtin(std::move(fn));
        }
        {
            function_doc doc{resource,
                             "Formats the arguments",
                             "format(formatstr [, value [, ...]]) -> text; %[position$][-][width](s | I | L)",
                             {"formatstr", "value"},
                             false};
            auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                          "format",
                                                                          arity::var_args(1),
                                                                          doc,
                                                                          /*available_kernel_slots=*/size_t{2},
                                                                          volatility_t::stable);
            add_text_kernel(resource, *fn, {text}, text, vector_format);
            add_variadic_text_kernel(resource, *fn, 1, vector_format);
            r.add_builtin(std::move(fn));
        }
        unary("quote_ident", "Quotes an identifier", "quote_ident(string) -> text", text, text, vector_quote_ident);
        const auto regexp_list =
            [&](std::string_view name, std::string_view short_doc, std::string_view syntax, vector_exec_fn exec) {
                auto fn = make_text_func(resource,
                                         name,
                                         arity::var_args(2),
                                         2,
                                         short_doc,
                                         syntax,
                                         {"string", "pattern", "flags"});
                add_text_kernel(resource, *fn, {text, text}, text_list, exec, init_regexp_search);
                add_text_kernel(resource, *fn, {text, text, text}, text_list, exec, init_regexp_search);
                r.add_builtin(std::move(fn));
            };
        regexp_list("regexp_match",
                    "The groups of the first match, NULL when there is none",
                    "regexp_match(string, pattern [, flags]) -> text[]",
                    vector_regexp_match);
        regexp_list("regexp_split_to_array",
                    "Splits a string at every match",
                    "regexp_split_to_array(string, pattern [, flags]) -> text[]",
                    vector_regexp_split_to_array);
        {
            auto fn = make_text_func(resource,
                                     "string_to_array",
                                     arity::var_args(2),
                                     2,
                                     "Splits a string at a delimiter; a NULL one splits it into characters",
                                     "string_to_array(string, delimiter [, null_string]) -> text[]",
                                     {"string", "delimiter", "null_string"});
            add_text_kernel(resource, *fn, {text, text}, text_list, vector_string_to_array);
            add_text_kernel(resource, *fn, {text, text, text}, text_list, vector_string_to_array);
            r.add_builtin(std::move(fn));
        }
        {
            auto fn = make_text_func(resource,
                                     "parse_ident",
                                     arity::var_args(1),
                                     2,
                                     "Splits a qualified identifier",
                                     "parse_ident(qualified_identifier [, strict]) -> text[]",
                                     {"qualified_identifier", "strict"});
            add_text_kernel(resource, *fn, {text}, text_list, vector_parse_ident);
            add_text_kernel(resource, *fn, {text, boolean}, text_list, vector_parse_ident);
            r.add_builtin(std::move(fn));
        }
        {
            auto fn = make_text_func(resource,
                                     "pg_client_encoding",
                                     arity::fixed_num(0),
                                     1,
                                     "The client encoding",
                                     "pg_client_encoding() -> text; always UTF8",
                                     {});
            add_text_kernel(resource, *fn, {}, text, vector_client_encoding);
            r.add_builtin(std::move(fn));
        }
        r.add_builtin(make_text_table_func(resource,
                                           "regexp_matches",
                                           "The groups of the first match, or of every one with 'g'",
                                           "regexp_matches(string, pattern [, flags]) -> setof text[]",
                                           {"string", "pattern", "flags"},
                                           text_list,
                                           expand_regexp_matches));
        r.add_builtin(make_text_table_func(resource,
                                           "regexp_split_to_table",
                                           "Splits a string at every match",
                                           "regexp_split_to_table(string, pattern [, flags]) -> setof text",
                                           {"string", "pattern", "flags"},
                                           text,
                                           expand_regexp_split_to_table));
        r.add_builtin(make_text_table_func(resource,
                                           "string_to_table",
                                           "Splits a string at a delimiter; a NULL one splits it into characters",
                                           "string_to_table(string, delimiter [, null_string]) -> setof text",
                                           {"string", "delimiter", "null_string"},
                                           text,
                                           expand_string_to_table));
        two_texts("textcat",
                  "Joins two strings",
                  "textcat(string, string) -> text; what || lowers to",
                  text,
                  vector_textcat);
    }

    // WARNING: uids must mirror the DEFAULT_FUNCTIONS entries current_user (211) .. pg_get_expr (215);
    // this stage runs last, after register_array_construct.
    void register_pg_compat_functions(function_registry_t& r) {
        r.add_builtin(make_current_user_func(r.resource()));
        r.add_builtin(make_privilege_func(r.resource(), "has_schema_privilege"));
        r.add_builtin(make_privilege_func(r.resource(), "has_table_privilege"));
        r.add_builtin(make_privilege_func(r.resource(), "has_any_column_privilege"));
        r.add_builtin(make_pg_get_expr_func(r.resource()));
    }

} // namespace components::compute
