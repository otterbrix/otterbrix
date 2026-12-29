#include "kernel_utils.hpp"
#include "function.hpp"

#include <algorithm>
#include <cctype>
#include <iterator>
#include <string_view>

namespace components::compute {

    bool column_all_valid(const vector::vector_t& column) {
        return column.type().type() != types::logical_type::NA && column.validity().all_valid();
    }

    bool all_inputs_valid(const vector::data_chunk_t& inputs) {
        return std::all_of(inputs.data.begin(), inputs.data.end(), [](const auto& column) {
            return column_all_valid(column);
        });
    }

    bool row_contains_null(const vector::data_chunk_t& inputs, uint64_t row) {
        return std::any_of(inputs.data.begin(), inputs.data.end(), [row](const auto& column) {
            return column.is_null(row);
        });
    }

    namespace {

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

    } // namespace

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

    std::mt19937_64& random_engine() {
        thread_local std::mt19937_64 engine{(uint64_t{std::random_device{}()} << 32) | std::random_device{}()};
        return engine;
    }

    exec_context_t::exec_context_t(std::pmr::memory_resource* resource)
        : resource_(resource) {
        assert(resource);
    }

    std::pmr::memory_resource* exec_context_t::resource() const { return resource_; }
} // namespace components::compute
