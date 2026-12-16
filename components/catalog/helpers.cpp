#include "helpers.hpp"

#include <charconv>
#include <string_view>

namespace components::catalog {

    std::vector<oid_t> parse_oid_csv(const std::string& s, bool& ok) {
        ok = true;
        std::vector<oid_t> out;
        if (s.empty()) {
            // An absent list is a valid empty list, not malformed; callers refuse the two differently.
            return out;
        }
        std::size_t i = 0;
        // Not `while (i < s.size())`: it would never visit the empty token after a trailing comma --
        // the only trace of truncation -- so "7,11,13" cut to "7,11," would silently read back clean.
        for (;;) {
            const std::size_t j = s.find(',', i);
            const std::string_view tok(s.data() + i, (j == std::string::npos ? s.size() : j) - i);
            if (tok.empty()) {
                // encode_oid_csv never writes an empty token, so seeing one means this isn't its inverse's output.
                ok = false;
            } else {
                // Reads straight into oid_t: from_chars flags out-of-range directly -- a wider int
                // cast down would wrap 2^32+N into N, silently binding the key to the wrong column.
                std::uint32_t v{};
                const auto [ptr, ec] = std::from_chars(tok.data(), tok.data() + tok.size(), v);
                // The whole token must match, or "12x" would silently read as 12 (from_chars alone accepts it).
                if (ec == std::errc{} && ptr == tok.data() + tok.size()) {
                    out.push_back(oid_t{v});
                } else {
                    ok = false;
                }
            }
            if (j == std::string::npos) {
                break;
            }
            i = j + 1;
        }
        return out;
    }

    std::string encode_oid_csv(const std::vector<oid_t>& oids) {
        std::string out;
        for (std::size_t i = 0; i < oids.size(); ++i) {
            if (i)
                out += ',';
            out += std::to_string(static_cast<unsigned>(oids[i]));
        }
        return out;
    }

    services::disk::resolve_function_result_t decode_pg_proc_row(const vector::data_chunk_t& chunk, std::uint64_t row) {
        services::disk::resolve_function_result_t r;
        r.found = true;
        r.oid = chunk.get_value<oid_t>(pg_proc_col::oid, row);
        r.name = std::string{chunk.get_value<std::string_view>(pg_proc_col::proname, row)};
        if (!chunk.is_null(pg_proc_col::pronamespace, row)) {
            r.namespace_oid = chunk.get_value<oid_t>(pg_proc_col::pronamespace, row);
        }
        if (!chunk.is_null(pg_proc_col::pronargs, row)) {
            r.signature.pronargs = chunk.get_value<std::int32_t>(pg_proc_col::pronargs, row);
        }
        if (!chunk.is_null(pg_proc_col::prouid, row)) {
            r.prouid = static_cast<std::uint64_t>(chunk.get_value<std::int64_t>(pg_proc_col::prouid, row));
        }
        if (!chunk.is_null(pg_proc_col::proargmatchers, row)) {
            r.signature.proargmatchers =
                std::string{chunk.get_value<std::string_view>(pg_proc_col::proargmatchers, row)};
        }
        if (!chunk.is_null(pg_proc_col::prorettype, row)) {
            r.signature.prorettype = std::string{chunk.get_value<std::string_view>(pg_proc_col::prorettype, row)};
        }
        if (!chunk.is_null(pg_proc_col::proargtypes, row)) {
            const auto& list = chunk.data[pg_proc_col::proargtypes];
            const auto entry = list.data<types::list_entry_t>()[row];
            const auto* oids = list.entry().data<oid_t>() + entry.offset;
            r.proargtypes.assign(oids, oids + entry.length);
        }
        if (!chunk.is_null(pg_proc_col::provariadic, row)) {
            r.provariadic = chunk.get_value<oid_t>(pg_proc_col::provariadic, row);
        }
        return r;
    }

    pg_attribute_type_t pg_attribute_type_in(const vector::data_chunk_t& chunk, std::uint64_t row) {
        pg_attribute_type_t out;
        if (!chunk.is_null(pg_attribute_col::atttypid, row)) {
            out.atttypid = chunk.get_value<oid_t>(pg_attribute_col::atttypid, row);
        }
        if (!chunk.is_null(pg_attribute_col::atttypmod, row)) {
            out.atttypmod = chunk.get_value<std::int32_t>(pg_attribute_col::atttypmod, row);
        }
        if (!chunk.is_null(pg_attribute_col::attndims, row)) {
            out.attndims = chunk.get_value<std::int16_t>(pg_attribute_col::attndims, row);
        }
        return out;
    }

    core::result_wrapper_t<char> deptype_of(const vector::data_chunk_t& chunk, std::uint64_t row) {
        if (!chunk.is_null(pg_depend_col::deptype, row)) {
            const auto text = chunk.get_value<std::string_view>(pg_depend_col::deptype, row);
            if (!text.empty()) {
                return text.front();
            }
        }
        const auto oid_at = [&chunk, row](std::uint64_t column) {
            return chunk.is_null(column, row)
                       ? std::string{"?"}
                       : std::to_string(static_cast<unsigned>(chunk.get_value<oid_t>(column, row)));
        };
        return core::error_t{core::error_code_t::data_corruption,
                             std::pmr::string{"the pg_depend row " + oid_at(pg_depend_col::classid) + "/" +
                                                  oid_at(pg_depend_col::objid) + " -> " +
                                                  oid_at(pg_depend_col::refclassid) + "/" +
                                                  oid_at(pg_depend_col::refobjid) + " has no deptype",
                                              chunk.resource()}};
    }

} // namespace components::catalog
