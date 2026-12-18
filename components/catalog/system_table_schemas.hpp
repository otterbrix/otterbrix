#pragma once

// Stage 2 catalog modules intentionally left unwritten — each folded inline at current scale
// rather than adding indirection with no reuse benefit: fk_rules into operator_fk_check/cascade,
// constraint_evaluator into operator_check_constraint, pg_catalog_decoders into the disk resolvers.

#include "catalog_oids.hpp"
#include <components/compute/kernel_signature.hpp>
#include <components/table/column_definition.hpp>

#include <components/types/types.hpp>
#include <components/vector/vector.hpp>
#include <core/result_wrapper.hpp>

#include <memory_resource>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace components::catalog {

    // PostgreSQL-style system catalog schemas: 19 hardcoded relation definitions plus their
    // bootstrap rows (deviations from PG-canonical columns are listed in system_table_schemas.cpp).
    // After bootstrap, every catalog operation is a regular insert/scan against one of these tables.

    struct system_table_def_t {
        std::string_view name; // e.g. "pg_class"
        oid_t relation_oid;    // pg_class.oid for this relation itself
        oid_t namespace_oid;   // always well_known_oid::pg_catalog_namespace
        char relkind;          // 'r' relation, 'i' index, etc.
        std::vector<table::column_definition_t> columns;
        oid_t row_type_oid{INVALID_OID};  // pg_class.reltype: the table's composite pg_type row
        oid_t row_array_oid{INVALID_OID}; // that row type's array type
    };

    // Backed by a function-local static array populated once (C++11 magic statics); subsequent
    // calls return a zero-cost span view.
    std::span<const system_table_def_t> all_system_tables();

    // System tables are addressed by oid; nullptr means the OID isn't a system table.
    const system_table_def_t* find_system_table(oid_t relation_oid);

    // The position of a system table's "oid" column, the row's identity; -1 for a table without one (or no system
    // table).
    [[nodiscard]] int64_t oid_column_of(oid_t relation_oid);

    // The system table a bare name finds in pg_catalog (name resolution only); nullptr when none is called so.
    const system_table_def_t* find_system_table_by_name(std::string_view name);

    std::pmr::vector<oid_t> system_column_attoids(std::pmr::memory_resource* resource, oid_t relation_oid);

    // Round-trip helpers for pg_attribute.atttypspec / pg_type.typdefspec. `decode_type_spec` is
    // fail-loud: anything outside the encoder's exact grammar is a data_corruption error, never a
    // guessed type; only the empty spec and explicit "UNKNOWN(name)" are legitimate UNKNOWN answers.
    std::string encode_type_spec(const types::complex_logical_type& t);
    [[nodiscard]] core::result_wrapper_t<types::complex_logical_type>
    decode_type_spec(std::pmr::memory_resource* resource, std::string_view spec);

    // Flat text for pg_proc.proargmatchers: "e:N" a concrete type, "v:I[:N1,N2,...]" a variable
    // (I=id, optional admissible-type list); args are pipe-separated.
    std::string encode_proargmatchers(std::span<const components::compute::parameter_type> parameters);
    // Fail-loud: text outside that grammar is a data_corruption error.
    [[nodiscard]] core::result_wrapper_t<std::pmr::vector<components::compute::parameter_type>>
    decode_proargmatchers(std::pmr::memory_resource* resource, std::string_view text);

    // Flat text for pg_proc.prorettype: "f:N" fixed type, "s:N" same_type_at_index N, "c" a
    // custom resolver (see the K::custom case below for why "c" can't fold into "s:N").
    std::string encode_prorettype(std::span<const components::compute::output_type> outputs);

    // Canonical pg_type.typname for a built-in logical_type; "" for DECIMAL, UNKNOWN, and complex types.
    std::string_view logical_type_to_pg_name(types::logical_type t) noexcept;

    // How pg_type describes a type: PostgreSQL 18's values (pg_type.dat) for the types it has.
    struct pg_type_attributes_t {
        std::int16_t typlen;
        bool typbyval;
        char typtype;
        char typcategory;
        oid_t typrelid;
        oid_t typelem;
        oid_t typarray;
    };

    // A built-in scalar (typarray: its array type), ENUM or STRUCT (whose pg_class row is typrelid; the caller sets
    // the typarray it minted); no other type has a pg_type row.
    pg_type_attributes_t pg_type_attributes_of(types::logical_type type, oid_t typrelid) noexcept;

    // The array type of `typelem`, as PostgreSQL makes one for every base, enum and composite type.
    pg_type_attributes_t array_pg_type_attributes(oid_t typelem) noexcept;

    // INVALID_OID for a type with no built-in array type.
    oid_t builtin_array_type_oid(types::logical_type type) noexcept;

    // How pg_attribute records a column's type, as PostgreSQL does: an array column is its element's array type
    // with attndims levels, numeric(p,s) is numeric with atttypmod ((p << 16) | s) + 4, and -1 means no modifier.
    struct pg_attribute_type_t {
        oid_t atttypid{INVALID_OID};
        std::int32_t atttypmod{-1};
        std::int16_t attndims{0};
    };

    // `resolved_typid` is the pg_type row a named type resolved to (column_definition_t::atttypid), else INVALID_OID.
    // atttypid stays INVALID_OID for a type pg_type has no row for (an array of a user type, MAP, UNION, VARIANT).
    pg_attribute_type_t pg_attribute_type_of(const types::complex_logical_type& type, oid_t resolved_typid);

    // UNKNOWN for non-builtin OIDs — caller resolves complex types from pg_type by name + typdefspec.
    types::logical_type oid_to_builtin_type(oid_t oid) noexcept;
    oid_t builtin_type_to_oid(types::logical_type lt) noexcept;

    // Resolves legacy type-name aliases too (e.g. "string", "boolean"); UNKNOWN for user-defined types.
    types::logical_type pg_name_to_logical_type(std::string_view name) noexcept;

    // Cell-codec encoding (default_cell_codec.hpp), hex-armoured to stay printable text;
    // type-directed, so no width/layout is stored beyond atttypspec. Three distinguishable states:
    //   ""        no default at all
    //   "N"       an explicit DEFAULT NULL
    //   "V"<hex>  the encoded value
    // A type the codec can't carry is refused at CREATE TABLE/ALTER; a spec that doesn't decode
    // against `column_type` is reported as catalog corruption.
    [[nodiscard]] core::error_t
    encode_default_spec(std::pmr::memory_resource* resource, const vector::vector_t& v, std::string& out);
    [[nodiscard]] core::error_t decode_default_spec(std::pmr::memory_resource* resource,
                                                    const types::complex_logical_type& column_type,
                                                    std::string_view spec,
                                                    std::optional<vector::vector_t>& out);

    // pg_attrdef.adbin: "<value>|<SQL text>" — the value as encode_default_spec writes it (its type tag checked
    // against the column's on read) and column.default_text(), what pg_get_expr answers. A NULL default has no row.
    [[nodiscard]] core::result_wrapper_t<std::string> encode_adbin(std::pmr::memory_resource* resource,
                                                                   const table::column_definition_t& column);
    // The default `adbin` holds for a column of `column_type`; data_corruption when it is of another type.
    [[nodiscard]] core::result_wrapper_t<vector::vector_t> decode_adbin(std::pmr::memory_resource* resource,
                                                                        const types::complex_logical_type& column_type,
                                                                        std::string_view adbin);

    // Whether a column's DEFAULT is a pg_attrdef row: it has one and it is not NULL (PostgreSQL stores no NULL default).
    [[nodiscard]] bool stores_attrdef(const table::column_definition_t& column);

} // namespace components::catalog
