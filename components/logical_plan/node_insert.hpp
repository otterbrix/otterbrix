#pragma once

#include "node.hpp"

#include <components/casts/cast_function.hpp>
#include <components/catalog/fk_info.hpp>
#include <components/catalog/unique_key.hpp>
#include <components/expressions/expression.hpp>
#include <components/logical_plan/param_storage.hpp>
#include <components/types/types.hpp>
#include <components/vector/data_chunk.hpp>

#include <string>
#include <utility>
#include <vector>

namespace components::logical_plan {

    struct insert_column_binding_t {
        uint64_t target_index{0};
        std::pmr::string target_name;
        types::complex_logical_type target_type;
        // The incoming column's type: what `cast` was resolved from, or target_type when there is no cast.
        types::complex_logical_type source_type;
        casts::cast_t cast;
    };

    using insert_column_bindings_t = std::pmr::vector<insert_column_binding_t>;

    // A column the statement omitted. operator_insert materialises it into the chunk
    // before the append, so storage, the WAL record and the constraint operators all
    // see a full-width row from pg_attrdef.adbin, not an absent column.
    struct insert_fill_column_t {
        size_t target_index{0};           // the column's position among those the writer sees
        std::pmr::string name;            // catalog column name
        types::complex_logical_type type; // the column's stored type
        vector::vector_t value;           // one row: the DEFAULT, or a NULL of the column's type when there is none
    };

    using insert_fill_list_t = std::pmr::vector<insert_fill_column_t>;

    [[nodiscard]] std::pmr::vector<size_t> insert_target_order(std::pmr::memory_resource* resource,
                                                               const insert_column_bindings_t& bindings,
                                                               const insert_fill_list_t& fill);

    // A bare fractional literal in VALUES carries no declared target type, and the catalog is
    // out of the transformer's reach, so the only value it can build is a double —
    // 0.12345678901234567890 lands in the chunk as 0.12345678901234567737. These records keep
    // the digits as written until the enrich pass, the first point that knows the column is
    // DECIMAL and with what scale. `row` counts across the whole chunk batch; `column` is the
    // position in the chunk, the same index column_bindings is ordered by.
    struct insert_literal_digits_t {
        uint64_t row{0};
        uint64_t column{0};
        std::pmr::string text;
    };

    using insert_literal_digits_list_t = std::pmr::vector<insert_literal_digits_t>;

    struct insert_default_cell_t {
        uint64_t row{0};
        uint64_t column{0};
    };

    using insert_default_cells_t = std::pmr::vector<insert_default_cell_t>;

    // A written column's DEFAULT cells and the default they take, resolved by enrich as an omitted column's is.
    struct insert_written_default_t {
        uint64_t column{0};              // the position in the chunk
        std::pmr::vector<uint64_t> rows; // across the whole chunk batch, ascending
        vector::vector_t value;          // one row: the column's DEFAULT
    };

    using insert_written_defaults_t = std::pmr::vector<insert_written_default_t>;

    class node_insert_t final : public node_t {
    public:
        explicit node_insert_t(std::pmr::memory_resource* resource);

        // Catalog rows the engine or its host built: a system table addressed by oid, never by a written name (SQL
        // DML naming pg_catalog is refused). An "oid" cell left NULL gets its oid in the statement's oid round.
        [[nodiscard]] bool is_catalog_write() const noexcept;

        std::pmr::vector<expressions::key_t>& key_translation();
        const std::pmr::vector<expressions::key_t>& key_translation() const;

        std::pmr::vector<expressions::expression_ptr>& returning();
        const std::pmr::vector<expressions::expression_ptr>& returning() const;

        // Catalog metadata attached by the dispatcher's enrich pass.

        void set_outgoing_fks(std::vector<catalog::fk_info_t> v) { outgoing_fks_ = std::move(v); }
        const std::vector<catalog::fk_info_t>& outgoing_fks() const { return outgoing_fks_; }

        // CHECK constraint expressions loaded from pg_constraint: (name, expr_string) pairs.
        void set_check_exprs(std::vector<std::pair<std::string, std::string>> v) { check_exprs_ = std::move(v); }
        const std::vector<std::pair<std::string, std::string>>& check_exprs() const { return check_exprs_; }

        // The CHECK predicates of the target table, parsed from the SQL the catalog stores. The
        // text is the record
        void set_check_predicates(std::vector<std::pair<std::string, expressions::expression_ptr>> v) {
            check_predicates_ = std::move(v);
        }
        const std::vector<std::pair<std::string, expressions::expression_ptr>>& check_predicates() const {
            return check_predicates_;
        }
        std::vector<std::pair<std::string, expressions::expression_ptr>>& check_predicates() {
            return check_predicates_;
        }

        void set_check_params(parameter_node_ptr v) { check_params_ = std::move(v); }
        const parameter_node_ptr& check_params() const { return check_params_; }

        // Fixed-ARRAY columns that are NOT NULL and have no DEFAULT: (column, declared size).
        // A value shorter than the size cannot fill the array and has no default to pad
        // from, so it must be rejected with an error before the append rather than silently
        // dropped. Validated per column at execution time by operator_check_constraint.
        void set_array_size_reqs(std::vector<std::pair<std::string, uint64_t>> v) { array_size_reqs_ = std::move(v); }
        const std::vector<std::pair<std::string, uint64_t>>& array_size_reqs() const { return array_size_reqs_; }

        // UNIQUE / PRIMARY KEY constraints (contype 'u'/'p'), one per constraint. Stamped by the
        // dispatcher's enrich pass;
        // validation resolves an ON CONFLICT target against them.
        void set_unique_keys(std::vector<catalog::unique_key_t> v) { unique_keys_ = std::move(v); }
        const std::vector<catalog::unique_key_t>& unique_keys() const { return unique_keys_; }
        std::vector<std::vector<std::string>> unique_groups() const;

        // stamped by enrich; operator_insert materialises these in push()
        void set_fill_list(insert_fill_list_t v) { fill_list_ = std::move(v); }
        const insert_fill_list_t& fill_list() const { return fill_list_; }

        // data -> table reordering
        void set_column_slots(std::pmr::vector<uint64_t> v) { column_slots_ = std::move(v); }
        const std::pmr::vector<uint64_t>& column_slots() const { return column_slots_; }

        // One entry per incoming chunk column, in chunk order. Stamped by validate_schema.
        void set_column_bindings(insert_column_bindings_t v) { column_bindings_ = std::move(v); }
        const insert_column_bindings_t& column_bindings() const { return column_bindings_; }
        insert_column_bindings_t& column_bindings() { return column_bindings_; }

        // Digits of the bare fractional literals in VALUES, stamped by the transformer and
        // spent by enrich once the target column's scale is known.
        void set_literal_digits(insert_literal_digits_list_t v) { literal_digits_ = std::move(v); }
        const insert_literal_digits_list_t& literal_digits() const { return literal_digits_; }

        // The VALUES cells written as DEFAULT, stamped by the transformer.
        void set_default_cells(insert_default_cells_t v) { default_cells_ = std::move(v); }
        const insert_default_cells_t& default_cells() const { return default_cells_; }

        // Stamped by enrich from the default cells; operator_insert writes them in push().
        void set_written_defaults(insert_written_defaults_t v) { written_defaults_ = std::move(v); }
        const insert_written_defaults_t& written_defaults() const { return written_defaults_; }

        // The rows of COPY ... FROM: each gives a field to every target column (PostgreSQL 18 CopyFrom), so one
        // narrower than the targets is refused rather than filled with defaults.
        void set_from_copy(bool from_copy) noexcept { from_copy_ = from_copy; }
        bool from_copy() const noexcept { return from_copy_; }

    private:
        hash_t hash_impl() const override;
        std::string to_string_impl() const override;

        std::pmr::vector<expressions::key_t> key_translation_;
        std::pmr::vector<expressions::expression_ptr> returning_;

        std::vector<catalog::fk_info_t> outgoing_fks_;
        std::vector<std::pair<std::string, std::string>> check_exprs_; // (name, expr)
        std::vector<std::pair<std::string, expressions::expression_ptr>> check_predicates_;
        parameter_node_ptr check_params_;
        std::vector<std::pair<std::string, uint64_t>> array_size_reqs_; // (name, declared array size)
        std::vector<catalog::unique_key_t> unique_keys_;
        insert_column_bindings_t column_bindings_;
        insert_fill_list_t fill_list_; // omitted columns + the value each is filled with
        std::pmr::vector<uint64_t> column_slots_;
        insert_literal_digits_list_t literal_digits_;
        insert_default_cells_t default_cells_;
        insert_written_defaults_t written_defaults_;
        bool from_copy_{false};
    };

    using node_insert_ptr = boost::intrusive_ptr<node_insert_t>;

    node_insert_ptr make_node_insert(std::pmr::memory_resource* resource);

    node_insert_ptr make_node_insert(std::pmr::memory_resource* resource,
                                     const components::vector::data_chunk_t& chunk);

    node_insert_ptr make_node_insert(std::pmr::memory_resource* resource, components::vector::data_chunk_t&& chunk);

    node_insert_ptr make_node_insert(std::pmr::memory_resource* resource,
                                     components::vector::data_chunk_t&& chunk,
                                     std::pmr::vector<expressions::key_t>&& key_translation);

    node_insert_ptr make_node_insert(std::pmr::memory_resource* resource,
                                     std::pmr::vector<components::vector::data_chunk_t>&& chunks,
                                     std::pmr::vector<expressions::key_t>&& key_translation);

} // namespace components::logical_plan
