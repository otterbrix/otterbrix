#include "row_group.hpp"

#include <atomic>

#include <algorithm>
#include <components/table/persistent_column_data.hpp>
#include <components/table/storage/buffer_manager.hpp>
#include <components/table/storage/partial_block_manager.hpp>
#include <cstdlib>
#include <iterator>
#include <limits>
#include <unordered_map>
#include <vector/data_chunk.hpp>

#include "collection.hpp"
#include "row_version_manager.hpp"
#include "struct_column_data.hpp"
#include <components/expressions/execution_dag_builder.hpp>
#include <components/vector/vector_builders.hpp>
#include <components/vector/vector_operations.hpp>
#include <core/tracy/tracy.hpp>

namespace components::table {

#ifdef DEV_MODE
    namespace {
        std::atomic<uint64_t> g_gathered_borrowed_strings{0};
        std::atomic<uint64_t> g_string_materializations{0};
        std::atomic<uint64_t> g_gather_rows_fetched{0};
        std::atomic<uint64_t> g_escaping_borrowed_cells{0};
    } // namespace

    uint64_t gathered_borrowed_strings() noexcept {
        return g_gathered_borrowed_strings.load(std::memory_order_relaxed);
    }
    uint64_t string_materializations() noexcept { return g_string_materializations.load(std::memory_order_relaxed); }
    void note_string_materialization() noexcept { g_string_materializations.fetch_add(1, std::memory_order_relaxed); }
    uint64_t gather_rows_fetched() noexcept { return g_gather_rows_fetched.load(std::memory_order_relaxed); }
    void note_gather_row_fetched() noexcept { g_gather_rows_fetched.fetch_add(1, std::memory_order_relaxed); }
    uint64_t escaping_borrowed_cells() noexcept { return g_escaping_borrowed_cells.load(std::memory_order_relaxed); }
    void note_escaping_borrowed_cells(uint64_t cells) noexcept {
        g_escaping_borrowed_cells.fetch_add(cells, std::memory_order_relaxed);
    }
    void reset_gathered_borrowed_strings() noexcept {
        g_gathered_borrowed_strings.store(0, std::memory_order_relaxed);
        g_string_materializations.store(0, std::memory_order_relaxed);
        g_gather_rows_fetched.store(0, std::memory_order_relaxed);
        g_escaping_borrowed_cells.store(0, std::memory_order_relaxed);
    }
#endif

    namespace {
        // Bridges create_column's exclusive ownership into a row group's shared column model (0 -> 1 refcount).
        boost::intrusive_ptr<column_data_t> adopt_column(std::unique_ptr<column_data_t> column) {
            return boost::intrusive_ptr<column_data_t>(column.release());
        }
    } // namespace

    row_group_t::row_group_t(collection_t* collection, int64_t start, uint64_t count)
        : segment_base_t(start, count)
        , collection_(collection)
        , allocation_size_(0) {}

    void row_group_t::move_to_collection(collection_t* collection, int64_t new_start) {
        collection_ = collection;
        start = new_start;
        for (auto& column : columns()) {
            column->set_start(new_start);
        }
        // The manager's start_ feeds fetch()'s absolute->local rebase, so it must move with the group.
        if (auto* vinfo = version_info_.load()) {
            vinfo->set_start(new_start);
        }
    }

    std::vector<boost::intrusive_ptr<column_data_t>>& row_group_t::columns() {
        for (uint64_t c = 0; c < get_column_count(); c++) {
            get_column(c);
        }
        return columns_;
    }

    uint64_t row_group_t::get_column_count() const { return columns_.size(); }

    uint64_t row_group_t::row_group_size() const { return collection_->row_group_size(); }

    column_data_t& row_group_t::get_column(const storage_index_t& c) { return get_column(c.primary_index()); }

    column_data_t& row_group_t::get_column(uint64_t c) {
        assert(c < columns_.size());
        if (!is_loaded_) {
            assert(columns_[c]);
            return *columns_[c];
        }
        if (is_loaded_[c]) {
            assert(columns_[c]);
            return *columns_[c];
        }
        if (columns_[c]) {
            assert(is_loaded_[c]);
            return *columns_[c];
        }
        assert(column_pointers_.size() == columns_.size() && "Lazy loading a column but the pointer was not set");
        assert(false && "row_group_t::get_column: unknown error");
        std::abort();
    }

    storage::block_manager_t& row_group_t::block_manager() { return collection_->block_manager(); }

    void row_group_t::initialize_empty(const std::pmr::vector<types::complex_logical_type>& types) {
        assert(columns_.empty());
        for (uint64_t i = 0; i < types.size(); i++) {
            auto column_data =
                column_data_t::create_column(collection_->resource(), block_manager(), i, start, types[i]);
            columns_.push_back(adopt_column(std::move(column_data)));
        }
    }

    bool row_group_t::initialize_scan_with_offset(collection_scan_state& state, uint64_t vector_offset) {
        OTB_ZONE_N("row_group::initialize_scan_with_offset");
        auto& column_ids = state.column_ids();
        state.row_group = this;
        // row_number/vector_index stay collection-absolute: group-relative would underflow a segment
        // search after a checkpoint re-bases groups.
        auto row_number = start + static_cast<int64_t>(vector_offset * vector::DEFAULT_VECTOR_CAPACITY);
        state.vector_index = static_cast<uint64_t>(row_number) / vector::DEFAULT_VECTOR_CAPACITY;
        const int64_t group_count = static_cast<int64_t>(count.load());
        if (group_count == 0 || start >= state.max_row) {
            state.max_row_group_row = static_cast<int64_t>(state.vector_index * vector::DEFAULT_VECTOR_CAPACITY);
            return false;
        }
        state.max_row_group_row = std::min(start + group_count, state.max_row);
        for (uint64_t i = 0; i < column_ids.size(); i++) {
            auto& column_data = get_column(state.physical_column(column_ids[i].primary_index()));
            column_data.initialize_scan_with_offset(state.column_scans[i], row_number);
        }
        return true;
    }

    bool row_group_t::initialize_scan(collection_scan_state& state) {
        OTB_ZONE_N("row_group::initialize_scan");
        auto& column_ids = state.column_ids();
        state.row_group = this;
        state.max_row_group_row +=
            start > state.max_row ? 0 : std::min(static_cast<int64_t>(count.load()), state.max_row - start);
        if (state.max_row_group_row == 0) {
            return false;
        }
        for (uint64_t i = 0; i < column_ids.size(); i++) {
            auto& column_data = get_column(state.physical_column(column_ids[i].primary_index()));
            column_data.initialize_scan(state.column_scans[i]);
        }
        return true;
    }

    core::result_wrapper_t<std::unique_ptr<row_group_t>>
    row_group_t::add_column(collection_t* new_collection,
                            column_definition_t& new_column,
                            const std::optional<vector::vector_t>& default_value,
                            vector::vector_t& result) {
        OTB_ZONE_N("row_group::add_column");
        auto added_column = column_data_t::create_column(collection_->resource(),
                                                         block_manager(),
                                                         get_column_count(),
                                                         start,
                                                         new_column.type());

        uint64_t rows_to_write = count;
        if (rows_to_write > 0) {
            // The materialized column belongs to the successor, so its filled segments pack into the
            // successor's tails (sealed by the successor's first checkpoint like any other append).
            column_append_state state{&new_collection->append_packer()};
            auto init = added_column->initialize_append(state);
            if (init.has_error()) {
                return init.convert_error<std::unique_ptr<row_group_t>>();
            }
            for (uint64_t i = 0; i < rows_to_write; i += vector::DEFAULT_VECTOR_CAPACITY) {
                uint64_t rows_in_this_vector = std::min<uint64_t>(rows_to_write - i, vector::DEFAULT_VECTOR_CAPACITY);
                if (default_value.has_value() && !default_value->is_null(0)) {
                    // A fresh copy per batch: the append may flatten it, and the column's default must stay untouched.
                    result = vector::make_constant_copy(collection_->resource(), *default_value);
                } else {
                    result.set_vector_type(vector::vector_type::CONSTANT);
                    result.set_null(true);
                }
                auto appended = added_column->append(state, result, 0, rows_in_this_vector);
                if (appended.has_error()) {
                    return appended.convert_error<std::unique_ptr<row_group_t>>();
                }
            }
        }

        auto row_group = std::make_unique<row_group_t>(new_collection, start, count);
        row_group->set_version_info(get_or_create_version_info_ptr());
        row_group->current_version_ = current_version_;
        row_group->columns_ = columns();
        row_group->columns_.push_back(adopt_column(std::move(added_column)));

        return row_group;
    }

    std::unique_ptr<row_group_t> row_group_t::remove_column(collection_t* new_collection, uint64_t removed_column) {
        OTB_ZONE_N("row_group::remove_column");
        assert(removed_column < columns_.size());

        auto row_group = std::make_unique<row_group_t>(new_collection, start, count);
        row_group->set_version_info(get_or_create_version_info_ptr());
        row_group->current_version_ = current_version_;
        auto& cols = columns();
        for (uint64_t i = 0; i < cols.size(); i++) {
            if (i != removed_column) {
                row_group->columns_.push_back(cols[i]);
            }
        }

        return row_group;
    }

    void row_group_t::next_vector(collection_scan_state& state) {
        state.vector_index++;
        const auto& column_ids = state.column_ids();
        for (uint64_t i = 0; i < column_ids.size(); i++) {
            get_column(state.physical_column(column_ids[i].primary_index())).skip(state.column_scans[i]);
        }
    }

    template<table_scan_type TYPE>
    core::result_wrapper_t<vector::vector_t>
    row_group_t::evaluate_predicate(collection_scan_state& state,
                                    const vector::data_chunk_t& result,
                                    uint64_t max_count,
                                    std::pmr::vector<size_t>& input_of,
                                    std::pmr::vector<vector::vector_t>& inputs) {
        const auto& filter = *state.filter();
        const auto& column_ids = state.column_ids();
        auto* resource = result.resource();
        for (const auto& binding : filter.graph->input_bindings()) {
            assert(binding.column < column_ids.size() && "the filter binds a column the scan does not read");
            if (input_of[binding.column] != predicate_input_absent) {
                continue;
            }
            input_of[binding.column] = inputs.size();
            auto& read = inputs.emplace_back(resource, result.data[binding.column].type(), max_count);
            auto& column_state = state.column_scans[binding.column];
            auto& col_data = get_column(state.physical_column(column_ids[binding.column].primary_index()));
            auto offset = column_state.result_offset;
            column_state.result_offset = 0;
            if (TYPE == table_scan_type::REGULAR) {
                col_data.scan(column_state, read, max_count);
            } else {
                col_data.scan_committed(column_state, read, max_count);
            }
            column_state.result_offset = offset;
            if (column_state.has_error()) {
                return column_state.scan_error;
            }
        }
        // The graph reads only its bound columns
        vector::data_chunk_t view(resource, std::pmr::vector<types::complex_logical_type>{resource}, max_count);
        view.data.reserve(result.column_count());
        for (size_t column = 0; column < result.column_count(); column++) {
            if (input_of[column] != predicate_input_absent) {
                view.data.emplace_back(inputs[input_of[column]], 0, max_count);
            } else {
                view.data.emplace_back(result.data[column], 0, max_count);
            }
        }
        view.set_cardinality(max_count);
        auto decided = expressions::run_graph(filter.graph.get(), filter.parameters, view, filter.context);
        if (decided.has_error()) {
            return decided.error();
        }
        return std::move(decided.value().data.front());
    }

    // Pruning needs a constant filter's bound to compare against the segment min/max, and a graph exposes none.
    bool row_group_t::check_zonemap_segments(collection_scan_state&) { return true; }

    template<table_scan_type TYPE>
    void row_group_t::templated_scan(collection_scan_state& state, vector::data_chunk_t& result) {
        const auto& column_ids = state.column_ids();
        assert(result.column_count() == column_ids.size() && "templated_scan: result.data[i] receives column_ids[i]");
        auto* filter = state.filter();
        for (auto& column_state : state.column_scans) {
            column_state.result_offset = result.size();
        }
        while (true) {
            if (static_cast<int64_t>(state.vector_index * vector::DEFAULT_VECTOR_CAPACITY) >= state.max_row_group_row) {
                return;
            }
            int64_t current_row = static_cast<int64_t>(state.vector_index * vector::DEFAULT_VECTOR_CAPACITY);
            auto max_count =
                std::min(vector::DEFAULT_VECTOR_CAPACITY, static_cast<size_t>(state.max_row_group_row - current_row));
            if (!check_zonemap_segments(state)) {
                continue;
            }

            uint64_t count;
            if (TYPE == table_scan_type::REGULAR) {
                // REGULAR scans have no see-all fallback: state.txn's snapshot fields drive MVCC visibility.
                count =
                    state.row_group->indexing_vector(state.txn, state.vector_index, state.valid_indexing, max_count);
                if (count == 0) {
                    next_vector(state);
                    continue;
                }
            } else {
                count = max_count;
            }
            assert(result.size() + count <= result.capacity() && "a scan vector does not fit the result chunk");

            if (count == max_count && !filter) {
                for (uint64_t i = 0; i < column_ids.size(); i++) {
                    auto& col_data = get_column(state.physical_column(column_ids[i].primary_index()));
                    if (TYPE == table_scan_type::REGULAR) {
                        col_data.scan(state.column_scans[i], result.data[i], max_count);
                    } else {
                        col_data.scan_committed(state.column_scans[i], result.data[i], max_count);
                    }
                }
                state.valid_indexing = vector::indexing_vector_t(result.resource(), 0, result.capacity());
                for (auto& cs : state.column_scans) {
                    if (cs.has_error()) {
                        state.scan_error = cs.scan_error;
                        return;
                    }
                }
            } else {
                uint64_t approved_tuple_count = count;
                vector::indexing_vector_t indexing(result.resource(), result.capacity());
                if (count != max_count) {
                    indexing = state.valid_indexing;
                } else {
                    indexing.reset(nullptr);
                }
                std::pmr::vector<size_t> input_of(column_ids.size(), predicate_input_absent, result.resource());
                std::pmr::vector<vector::vector_t> inputs(result.resource());
                if (filter) {
                    auto decided = evaluate_predicate<TYPE>(state, result, max_count, input_of, inputs);
                    if (decided.has_error()) {
                        state.scan_error = decided.error();
                        return;
                    }
                    const vector::vector_t& decisions = decided.value();
                    vector::indexing_vector_t narrowed(result.resource(), approved_tuple_count);
                    uint64_t narrowed_count = 0;
                    for (uint64_t i = 0; i < approved_tuple_count; i++) {
                        auto idx = indexing.get_index(i);
                        narrowed.set_index(narrowed_count, idx);
                        narrowed_count += !decisions.is_null(idx) && decisions.get_value<bool>(idx);
                    }
                    indexing = narrowed;
                    approved_tuple_count = narrowed_count;
                }
                if (approved_tuple_count == 0) {
                    for (uint64_t i = 0; i < column_ids.size(); i++) {
                        if (input_of[i] == predicate_input_absent) {
                            get_column(state.physical_column(column_ids[i].primary_index()))
                                .skip(state.column_scans[i]);
                        }
                    }
                    state.vector_index++;
                    continue;
                }
                for (uint64_t i = 0; i < column_ids.size(); i++) {
                    if (input_of[i] != predicate_input_absent) {
                        vector::vector_ops::copy(inputs[input_of[i]],
                                                 result.data[i],
                                                 indexing,
                                                 approved_tuple_count,
                                                 0,
                                                 state.column_scans[i].result_offset);
                        continue;
                    }
                    auto& col_data = get_column(state.physical_column(column_ids[i].primary_index()));
                    if (TYPE == table_scan_type::REGULAR) {
                        // Selective filter: gather only surviving rows via fetch_row instead of scanning+slicing
                        // (measured ~7x fewer decompressed rows at 0.2% survival; per-row gather wins below ~20%
                        // survival). No set_vector_type(FLAT): forcing it would reset an already-FLAT constant-size
                        // STRUCT buffer (e.g. INTERVAL) and crash fetch_row.
                        const bool late_materialize =
                            filter != nullptr && approved_tuple_count * uint64_t{5} < max_count;
                        if (late_materialize) {
                            const uint64_t base = state.vector_index * vector::DEFAULT_VECTOR_CAPACITY;
                            const uint64_t off = state.column_scans[i].result_offset;
                            column_fetch_state fetch_state;
                            // Chunk outlives our pins: strings must be copied, not borrowed from a released block.
                            fetch_state.result_outlives_pins = true;
#ifdef DEV_MODE
                            if (!fetch_state.result_outlives_pins &&
                                result.data[i].type().to_physical_type() == types::physical_type::TEXT) {
                                g_gathered_borrowed_strings.fetch_add(approved_tuple_count, std::memory_order_relaxed);
                            }
#endif
                            for (uint64_t k = 0; k < approved_tuple_count; k++) {
                                col_data.fetch_row(fetch_state,
                                                   static_cast<int64_t>(base + indexing.get_index(k)),
                                                   result.data[i],
                                                   off + k);
                                // A pin OOM leaves the cell unwritten; abort via scan_error, not garbage.
                                if (fetch_state.fetch_error.contains_error()) {
                                    state.scan_error = fetch_state.fetch_error;
                                    return;
                                }
                            }
                            col_data.skip(state.column_scans[i], max_count);
                        } else {
                            vector::vector_t select_vector(result.resource(), result.data[i].type(), max_count);
                            auto prev_offset = state.column_scans[i].result_offset;
                            state.column_scans[i].result_offset = 0;
                            col_data.select(max_count,
                                            state.column_scans[i],
                                            select_vector,
                                            indexing,
                                            approved_tuple_count);
                            state.column_scans[i].result_offset = prev_offset;
                            vector::vector_ops::copy(select_vector,
                                                     result.data[i],
                                                     approved_tuple_count,
                                                     0,
                                                     state.column_scans[i].result_offset);
                        }
                    } else {
                        col_data.select_committed(max_count,
                                                  state.column_scans[i],
                                                  result.data[i],
                                                  indexing,
                                                  approved_tuple_count);
                    }
                }

                for (auto& cs : state.column_scans) {
                    if (cs.has_error()) {
                        state.scan_error = cs.scan_error;
                        return;
                    }
                }

                assert(approved_tuple_count > 0);
                count = approved_tuple_count;
                state.valid_indexing = indexing;
            }
            auto* row_ids_data = result.row_ids.data<int64_t>();
            const int64_t row_id_base = static_cast<int64_t>(state.vector_index * vector::DEFAULT_VECTOR_CAPACITY);
            const uint64_t write_start = result.size();
            for (uint64_t i = 0; i < count; i++) {
                row_ids_data[write_start + i] = row_id_base + static_cast<int64_t>(state.valid_indexing.get_index(i));
            }
            result.set_cardinality(result.size() + count);
            state.vector_index++;
            for (auto& column_state : state.column_scans) {
                column_state.result_offset += count;
            }
            break;
        }
    }

    void row_group_t::scan(collection_scan_state& state, vector::data_chunk_t& result) {
        OTB_ZONE_N("row_group::scan");
        templated_scan<table_scan_type::REGULAR>(state, result);
    }

    void row_group_t::scan_committed(collection_scan_state& state, vector::data_chunk_t& result, table_scan_type type) {
        OTB_ZONE_N("row_group::scan_committed");
        switch (type) {
            case table_scan_type::COMMITTED_ROWS:
                templated_scan<table_scan_type::COMMITTED_ROWS>(state, result);
                break;
            case table_scan_type::LATEST_COMMITTED_ROWS:
                templated_scan<table_scan_type::COMMITTED_ROWS>(state, result);
                break;
            default:
                assert(false && "Unrecognized table scan type");
                std::abort();
        }
    }

    void row_group_t::fetch_row(column_fetch_state& state,
                                const std::pmr::vector<storage_index_t>& column_ids,
                                int64_t row_id,
                                vector::data_chunk_t& result,
                                uint64_t result_idx) {
        assert(result.column_count() == column_ids.size() && "fetch_row: result.data[i] receives column_ids[i]");
        for (uint64_t col_idx = 0; col_idx < column_ids.size(); col_idx++) {
            auto& result_vector = result.data[col_idx];
            assert(result_vector.get_vector_type() == vector::vector_type::FLAT);
            assert(!result_vector.is_null(result_idx));
            auto& col_data = get_column(column_ids[col_idx]);
            auto& column_state = state.child(col_idx);
            col_data.fetch_row(column_state, row_id, result_vector, result_idx);
            if (state.absorb_error(column_state)) {
                return;
            }
        }
    }

    bool row_group_t::is_visible(const transaction_data& txn, int64_t row_id) {
        auto* versions = version_info();
        if (!versions) {
            // No manager: everything is committed-and-visible, same as fetch() over a null chunk_info.
            return true;
        }
        return versions->fetch(txn, static_cast<uint64_t>(row_id));
    }

    bool row_group_t::is_undeleted(const transaction_data& txn, int64_t row_id) {
        auto* versions = version_info();
        if (!versions) {
            return true;
        }
        return versions->fetch_undeleted(txn, static_cast<uint64_t>(row_id));
    }

    uint64_t row_group_t::delete_stamp(int64_t row_id) {
        auto* versions = version_info();
        if (!versions) {
            return NOT_DELETED_ID;
        }
        return versions->delete_stamp(static_cast<uint64_t>(row_id));
    }

    void row_group_t::fill_stamps(int64_t row_id, uint64_t count, uint64_t* inserted, uint64_t* deleted) {
        auto* versions = version_info();
        if (!versions) {
            std::fill_n(inserted, count, uint64_t{0});
            std::fill_n(deleted, count, NOT_DELETED_ID);
            return;
        }
        versions->fill_stamps(static_cast<uint64_t>(row_id), count, inserted, deleted);
    }

    void row_group_t::append_version_info(transaction_data txn, uint64_t count) {
        uint64_t row_group_start = this->count.load();
        uint64_t row_group_end = row_group_start + count;
        if (row_group_end > row_group_size()) {
            row_group_end = row_group_size();
        }
        this->count = row_group_end;
        // Not required, but lowers memory consumption, when there are not updates history
        if (is_direct_write_txn(txn.transaction_id) && version_info() == nullptr) {
            return;
        }
        get_or_create_version_info().append_version_info(txn, count, row_group_start, row_group_end);
    }

    void row_group_t::commit_append(uint64_t commit_id, uint64_t row_group_start, uint64_t count) {
        OTB_ZONE_N("row_group::commit_append");
        auto vinfo = version_info();
        if (vinfo) {
            vinfo->commit_append(commit_id, row_group_start, count);
        }
        if (commit_id > current_version_) {
            current_version_ = commit_id;
        }
    }

    void row_group_t::abort_append(uint64_t row_group_start, uint64_t count) {
        OTB_ZONE_N("row_group::abort_append");
        auto vinfo = version_info();
        if (vinfo) {
            vinfo->abort_append(row_group_start, count);
        }
    }

    void row_group_t::snapshot_counts(append_cut_t& cut) {
        for (uint64_t c = 0; c < get_column_count(); c++) {
            get_column(c).snapshot_counts(cut);
        }
    }

    void row_group_t::snapshot_counts(uint64_t column, append_cut_t& cut) { get_column(column).snapshot_counts(cut); }

    core::result_wrapper_t<bool> row_group_t::revert_append(uint64_t row_group_start, cut_cursor_t& cut) {
        OTB_ZONE_N("row_group::revert_append");
        auto vinfo = version_info();
        if (vinfo) {
            vinfo->revert_append(row_group_start);
        }
        // Each column cuts back to the count the snapshot recorded for it (a LIST element column's is not
        // a row number). Best-effort: first refusal wins, count still shrinks.
        core::error_t first_error = core::error_t::no_error();
        for (uint64_t c = 0; c < get_column_count(); c++) {
            auto reverted = get_column(c).revert_append(cut);
            if (reverted.has_error() && !first_error.contains_error()) {
                first_error = reverted.error();
            }
        }
        if (row_group_start < this->count.load()) {
            this->count = row_group_start;
        }
        if (first_error.contains_error()) {
            return first_error;
        }
        return true;
    }

    core::result_wrapper_t<bool> row_group_t::initialize_append(row_group_append_state& append_state) {
        append_state.row_group = this;
        append_state.offset_in_row_group = count;
        append_state.states = std::make_unique<column_append_state[]>(get_column_count());
        for (uint64_t i = 0; i < get_column_count(); i++) {
            auto& col_data = get_column(i);
            append_state.states[i] = column_append_state{append_state.pbm};
            auto init = col_data.initialize_append(append_state.states[i]);
            if (init.has_error()) {
                return init; // out_of_memory
            }
        }
        return true;
    }

    core::result_wrapper_t<bool> row_group_t::append(row_group_append_state& state,
                                                     vector::data_chunk_t& chunk,
                                                     uint64_t chunk_offset,
                                                     uint64_t append_count) {
        OTB_ZONE_N("row_group::append");
        assert(chunk.column_count() == get_column_count());
        // The counts before this chunk: what a refused column cuts the row group back to.
        auto& piece_cut = state.parent.piece_cut;
        piece_cut.counts.clear();
        snapshot_counts(piece_cut);
        for (uint64_t i = 0; i < get_column_count(); i++) {
            auto& col_data = get_column(i);
            auto prev_allocation_size = col_data.allocation_size();
            auto appended = col_data.append(state.states[i], chunk.data[i], chunk_offset, append_count);
            allocation_size_ += col_data.allocation_size() - prev_allocation_size;
            if (appended.has_error()) {
                for (uint64_t c = 0; c <= i; c++) {
                    state.states[c].release_pins();
                }
                auto unwound = unwind_append(piece_cut, i + 1);
                if (unwound.contains_error()) {
                    return unwind_refused(appended.error(), unwound, collection_->resource());
                }
                return appended; // out_of_memory
            }
        }
        state.offset_in_row_group += append_count;
        return true;
    }

    core::error_t row_group_t::unwind_append(const append_cut_t& cut, uint64_t column_count) {
        auto* resource = collection_->resource();
        std::pmr::vector<uint64_t> before(resource);
        collect_disk_block_ids(before);
        core::error_t first_error = core::error_t::no_error();
        cut_cursor_t cursor(cut);
        for (uint64_t c = 0; c < column_count; c++) {
            auto reverted = get_column(c).revert_append(cursor);
            if (reverted.has_error() && !first_error.contains_error()) {
                first_error = reverted.error();
            }
        }
        std::pmr::vector<uint64_t> after(resource);
        collect_disk_block_ids(after);
        std::sort(before.begin(), before.end());
        before.erase(std::unique(before.begin(), before.end()), before.end());
        std::sort(after.begin(), after.end());
        std::pmr::vector<uint64_t> erased(resource);
        std::set_difference(before.begin(), before.end(), after.begin(), after.end(), std::back_inserter(erased));
        auto settled = collection_->settle_unwind(std::move(erased));
        if (first_error.contains_error()) {
            return first_error;
        }
        return settled;
    }

    core::error_t
    unwind_refused(const core::error_t& cause, const core::error_t& unwind, std::pmr::memory_resource* resource) {
        std::pmr::string what(cause.what, resource);
        what.append("; its unwind was refused: ");
        what.append(unwind.what);
        return core::error_t(core::error_code_t::data_corruption, std::move(what));
    }

    uint64_t row_group_t::committed_row_count() {
        auto* vi = version_info_.load();
        if (vi) {
            return count - vi->committed_deleted_count(count);
        }
        return count;
    }

    bool row_group_t::has_version_above(uint64_t watermark) {
        auto* vi = version_info_.load();
        if (!vi) {
            return false;
        }
        return vi->has_version_above(watermark, count);
    }

    void row_group_t::get_column_segment_info(uint64_t row_group_index, std::vector<column_segment_info>& result) {
        for (uint64_t col_idx = 0; col_idx < get_column_count(); col_idx++) {
            auto& col_data = get_column(col_idx);
            col_data.get_column_segment_info(row_group_index, {col_idx}, result);
        }
    }

    void row_group_t::collect_disk_block_ids(std::pmr::vector<uint64_t>& out) {
        for (auto& column : columns_) {
            if (column) {
                column->collect_disk_block_ids(out);
            }
        }
    }

    void row_group_t::collect_column_disk_block_ids(uint64_t column_index, std::pmr::vector<uint64_t>& out) {
        if (column_index >= columns_.size() || !columns_[column_index]) {
            return;
        }
        columns_[column_index]->collect_disk_block_ids(out);
    }

    class version_delete_state {
    public:
        version_delete_state(row_group_t& info,
                             uint64_t current_version,
                             uint64_t sub_id,
                             uint64_t command_id,
                             data_table_t& table,
                             int64_t base_row)
            : info(info)
            , table(table)
            , current_chunk(storage::INVALID_INDEX)
            , current_version(current_version)
            , sub_id(sub_id)
            , command_id(command_id)
            , base_row(base_row)
            , delete_count(0)
            , count(0) {}

        row_group_t& info;
        data_table_t& table;
        uint64_t current_chunk;
        uint64_t current_version;
        uint64_t sub_id;
        uint64_t command_id;
        int64_t rows[vector::DEFAULT_VECTOR_CAPACITY];
        int64_t base_row;
        uint64_t chunk_row;
        uint64_t delete_count;
        uint64_t count;

        void delete_row(int64_t row_id);
        void flush();
    };

    uint64_t row_group_t::delete_rows(data_table_t& table,
                                      int64_t* ids,
                                      uint64_t count,
                                      uint64_t transaction_id,
                                      uint64_t sub_id,
                                      uint64_t command_id) {
        OTB_ZONE_N("row_group::delete_rows");
        version_delete_state del_state(*this, transaction_id, sub_id, command_id, table, start);

        for (uint64_t i = 0; i < count; i++) {
            assert(ids[i] >= 0);
            assert(ids[i] >= start && ids[i] < start + static_cast<int64_t>(this->count));
            del_state.delete_row(ids[i]);
        }
        del_state.flush();
        return del_state.delete_count;
    }

    void row_group_t::commit_delete(uint64_t commit_id, uint64_t vector_idx, const delete_info& info) {
        auto vinfo = version_info();
        if (vinfo) {
            vinfo->commit_delete(vector_idx, commit_id, info);
        }
    }

    void row_group_t::commit_all_deletes(uint64_t txn_id, uint64_t commit_id) {
        OTB_ZONE_N("row_group::commit_all_deletes");
        auto vinfo = version_info();
        if (vinfo) {
            vinfo->commit_all_deletes(txn_id, commit_id);
        }
        if (commit_id >= current_version_) {
            current_version_ = commit_id + 1;
        }
    }

    void row_group_t::revert_all_deletes(uint64_t txn_id, revert_from_t from) {
        OTB_ZONE_N("row_group::revert_all_deletes");
        auto vinfo = version_info();
        if (vinfo) {
            vinfo->revert_all_deletes(txn_id, from);
        }
        // No current_version_ advance: unlike commit there is no new commit_id to publish.
    }

    row_version_manager_t& row_group_t::get_or_create_version_info() {
        auto vinfo = version_info();
        if (vinfo) {
            return *vinfo;
        }
        return *get_or_create_version_info_internal();
    }

    boost::intrusive_ptr<row_version_manager_t> row_group_t::get_or_create_version_info_ptr() {
        auto vinfo = version_info();
        if (vinfo) {
            return owned_version_info_;
        }
        return get_or_create_version_info_internal();
    }

    uint64_t row_group_t::calculate_size() {
        vector::indexing_vector_t temp_indexing(collection().resource(), count);
        transaction_data td(0, 0);
        td.snapshot_horizon = std::numeric_limits<uint64_t>::max();
        return indexing_vector(td,
                               static_cast<uint64_t>(start) / vector::DEFAULT_VECTOR_CAPACITY,
                               temp_indexing,
                               count);
    }

    uint64_t row_group_t::indexing_vector(transaction_data txn,
                                          uint64_t vector_idx,
                                          vector::indexing_vector_t& indexing_vector,
                                          uint64_t max_count) {
        auto vinfo = version_info();
        if (!vinfo) {
            return max_count;
        }
        // vector_idx is collection-absolute, version slots group-local: a later group would scan every row as visible.
        assert(start % static_cast<int64_t>(vector::DEFAULT_VECTOR_CAPACITY) == 0);
        const uint64_t base_vector_idx = static_cast<uint64_t>(start) / vector::DEFAULT_VECTOR_CAPACITY;
        assert(vector_idx >= base_vector_idx);
        return vinfo->indexing_vector(txn, vector_idx - base_vector_idx, indexing_vector, max_count);
    }

    boost::intrusive_ptr<row_version_manager_t> row_group_t::get_or_create_version_info_internal() {
        if (!owned_version_info_) {
            // Plain `new`, never the pmr resource: the ref count lives inside the manager, so `delete` matches.
            auto new_info = boost::intrusive_ptr<row_version_manager_t>(new row_version_manager_t(start));
            set_version_info(std::move(new_info));
        }
        return owned_version_info_;
    }

    row_version_manager_t* row_group_t::version_info() {
        // Deliberately unconditional: no "load delete info from disk" branch here.
        return version_info_;
    }

    void row_group_t::set_version_info(boost::intrusive_ptr<row_version_manager_t> version) {
        // Own first, publish second (see row_group.hpp): every caller today moves a group from no-manager to
        // manager, so ownership completes before the seq_cst store exposes the pointer to lock-free readers.
        // A caller clearing/replacing an existing manager must store the atomic first, or risk a dangling pointer.
        owned_version_info_ = std::move(version);
        version_info_ = owned_version_info_.get();
    }

    void version_delete_state::delete_row(int64_t row_id) {
        assert(row_id >= base_row);
        // row_id is collection-absolute; row_version_manager_t slots are group-local, so rebase by base_row.
        const uint64_t local_row = static_cast<uint64_t>(row_id - base_row);
        uint64_t vector_idx = local_row / vector::DEFAULT_VECTOR_CAPACITY;
        uint64_t idx_in_vector = local_row - vector_idx * vector::DEFAULT_VECTOR_CAPACITY;
        if (current_chunk != vector_idx) {
            flush();

            current_chunk = vector_idx;
            chunk_row = vector_idx * vector::DEFAULT_VECTOR_CAPACITY;
        }
        rows[count++] = static_cast<int64_t>(idx_in_vector);
    }

    void version_delete_state::flush() {
        if (count == 0) {
            return;
        }
        delete_count += info.get_or_create_version_info()
                            .delete_rows(current_chunk, current_version, sub_id, command_id, rows, count);
        count = 0;
    }
    namespace {
        storage::column_data_pointers_t to_column_pointers(const persistent_column_data_t& persistent) {
            storage::column_data_pointers_t out;
            out.count = persistent.count;
            out.segments = persistent.data_pointers;
            out.children.reserve(persistent.child_columns.size());
            for (const auto& child : persistent.child_columns) {
                out.children.push_back(to_column_pointers(*child));
            }
            return out;
        }

        persistent_column_data_t from_column_pointers(std::pmr::memory_resource* resource,
                                                      const storage::column_data_pointers_t& pointers) {
            persistent_column_data_t persistent(resource);
            persistent.count = pointers.count;
            persistent.data_pointers = pointers.segments;
            persistent.child_columns.reserve(pointers.children.size());
            for (const auto& child : pointers.children) {
                persistent.child_columns.push_back(
                    std::make_unique<persistent_column_data_t>(from_column_pointers(resource, child)));
            }
            return persistent;
        }
    } // namespace

    core::result_wrapper_t<storage::row_group_pointer_t>
    row_group_t::write_to_disk(storage::partial_block_manager_t& partial_block_manager) {
        OTB_ZONE_N("row_group::write_to_disk");
        storage::row_group_pointer_t pointer;
        pointer.row_start = static_cast<uint64_t>(start);
        pointer.tuple_count = count;

        auto col_count = get_column_count();
        pointer.data_pointers.reserve(col_count);

        for (uint64_t i = 0; i < col_count; i++) {
            auto persistent = columns_[i]->checkpoint(partial_block_manager);
            if (persistent.has_error()) {
                return persistent.convert_error<storage::row_group_pointer_t>(); // out_of_memory
            }
            pointer.data_pointers.push_back(to_column_pointers(persistent.value()));
        }

        return pointer;
    }

    core::result_wrapper_t<bool> row_group_t::transition_to_disk(storage::partial_block_manager_t& pbm) {
        OTB_ZONE_N("row_group::transition_to_disk");
        for (uint64_t i = 0; i < columns_.size(); i++) {
            if (!columns_[i]) {
                continue;
            }
            auto transitioned = columns_[i]->transition_to_disk(pbm);
            if (transitioned.has_error()) {
                return transitioned; // io_error / out_of_memory
            }
        }
        return true;
    }

    core::result_wrapper_t<bool> row_group_t::create_from_pointer(const storage::row_group_pointer_t& pointer) {
        count = pointer.tuple_count;
        auto col_count = get_column_count();
        // Built from the same metadata stream as this pointer, so a mismatch means corruption, not a subset to load.
        if (pointer.data_pointers.size() != col_count) {
            return core::error_t(
                core::error_code_t::data_corruption,
                std::pmr::string("row group load: column tree count does not match the table's columns",
                                 collection().resource()));
        }

        for (uint64_t i = 0; i < col_count; i++) {
            auto pcd = from_column_pointers(columns_[i]->resource(), pointer.data_pointers[i]);
            auto initialized = columns_[i]->initialize_column(pcd);
            if (initialized.has_error()) {
                return initialized; // data_corruption
            }
        }
        return true;
    }

#ifdef DEV_MODE
    const column_data_t* row_group_t::column_identity(uint64_t c) const {
        assert(c < columns_.size());
        return columns_[c].get();
    }

    uint64_t row_group_t::column_owner_count(uint64_t c) const {
        assert(c < columns_.size());
        return columns_[c] ? columns_[c]->use_count() : 0;
    }

    const row_version_manager_t* row_group_t::version_manager_identity() const { return owned_version_info_.get(); }

    const row_version_manager_t* row_group_t::version_manager_published() const { return version_info_.load(); }

    uint64_t row_group_t::version_manager_owner_count() const {
        return owned_version_info_ ? static_cast<uint64_t>(owned_version_info_->use_count()) : 0;
    }
#endif

} // namespace components::table