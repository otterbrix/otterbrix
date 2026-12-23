#pragma once

#include <components/table/storage_address.hpp>
#include <core/result_wrapper.hpp>

#include <actor-zeta/detail/future.hpp>
#include <components/base/collection_full_name.hpp>
#include <components/catalog/catalog_oids.hpp>
#include <components/context/context.hpp>
#include <components/log/log.hpp>
#include <components/physical_plan/operators/operator_data.hpp>
#include <components/physical_plan/operators/operator_write_data.hpp>

#include <chrono>
#include <memory_resource>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace components::expressions {
    class key_t;
}

namespace components::operators {

    enum class operator_type
    {
        unused = 0x0,
        empty,
        match,
        // Placed above the group operator (never over a scan), unlike `match`; rendered "Having".
        having,
        transfer_scan,
        index_scan,
        insert,
        insert_on_conflict,
        remove,
        update,
        sort,
        window,
        select,
        // Whole-row dedup layered outermost (under limit); rendered "Unique", not "Filter".
        distinct,
        // Wraps a terminal whose source can't apply a merged outer limit itself (UNION, a taken GROUP BY).
        limit,
        join,
        // Substituted for `join` by create_plan_join when the ON condition is a single eq(left.key, right.key).
        hash_join,
        aggregate,
        raw_data,
        function,
        union_op,
        recursive_cte,
        cte_scan,
        check_constraint,
        fk_check,
        fk_cascade,
        // Reads the child DML's constraint_input() and errors on a duplicate key.
        unique_constraint,
        sequence,
        create_collection,
        alter_column_add,
        alter_column_rename,
        alter_column_drop,
        alter_column_set_not_null,
        // Walks pg_depend at runtime, replacing the dispatcher BFS duplicated across the drop_* handlers.
        dynamic_cascade_delete,
        checkpoint,
        // session_catalog_t mutation stays in the dispatcher post-success; touches no shared state.
        set_setting,
        // PREPARE / DEALLOCATE: the session's store changes in the dispatcher after success, as a SET's settings do.
        prepared_statement,
        vacuum,
        register_udf,
        unregister_udf,
        register_cast,
        unregister_cast,
        // Invoked directly by the dispatcher: the manager-level txn_manager_ lives outside the
        // per-collection executor.
        commit_transaction,
        abort_transaction,
        begin_transaction,
        savepoint,
        release_savepoint,
        rollback_to_savepoint,
        computed_field_register,
        computed_field_unregister,
        // Self-resolving catalog read mirroring manager_disk_t::resolve_table without the dedicated actor message.
        resolve_table,
        resolve_namespace,
        resolve_database,
        // Composite-type reconstruction (relkind='c') is out of scope; stays on resolve_type_sync.
        resolve_type,
        resolve_constraint,
        resolve_type_names,
        allocate_oids,
        // What a backend took: the rows it answers, or the write it runs.
        remote_scan,
        remote_write,
        batch,
        // FETCH / MOVE and CLOSE of a portal: see operator_portal.hpp.
        portal_fetch,
        portal_close
    };

    enum class operator_state
    {
        created,
        executed,
        failed
    };

    // Drives Source -> streaming operators -> Sink one batch at a time, so peak memory is one batch
    // plus active sink state instead of the sum of materialized intermediates.
    enum class pipeline_role
    {
        source,
        streaming,
        sink
    };

    // One operator as EXPLAIN sees it; the views live until the sink returns.
    struct explain_entry_t {
        catalog::oid_t oid;
        uint64_t rows;
        std::chrono::nanoseconds time;
        uint64_t loops;
        std::string_view label;
        std::span<const std::pmr::string> details;
    };

    // Raw fn-pointers + void* ctx, not std::function: no IR type crosses into components.
    struct explain_sink {
        void (*on_node)(void*, const explain_entry_t&);
        void (*on_end)(void*);
        void* ctx;
        void begin(const explain_entry_t& entry) const { on_node(ctx, entry); }
        void end() const { on_end(ctx); }
    };

    class operator_t : public boost::intrusive_ref_counter<operator_t> {
    public:
        using ptr = boost::intrusive_ptr<operator_t>;

        operator_t() = delete;
        operator_t(const operator_t&) = delete;
        operator_t(operator_t&&) = default;
        operator_t& operator=(const operator_t&) = delete;
        operator_t& operator=(operator_t&&) = default;

        operator_t(std::pmr::memory_resource* resource, log_t log, operator_type type);

        virtual ~operator_t() = default;

        void prepare();

        // The executor opens every source of a plan before pumping any, so backend fetches overlap.
        [[nodiscard]] actor_zeta::unique_future<core::error_t> open(pipeline::context_t* ctx) { return open_impl(ctx); }

        // Is this operator opened, and its open awaited, before any piece of the plan is driven, although it is not
        // a source? For an operator whose open_impl refuses the plan: the refusal then comes before any piece below
        // it, or beside it, computes a row.
        [[nodiscard]] bool opens_at_start() const noexcept { return opens_at_start_impl(); }

        // Does no further input change what this operator emits: is its LIMIT full? The executor asks after each batch
        // it pushed, and ends the pipeline's input once an operator below the first write answers true.
        [[nodiscard]] bool input_satisfied() const noexcept { return input_satisfied_impl(); }

        virtual actor_zeta::unique_future<void> await_async_and_resume(pipeline::context_t* ctx);

        // Default is `sink`; only a SOURCE or a STREAMING operator needs to override this.
        [[nodiscard]] virtual pipeline_role role() const noexcept { return pipeline_role::sink; }

        [[nodiscard]] virtual bool produces_query_rows() const noexcept { return false; }

        // std::nullopt ends the stream. Every chunk is data, an empty one or one without columns included.
        [[nodiscard]] virtual actor_zeta::unique_future<core::result_wrapper_t<std::optional<vector::data_chunk_t>>>
        source_next(pipeline::context_t* ctx);

        [[nodiscard]] virtual bool holds_open_cursor() const noexcept { return false; }

        // A live, un-released cursor permanently gates compact(); idempotent.
        [[nodiscard]] virtual actor_zeta::unique_future<void> release_cursor(pipeline::context_t* ctx);

        // Synchronous: the executor owns the cross-actor await drive, operators never self-send.
        [[nodiscard]] virtual core::error_t
        push(pipeline::context_t* ctx, vector::data_chunk_t&& input, chunks_vector_t& out);

        [[nodiscard]] virtual core::error_t finalize(pipeline::context_t* ctx, chunks_vector_t& out);

        // The executor drives this operator's await_async_and_resume after the pump completes.
        [[nodiscard]] virtual bool needs_async_finalize() const noexcept { return false; }

        // Catalog-mode DML returns 0 too: its single-shot path must not be mid-flushed.
        [[nodiscard]] virtual uint64_t buffered_rows() const noexcept { return 0; }

        [[nodiscard]] uint64_t flush_row_threshold(uint64_t engine) const noexcept {
            return flush_row_threshold_impl(engine);
        }

        // The rows a write changed; the executor reads it from the plan root of an INSERT / UPDATE / DELETE.
        [[nodiscard]] uint64_t written() const noexcept { return written_; }
        // Of an INSERT, the first value its storage generated for an auto-increment column; 0 when it generated none.
        [[nodiscard]] uint64_t generated_id() const noexcept { return generated_id_; }

        // Covers per-run streaming state reset_for_reuse() doesn't reach (a source's cursor, a
        // sink's built accumulator); the recursive-CTE driver calls both on every node per pass.
        virtual void reset_pipeline_state() noexcept {}

        bool is_executed() const;
        bool is_root() const noexcept;
        void set_as_root() noexcept;

        virtual std::pmr::memory_resource* resource() const noexcept;
        log_t& log() noexcept;

        [[nodiscard]] ptr left() const noexcept;
        [[nodiscard]] ptr right() const noexcept;
        [[nodiscard]] operator_state state() const noexcept;
        [[nodiscard]] operator_type type() const noexcept;
        const operator_data_ptr& output() const;

        // A DML operator snapshots these before overwriting output_ with the RETURNING chunk, so a
        // constraint driven after the DML can still read the written rows.
        const operator_data_ptr& constraint_input() const noexcept { return constraint_input_; }
        void set_children(ptr left, ptr right = nullptr);
        void set_output(operator_data_ptr data);
        void mark_executed();
        void mark_failed() noexcept { state_ = operator_state::failed; }
        void reset_for_reuse() noexcept {
            state_ = operator_state::created;
            output_ = nullptr;
            constraint_input_ = nullptr;
            emitted_ = false;
        }
        void clear(); //todo: replace by copy

        // Rebuilds the message on this operator's resource, so an &&-overload could reintroduce
        // producer-arena adoption.
        void set_error(const core::error_t& error);
        bool has_error() const noexcept;
        const core::error_t& get_error() const noexcept;

        // Operators that emit a typed result over zero input rows override this to avoid the NA sentinel.
        virtual void set_output_types(const std::pmr::vector<types::complex_logical_type>& types);

        // Written only by pump_pipeline_ when ctx->analyze is set; read only by the EXPLAIN renderer.
        void record_analyze(uint64_t rows, std::chrono::nanoseconds dt) noexcept {
            analyze_rows_ += rows;
            analyze_time_ += dt;
        }
        void bump_analyze_loop() noexcept { ++analyze_loops_; }

        // Scans override to add their table oid; lateral/recursive override to recurse into private sub-plans.
        void explain(const explain_sink& s) const { explain_impl(s); }

        // What EXPLAIN prints for this operator: its line, and the lines printed under it.
        [[nodiscard]] std::pmr::string explain_label() const;
        [[nodiscard]] std::pmr::vector<std::pmr::string> explain_details() const { return explain_details_impl(); }

    protected:
        // Allocates nothing for an operator that overrides neither explain_*_impl.
        void explain_begin(const explain_sink& s, catalog::oid_t oid) const;

        // Prevents constant creation of empty chunks just to pass its schema
        void note_emitted() noexcept { emitted_ = true; }
        [[nodiscard]] bool emitted() const noexcept { return emitted_; }

        std::pmr::memory_resource* resource_;
        log_t log_;

        ptr left_{nullptr};
        ptr right_{nullptr};
        operator_data_ptr output_{nullptr};
        operator_write_data_ptr modified_{nullptr};
        operator_data_ptr constraint_input_{nullptr};
        uint64_t written_ = 0;
        uint64_t generated_id_ = 0;

    private:
        virtual actor_zeta::unique_future<core::error_t> open_impl(pipeline::context_t* ctx);
        virtual bool opens_at_start_impl() const noexcept { return false; }
        virtual bool input_satisfied_impl() const noexcept { return false; }
        virtual uint64_t flush_row_threshold_impl(uint64_t engine) const noexcept { return engine; }

        // Empty: the engine's name for type(), e.g. "Seq Scan", "Hash Join", "Remote Query".
        virtual std::pmr::string explain_label_impl() const { return std::pmr::string{resource_}; }
        virtual std::pmr::vector<std::pmr::string> explain_details_impl() const {
            return std::pmr::vector<std::pmr::string>{resource_};
        }

        // Non-pure: operator_t has concrete leaf subclasses that don't override it.
        virtual void explain_impl(const explain_sink& s) const {
            explain_begin(s, catalog::INVALID_OID);
            if (left_) {
                left_->explain(s);
            }
            if (right_) {
                right_->explain(s);
            }
            s.end();
        }

        operator_type type_;
        operator_state state_{operator_state::created};
        bool root{false};
        bool prepared_{false};
        bool emitted_{false};
        core::error_t error_;
        uint64_t analyze_rows_{0};
        std::chrono::nanoseconds analyze_time_{std::chrono::nanoseconds::zero()};
        uint64_t analyze_loops_{0};
    };

    class read_only_operator_t : public operator_t {
    public:
        read_only_operator_t(std::pmr::memory_resource* resource, log_t log, operator_type type);
    };

    class read_write_operator_t : public operator_t {
    public:
        read_write_operator_t(std::pmr::memory_resource* resource, log_t log, operator_type type);
    };

    using operator_ptr = operator_t::ptr;

    // EXPLAIN's line of an operator over a table of a connection: `verb` as PostgreSQL 18 names a foreign table's
    // operator, then `name`; empty for a table of otterbrix's own (the line is then the engine's name for the operator).
    std::pmr::string foreign_label(std::pmr::memory_resource* resource,
                                   const table::storage_address_t& address,
                                   std::string_view verb,
                                   std::string_view name);

} // namespace components::operators
