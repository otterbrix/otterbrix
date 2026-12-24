#pragma once

#include <atomic>
#include <functional>
#include <utility>
#include <vector>

#include <actor-zeta.hpp>
#include <actor-zeta/actor/actor_mixin.hpp>
#include <actor-zeta/actor/dispatch.hpp>
#include <actor-zeta/actor/dispatch_traits.hpp>
#include <actor-zeta/detail/future.hpp>

#include <core/spinlock/spinlock.hpp>

#include <components/casts/cast_entry.hpp>
#include <components/compute/function.hpp>
#include <components/cursor/cursor.hpp>
#include <components/log/log.hpp>
#include <components/logical_plan/execution_plan.hpp>
#include <components/session/session.hpp>
#include <components/sql/parser/extension.hpp>
#include <components/sql/transformer/transformer.hpp>
#include <components/vector/vector.hpp>

#include <services/dispatcher/dispatcher.hpp>

namespace otterbrix {

    using components::session::session_id_t;

    class wrapper_dispatcher_t final : public actor_zeta::actor::actor_mixin<wrapper_dispatcher_t> {
    public:
        template<typename T>
        using unique_future = actor_zeta::unique_future<T>;

        using dispatch_traits = actor_zeta::dispatch_traits<>;

        /// blocking method
        wrapper_dispatcher_t(std::pmr::memory_resource*, actor_zeta::address_t manager_dispatcher, log_t& log);
        ~wrapper_dispatcher_t();

        std::pmr::memory_resource* resource() const noexcept { return resource_; }
        auto make_type() const noexcept -> const char*;
        actor_zeta::behavior_t behavior(actor_zeta::mailbox::message* msg);

        [[nodiscard]] std::pair<bool, actor_zeta::detail::enqueue_result>
        enqueue_impl(actor_zeta::mailbox::message_ptr msg);

        // `schema`: [[connection.]database.]schema, completed with the session's place; empty is the place's schema.
        auto register_udf(const session_id_t& session,
                          components::compute::function_ptr function,
                          const qualified_name_t& schema = {}) -> core::error_t;
        // RESTRICT (the default) refuses while a view calls the function; CASCADE drops those views too. `schema` as
        // register_udf's.
        auto
        unregister_udf(const session_id_t& session,
                       const std::string& function_name,
                       const std::pmr::vector<components::types::complex_logical_type>& inputs,
                       components::catalog::drop_behavior_t behavior = components::catalog::drop_behavior_t::restrict_,
                       const qualified_name_t& schema = {}) -> core::error_t;
        auto register_cast(const session_id_t& session,
                           const components::types::complex_logical_type& source,
                           const components::types::complex_logical_type& target,
                           components::casts::cast_entry entry) -> core::error_t;
        auto unregister_cast(const session_id_t& session,
                             const components::types::complex_logical_type& source,
                             const components::types::complex_logical_type& target) -> core::error_t;
        auto execute_plan(const session_id_t& session, components::logical_plan::execution_plan_t plan)
            -> components::cursor::cursor_t_ptr;
        // `render_id` selects the per-query EXPLAIN renderer slot (0 = built-in postgres default);
        // stamped onto the plan before send. Inert for non-EXPLAIN queries.
        auto execute_sql(const session_id_t& session, const std::string& query, uint32_t render_id = 0)
            -> components::cursor::cursor_t_ptr;
        auto execute_sql_with_params(const session_id_t& session,
                                     const std::string& query,
                                     const std::vector<std::pair<size_t, components::vector::vector_t>>& params,
                                     uint32_t render_id = 0) -> components::cursor::cursor_t_ptr;
        // COPY ... FROM STDIN `query` with `data`, all of it (the CopyData the client sent, joined): one statement of
        // the session that inserts the rows, text or CSV, as INSERT inserts VALUES. The cursor counts the rows.
        auto copy_from(const session_id_t& session, const std::string& query, std::string_view data)
            -> components::cursor::cursor_t_ptr;
        // What PostgreSQL 18's Parse and Describe answer for `query`: a cursor without rows whose type_data() are the
        // result columns and whose parameter_types()[n-1] is the type of $n. `params` are values bound as a Bind binds
        // them (Describe of a portal); the rest are typed by their context. Nothing is planned or run, and no storage
        // of a table gets a message.
        auto describe_sql(const session_id_t& session,
                          const std::string& query,
                          const std::vector<std::pair<size_t, components::vector::vector_t>>& params = {})
            -> components::cursor::cursor_t_ptr;
        // The next `count` rows of the portal a window (execution_plan_t::fetch_window) left open, as FETCH count of it.
        auto fetch_next(const session_id_t& session, std::uint64_t portal_id, std::uint64_t count)
            -> components::cursor::cursor_t_ptr;
        // Closes the portal a window left open, as CLOSE of it.
        auto close_cursor(const session_id_t& session, std::uint64_t portal_id) -> components::cursor::cursor_t_ptr;
        auto set_timezone(const session_id_t& session, std::string timezone_name) -> components::cursor::cursor_t_ptr;
        // Ends the session (manager_dispatcher_t::close_session); a failed rollback reaches only the log.
        void close_session(const session_id_t& session);

        auto add_parser_extension(components::sql::parser::parser_extension_t extension)
            -> core::result_wrapper_t<const components::sql::parser::parser_extension_t*>;

        // Register a host EXPLAIN renderer at registry slot `id` for standard `EXPLAIN` / `EXPLAIN
        // ANALYZE` output (fanned out to every executor). No SQL change — a query selects a slot via
        // `execute_sql(..., render_id)` or `execution_plan_t::explain_render_id`. Slot 0 = postgres.
        auto set_explain_renderer(uint32_t id, services::collection::explain_render_fn fn) -> core::error_t;

    private:
        std::pmr::memory_resource* resource_;
        actor_zeta::address_t manager_dispatcher_;
        log_t log_;
        components::sql::parser::parser_extension_registry_t parser_extensions_;
        std::atomic_int i = 0;

        // The one statement of `query`, parsed on `arena`; nullptr when it holds none (empty, a comment, a bare ';').
        auto parse_statement_(std::pmr::memory_resource* arena, const std::string& query)
            -> core::result_wrapper_t<Node*>;
        auto send_plan(const session_id_t& session, components::logical_plan::execution_plan_t node)
            -> components::cursor::cursor_t_ptr;
        // Invalid query still have to go through regular transaction path
        auto send_failed_plan(const session_id_t& session, core::error_t error) -> components::cursor::cursor_t_ptr;
        // A plan of the one node, the way a parsed statement goes.
        auto execute_node_(const session_id_t& session, components::logical_plan::node_ptr node) -> core::error_t;
    };

} // namespace otterbrix
