#include "wrapper_dispatcher.hpp"
#include <components/logical_plan/node_cursor.hpp>
#include <components/logical_plan/node_register_cast.hpp>
#include <components/logical_plan/node_register_udf.hpp>
#include <components/logical_plan/node_set_setting.hpp>
#include <components/logical_plan/node_unregister_udf.hpp>
#include <components/sql/parser/parser.h>
#include <components/sql/transformer/transform_result.hpp>
#include <components/sql/transformer/utils.hpp>
#include <core/executor.hpp>
#include <core/pmr.hpp>
#include <core/tracy/tracy.hpp>
#include <services/dispatcher/dispatcher.hpp>
#include <thread>

using namespace components::cursor;

namespace otterbrix {

    wrapper_dispatcher_t::wrapper_dispatcher_t(std::pmr::memory_resource* resource,
                                               actor_zeta::address_t manager_dispatcher,
                                               log_t& log)
        : actor_zeta::actor::actor_mixin<wrapper_dispatcher_t>()
        , resource_(resource)
        , manager_dispatcher_(std::move(manager_dispatcher))
        , log_(log.clone()) {}

    wrapper_dispatcher_t::~wrapper_dispatcher_t() { trace(log_, "delete wrapper_dispatcher_t"); }

    actor_zeta::behavior_t wrapper_dispatcher_t::behavior(actor_zeta::mailbox::message* /*msg*/) { co_return; }

    auto wrapper_dispatcher_t::make_type() const noexcept -> const char* { return "wrapper_dispatcher"; }

    [[nodiscard]] std::pair<bool, actor_zeta::detail::enqueue_result>
    wrapper_dispatcher_t::enqueue_impl(actor_zeta::mailbox::message_ptr msg) {
        // Dead in production — wrapper.address() is never a send target. Exists
        // only to satisfy the has_enqueue_impl concept; do not delete. The
        // schedule hint is ignored because manager_dispatcher is an actor_mixin
        // whose drain loop runs from its own resume(), not scheduler->enqueue.
        auto [_, res] = manager_dispatcher_.enqueue_impl(std::move(msg));
        return {false, res};
    }

    auto wrapper_dispatcher_t::register_udf(const session_id_t& session,
                                            components::compute::function_ptr function,
                                            const qualified_name_t& schema) -> core::error_t {
        trace(log_,
              "wrapper_dispatcher_t::register_udf session: {}, function name : {} ",
              session.data(),
              function->name());
        return execute_node_(
            session,
            boost::intrusive_ptr(
                new components::logical_plan::node_register_udf_t(resource(), std::move(function), schema)));
    }

    auto wrapper_dispatcher_t::set_explain_renderer(uint32_t id, services::collection::explain_render_fn fn)
        -> core::error_t {
        // Host→dispatcher half of the renderer send; the dispatcher→executor fan-out lives in
        // dispatcher.cpp — keep the two send sites in step.
        auto [_, future] =
            actor_zeta::otterbrix::send(manager_dispatcher_,
                                        &services::dispatcher::manager_dispatcher_t::set_explain_renderer,
                                        id,
                                        fn);
        return actor_zeta::otterbrix::wait_ready(future);
    }

    auto wrapper_dispatcher_t::unregister_udf(const session_id_t& session,
                                              const std::string& function_name,
                                              const std::pmr::vector<components::types::complex_logical_type>& inputs,
                                              components::catalog::drop_behavior_t behavior,
                                              const qualified_name_t& schema) -> core::error_t {
        trace(log_,
              "wrapper_dispatcher_t::unregister_udf session: {}, function name : {} ",
              session.data(),
              function_name);
        return execute_node_(session,
                             boost::intrusive_ptr(new components::logical_plan::node_unregister_udf_t(
                                 resource(),
                                 core::function_name_t{function_name},
                                 std::pmr::vector<components::types::complex_logical_type>(inputs, resource()),
                                 behavior,
                                 schema)));
    }

    auto wrapper_dispatcher_t::register_cast(const session_id_t& session,
                                             const components::types::complex_logical_type& source,
                                             const components::types::complex_logical_type& target,
                                             components::casts::cast_entry entry) -> core::error_t {
        trace(log_, "wrapper_dispatcher_t::register_cast session: {}", session.data());
        return execute_node_(
            session,
            boost::intrusive_ptr(
                new components::logical_plan::node_register_cast_t(resource(), source, target, entry)));
    }

    auto wrapper_dispatcher_t::unregister_cast(const session_id_t& session,
                                               const components::types::complex_logical_type& source,
                                               const components::types::complex_logical_type& target) -> core::error_t {
        trace(log_, "wrapper_dispatcher_t::unregister_cast session: {}", session.data());
        return execute_node_(
            session,
            boost::intrusive_ptr(new components::logical_plan::node_unregister_cast_t(resource(), source, target)));
    }

    auto wrapper_dispatcher_t::execute_node_(const session_id_t& session, components::logical_plan::node_ptr node)
        -> core::error_t {
        auto cursor = execute_plan(
            session,
            components::logical_plan::execution_plan_t{resource(),
                                                       std::move(node),
                                                       components::logical_plan::make_parameter_node(resource())});
        return cursor->is_error() ? core::error_on(resource(), cursor->get_error()) : core::error_t::no_error();
    }

    auto wrapper_dispatcher_t::execute_plan(const session_id_t& session,
                                            components::logical_plan::execution_plan_t plan) -> cursor_t_ptr {
        OTB_ZONE_N("wrapper_dispatcher::execute_plan");
        using namespace components::logical_plan;
        if (!plan.parameters) {
            plan.parameters = make_parameter_node(resource());
        }
        trace(log_, "wrapper_dispatcher_t::execute session: {}", session.data());
        return send_plan(session, std::move(plan));
    }

    cursor_t_ptr wrapper_dispatcher_t::execute_sql(const components::session::session_id_t& session,
                                                   const std::string& query,
                                                   uint32_t render_id) {
        OTB_ZONE_N("wrapper_dispatcher::execute_sql");
        using namespace components::sql::transform;

        trace(log_, "wrapper_dispatcher_t::execute sql session: {}", session.data());
        core::pmr::arena_resource_t parser_arena(resource());
        auto parsed = parse_statement_(&parser_arena, query);
        if (parsed.has_error()) {
            return send_failed_plan(session, parsed.error());
        }
        if (parsed.value() == nullptr) {
            return execute_plan(session, components::logical_plan::execution_plan_t{resource()});
        }
        transformer local_transformer(resource(), query.c_str(), &parser_extensions_);
        if (auto result = local_transformer.transform(*parsed.value()).finalize(); result.has_error()) {
            return send_failed_plan(session, result.error());
        } else {
            // Stamp the host-selected EXPLAIN renderer slot onto the plan before send; it rides the
            // plan by value into the executor (inert for a non-EXPLAIN plan; 0 = postgres default).
            auto plan = std::move(result.value());
            plan.explain_render_id = render_id;
            return execute_plan(session, std::move(plan));
        }
    }

    cursor_t_ptr wrapper_dispatcher_t::copy_from(const components::session::session_id_t& session,
                                                 const std::string& query,
                                                 std::string_view data) {
        OTB_ZONE_N("wrapper_dispatcher::copy_from");
        using namespace components::sql::transform;

        trace(log_, "wrapper_dispatcher_t::copy_from session: {}, bytes: {}", session.data(), data.size());
        core::pmr::arena_resource_t parser_arena(resource());
        auto parsed = parse_statement_(&parser_arena, query);
        if (parsed.has_error()) {
            return send_failed_plan(session, parsed.error());
        }
        if (parsed.value() == nullptr || nodeTag(parsed.value()) != T_CopyStmt) {
            return send_failed_plan(
                session,
                core::error_t{core::error_code_t::invalid_parameter,
                              std::pmr::string{"copy_from takes a COPY ... FROM STDIN", resource()}});
        }
        transformer local_transformer(resource(), query.c_str(), &parser_extensions_);
        auto result = local_transformer.transform_copy(*parsed.value(), data).finalize();
        if (result.has_error()) {
            return send_failed_plan(session, result.error());
        }
        return execute_plan(session, std::move(result.value()));
    }

    cursor_t_ptr
    wrapper_dispatcher_t::describe_sql(const components::session::session_id_t& session,
                                       const std::string& query,
                                       const std::vector<std::pair<size_t, components::vector::vector_t>>& params) {
        OTB_ZONE_N("wrapper_dispatcher::describe_sql");
        using namespace components::sql::transform;

        trace(log_, "wrapper_dispatcher_t::describe sql session: {}", session.data());
        core::pmr::arena_resource_t parser_arena(resource());
        auto parsed = parse_statement_(&parser_arena, query);
        if (parsed.has_error()) {
            return send_failed_plan(session, parsed.error());
        }
        if (parsed.value() == nullptr) {
            return execute_plan(session, components::logical_plan::execution_plan_t{resource()});
        }
        transformer local_transformer(resource(), query.c_str(), &parser_extensions_);
        auto binder = local_transformer.transform(*parsed.value());
        for (const auto& [id, value] : params) {
            binder.bind(id, value);
        }
        auto finalized = binder.finalize_for_describe();
        if (finalized.has_error()) {
            return send_failed_plan(session, finalized.error());
        }
        auto plan = std::move(finalized.value());
        plan.explain = plan.explain == components::logical_plan::explain_type::none
                           ? components::logical_plan::explain_type::describe
                           : components::logical_plan::explain_type::describe_explain;
        return execute_plan(session, std::move(plan));
    }

    core::result_wrapper_t<Node*> wrapper_dispatcher_t::parse_statement_(std::pmr::memory_resource* arena,
                                                                         const std::string& query) {
        OTB_ZONE_N("wrapper_dispatcher::parse_statement");
        auto parsed = raw_parser(arena, query.c_str(), parser_extensions_);
        if (parsed.has_error()) {
            // error_on: the message lives on the arena, which ends with the caller
            return core::error_on(resource(), parsed.error());
        }
        List* parse_tree = parsed.value();

        // parser.h: the list may be EMPTY (no statement, not an error) or hold MORE than one --
        // linitial() alone reads past the end on empty and silently drops all but the first.
        if (list_length(parse_tree) == 0) {
            return static_cast<Node*>(nullptr);
        }
        if (list_length(parse_tree) > 1) {
            std::pmr::string msg{"the query contains ", resource()};
            msg += std::to_string(list_length(parse_tree));
            msg += " statements; one statement per call is supported — nothing was executed";
            return core::error_t(core::error_code_t::unimplemented_yet, std::move(msg));
        }
        void* parse_result = linitial(parse_tree);
        if (!parse_result) {
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{"the parser produced a statement with no node in it", resource()});
        }
        return &components::sql::transform::pg_cell_to_node_cast(parse_result);
    }

    cursor_t_ptr wrapper_dispatcher_t::execute_sql_with_params(
        const components::session::session_id_t& session,
        const std::string& query,
        const std::vector<std::pair<size_t, components::vector::vector_t>>& params,
        uint32_t render_id) {
        OTB_ZONE_N("wrapper_dispatcher::execute_sql_with_params");
        using namespace components::sql::transform;

        trace(log_, "wrapper_dispatcher_t::execute sql (params) session: {}", session.data());
        core::pmr::arena_resource_t parser_arena(resource());
        auto parsed = parse_statement_(&parser_arena, query);
        if (parsed.has_error()) {
            return send_failed_plan(session, parsed.error());
        }
        if (parsed.value() == nullptr) {
            return execute_plan(session, components::logical_plan::execution_plan_t{resource()});
        }
        transformer local_transformer(resource(), query.c_str(), &parser_extensions_);
        auto binder = local_transformer.transform(*parsed.value());
        for (const auto& [id, value] : params) {
            binder.bind(id, value);
        }

        auto finalized = binder.finalize();
        if (finalized.has_error()) {
            return send_failed_plan(session, finalized.error());
        }
        auto& plan = std::move(finalized).value();
        // Stamp the host-selected EXPLAIN renderer slot (mirrors execute_sql); inert for non-EXPLAIN.
        plan.explain_render_id = render_id;
        return execute_plan(session, std::move(plan));
    }

    auto wrapper_dispatcher_t::add_parser_extension(components::sql::parser::parser_extension_t extension)
        -> core::result_wrapper_t<const components::sql::parser::parser_extension_t*> {
        return parser_extensions_.add(std::move(extension));
    }

    auto wrapper_dispatcher_t::fetch_next(const session_id_t& session, std::uint64_t portal_id, std::uint64_t count)
        -> cursor_t_ptr {
        return send_plan(session,
                         components::logical_plan::execution_plan_t{
                             resource(),
                             components::logical_plan::make_node_fetch(resource(), portal_id, count),
                             components::logical_plan::make_parameter_node(resource())});
    }

    auto wrapper_dispatcher_t::close_cursor(const session_id_t& session, std::uint64_t portal_id) -> cursor_t_ptr {
        return send_plan(session,
                         components::logical_plan::execution_plan_t{
                             resource(),
                             components::logical_plan::make_node_close_cursor(resource(), portal_id),
                             components::logical_plan::make_parameter_node(resource())});
    }

    auto wrapper_dispatcher_t::set_timezone(const session_id_t& session, std::string timezone_name) -> cursor_t_ptr {
        auto node = components::logical_plan::make_node_set_setting(resource(),
                                                                    components::catalog::setting_scope_t::session,
                                                                    components::catalog::setting_id::timezone,
                                                                    std::move(timezone_name));
        return send_plan(
            session,
            components::logical_plan::execution_plan_t{resource(),
                                                       node,
                                                       components::logical_plan::make_parameter_node(resource())});
    }

    void wrapper_dispatcher_t::close_session(const session_id_t& session) {
        trace(log_, "wrapper_dispatcher_t::close_session session: {}", session.data());
        auto [_, future] = actor_zeta::otterbrix::send(manager_dispatcher_,
                                                       &services::dispatcher::manager_dispatcher_t::close_session,
                                                       session);
        actor_zeta::otterbrix::wait_ready(future);
    }

    cursor_t_ptr wrapper_dispatcher_t::send_plan(const session_id_t& session,
                                                 components::logical_plan::execution_plan_t plan) {
        OTB_ZONE_N("wrapper_dispatcher::send_plan");
        // Guarded at the CALL SITE, not inside trace(): the argument is evaluated before
        // trace() is entered, so rendering the whole plan tree happened at every log level,
        // including off, and was then discarded.
        if (log_.should_log(log_t::level::trace)) {
            trace(log_,
                  "wrapper_dispatcher_t::send_plan session: {}, {} ",
                  session.data(),
                  plan.sub_queries.empty() ? "empty" : plan.sub_queries.back()->to_string());
        }
        assert(plan.parameters);

        auto [_, future] = actor_zeta::otterbrix::send(manager_dispatcher_,
                                                       &services::dispatcher::manager_dispatcher_t::execute_plan,
                                                       session,
                                                       std::move(plan));

        return actor_zeta::otterbrix::wait_ready(future);
    }

    cursor_t_ptr wrapper_dispatcher_t::send_failed_plan(const session_id_t& session, core::error_t error) {
        auto [_, future] = actor_zeta::otterbrix::send(manager_dispatcher_,
                                                       &services::dispatcher::manager_dispatcher_t::refuse_statement,
                                                       session,
                                                       std::move(error));
        return actor_zeta::otterbrix::wait_ready(future);
    }

} // namespace otterbrix