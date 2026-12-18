#include "operator_register_udf.hpp"

#include "catalog_util.hpp"
#include "operator_dynamic_cascade_delete.hpp"
#include "single_oid_round.hpp"

#include <components/base/collection_full_name.hpp>
#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/ddl_metadata_builder.hpp>
#include <components/catalog/system_table_schemas.hpp>
#include <components/context/context.hpp>
#include <services/disk/manager_disk.hpp>

#include <algorithm>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

namespace components::operators {
    namespace catalog = components::catalog;

    operator_register_udf_t::operator_register_udf_t(std::pmr::memory_resource* resource,
                                                     log_t log,
                                                     components::compute::function_ptr function,
                                                     components::compute::function_uid uid,
                                                     components::catalog::oid_t schema_oid)
        : read_only_operator_t(resource, std::move(log), operator_type::register_udf)
        , schema_oid_(schema_oid)
        , function_(std::move(function))
        , uid_(uid) {}

    actor_zeta::unique_future<void> operator_register_udf_t::await_async_and_resume(pipeline::context_t* ctx) {
        if (!function_) {
            set_error(
                core::error_t{core::error_code_t::internal_error,
                              std::pmr::string{"register_udf: the plan node carries no function payload", resource_}});
            mark_failed();
            co_return;
        }

        const std::string func_name{function_->name()};
        auto expanded = catalog::proc_rows(resource_, *function_);
        if (expanded.has_error()) {
            set_error(expanded.error());
            mark_failed();
            co_return;
        }
        const auto& signatures = expanded.value();

        components::execution_context_t exec_ctx{ctx->session, ctx->txn, {}};

        // 1. PostgreSQL 18 ProcedureCreate, one pg_proc row per argument list of each kernel signature: a row with
        //    this name and these inputs is kept (oid, and the edges of what depends on it) and rewritten, because
        //    prouid belongs to this process; other inputs are another function, a row of its own next to the old
        //    ones. A built-in of the name is another schema's function. A signature the statement's registry holds
        //    was refused before this runs.
        std::pmr::vector<catalog::oid_t> row_oids(signatures.size(), catalog::INVALID_OID, resource_);
        std::pmr::vector<catalog::oid_t> rewritten(resource_);
        if (ctx->disk_address != actor_zeta::address_t::empty_address()) {
            auto [_rfbn, rfbnf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                              &services::disk::manager_disk_t::resolve_function_by_name,
                                                              exec_ctx,
                                                              func_name);
            auto matches_r = co_await std::move(rfbnf);
            if (matches_r.has_error()) {
                // A pg_proc read that FAILED is not "the name is free". Reporting it as one is
                // how an unreadable catalog became a duplicate row and a successful statement.
                set_error(matches_r.error());
                mark_failed();
                co_return;
            }
            const auto& matches = matches_r.value();
            for (std::size_t i = 0; i < signatures.size(); ++i) {
                const auto& wanted = signatures[i];
                const auto existing = std::find_if(matches.begin(), matches.end(), [&](const auto& m) {
                    return m.namespace_oid == schema_oid_ &&
                           m.signature.proargmatchers == wanted.signature.proargmatchers &&
                           std::equal(m.proargtypes.begin(),
                                      m.proargtypes.end(),
                                      wanted.arguments.proargtypes.begin(),
                                      wanted.arguments.proargtypes.end());
                });
                if (existing == matches.end()) {
                    continue;
                }
                if (existing->signature != wanted.signature) {
                    set_error(core::error_t{core::error_code_t::invalid_function_definition,
                                            std::pmr::string{"register_udf: cannot change return type of existing "
                                                             "function \"" +
                                                                 func_name + "\"\nHINT: Use unregister_udf first.",
                                                             resource_}});
                    mark_failed();
                    co_return;
                }
                row_oids[i] = existing->oid;
                rewritten.push_back(existing->oid);
            }
        }

        // 2. The oid of each new row.
        if (ctx->disk_address != actor_zeta::address_t::empty_address()) {
            const auto missing =
                static_cast<std::size_t>(std::count(row_oids.begin(), row_oids.end(), catalog::INVALID_OID));
            if (missing > 0) {
                auto [_oa, oaf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                              &services::disk::manager_disk_t::allocate_oids_batch,
                                                              ctx->txn,
                                                              missing);
                auto allocated = co_await std::move(oaf);
                if (allocated.has_error()) {
                    set_error(allocated.error());
                    mark_failed();
                    co_return;
                }
                std::pmr::vector<catalog::oid_t> minted{resource_};
                if (auto ec_oid =
                        oids_from_round(resource_, std::move(allocated.value()), missing, "register_udf", &minted);
                    ec_oid.contains_error()) {
                    set_error(std::move(ec_oid));
                    mark_failed();
                    co_return;
                }
                auto next = minted.begin();
                for (auto& oid : row_oids) {
                    if (oid == catalog::INVALID_OID) {
                        oid = *next++;
                    }
                }
            }

            // 3. Persist to pg_proc, in the schema of the registering session's place.
            const catalog::oid_t target_ns = schema_oid_;
            const auto prouid = static_cast<std::int64_t>(uid_);

            if (!rewritten.empty()) {
                if (auto ec = co_await drop_function_rows(resource_,
                                                          ctx,
                                                          rewritten,
                                                          function_rows_drop_t::keep_dependents,
                                                          catalog::drop_behavior_t::restrict_,
                                                          func_name);
                    ec.contains_error()) {
                    set_error(std::move(ec));
                    mark_failed();
                    co_return;
                }
            }

            std::vector<catalog::catalog_write_t> fn_writes;
            for (std::size_t i = 0; i < signatures.size(); ++i) {
                const catalog::pg_proc_row_t proc{row_oids[i], func_name, target_ns, prouid, &signatures[i]};
                for (auto& w : catalog::build_create_function_writes(resource_, proc)) {
                    fn_writes.push_back(std::move(w));
                }
            }
            // Two-phase: the pg_proc/pg_depend writes are independent (no
            // iteration consumes the previous result), so send all rows first
            // then await in order.
            std::pmr::vector<actor_zeta::unique_future<core::result_wrapper_t<components::pg_catalog_append_range_t>>>
                fn_write_futures(resource_);
            fn_write_futures.reserve(fn_writes.size());
            for (auto& w : fn_writes) {
                auto [_w, wf] = actor_zeta::otterbrix::send(ctx->disk_address,
                                                            &services::disk::manager_disk_t::append_pg_catalog_row,
                                                            exec_ctx,
                                                            w.table_oid,
                                                            std::move(w.row));
                fn_write_futures.push_back(std::move(wf));
            }
            // Drain every reply, then act: an abandoned future is a reply with nowhere to
            // land. A pg_proc row that was refused means the function does not exist, so the
            // statement must not report that it registered one.
            core::error_t append_error = core::error_t::no_error();
            for (auto& wf : fn_write_futures) {
                auto rng_r = co_await std::move(wf);
                if (rng_r.has_error()) {
                    if (!append_error.contains_error()) {
                        append_error = rng_r.error();
                    }
                    continue;
                }
                if (rng_r.value().count > 0)
                    ctx->pg_catalog_appends.push_back(std::move(rng_r.value()));
            }
            if (append_error.contains_error()) {
                set_error(std::move(append_error));
                mark_failed();
                co_return;
            }
        }

        output_ = nullptr;
        mark_executed();
    }
} // namespace components::operators
