#pragma once

#include <actor-zeta.hpp>
#include <actor-zeta/actor/actor_mixin.hpp>
#include <actor-zeta/actor/dispatch.hpp>
#include <actor-zeta/actor/dispatch_traits.hpp>
#include <actor-zeta/detail/future.hpp>

#include <services/bootstrap_token.hpp>
#include <services/loop_thread.hpp>
#include <services/wal/wal.hpp>
#include <services/wal/wal_contract.hpp>
#include <services/wal/wal_sync_mode.hpp>

#include <components/catalog/catalog_oids.hpp>
#include <components/configuration/configuration.hpp>
#include <components/log/log.hpp>
#include <components/session/session.hpp>

#include <boost/lockfree/queue.hpp>

#include <atomic>
#include <condition_variable>
#include <functional>
#include <list>
#include <mutex>
#include <optional>
#include <set>
#include <unordered_map>
#include <vector>

namespace services::wal {

#ifdef DEV_MODE
    uint64_t auto_checkpoint_rounds() noexcept;
    void reset_auto_checkpoint_rounds() noexcept;

    // Test seam: a round parks at `point` for as long as the gate says so, pinging the named
    // manager between answers so the WAL loop keeps serving every other message meanwhile.
    // `shutdown_waits` is whether the engine's shutdown has asked to stop rounds and waits for this one to end.
    enum class auto_checkpoint_point_t : std::uint8_t
    {
        round_start,
        after_index_flush
    };
    enum class auto_checkpoint_park_t : std::uint8_t
    {
        go,
        on_index,
        on_dispatcher
    };
    using auto_checkpoint_gate_fn = auto_checkpoint_park_t (*)(auto_checkpoint_point_t, bool shutdown_waits);
    void dev_set_auto_checkpoint_gate(auto_checkpoint_gate_fn gate); // nullptr = off
#endif

    class manager_wal_replicate_t final : public actor_zeta::actor::actor_mixin<manager_wal_replicate_t> {
    public:
        template<typename T>
        using unique_future = actor_zeta::unique_future<T>;
        using session_id_t = components::session::session_id_t;

        struct in_flight_entry_t {
            actor_zeta::mailbox::message_ptr pending_msg{};
            actor_zeta::behavior_t behavior{};
        };

        // disk/index feed auto-checkpoint; the dispatcher's mailbox arrives later via set_manager_dispatcher_sync.
        // journal_ends: where the startup scan (wal_reader_t::scan_committed_records) found each database's journal
        // ends; the manager reads no segment itself.
        manager_wal_replicate_t(std::pmr::memory_resource* resource,
                                actor_zeta::scheduler_raw scheduler,
                                configuration::config_wal config,
                                log_t& log,
                                actor_zeta::address_t disk_address,
                                actor_zeta::address_t index_address,
                                configuration::pump_intervals_t pump,
                                const journal_ends_t& journal_ends);
        ~manager_wal_replicate_t();
        // Joins the loop thread and keeps its suspended coroutines: a neighbour's loop must not
        // resume against them while they are torn down. Idempotent; the destructor calls it too.
        void stop_loop() noexcept;

        std::pmr::memory_resource* resource() const noexcept;
        const char* make_type() const noexcept;
        actor_zeta::behavior_t behavior(actor_zeta::mailbox::message* msg);
        std::pair<bool, actor_zeta::detail::enqueue_result> enqueue_impl(actor_zeta::mailbox::message_ptr msg);

        class bootstrap_t;

        [[nodiscard]] const core::error_t& construction_error() const noexcept { return construction_error_; }

        unique_future<core::result_wrapper_t<std::vector<record_t>>> load(session_id_t session, wal::id_t wal_id);

        // commit_id is written into the COMMIT record so replay can rebuild published_horizon_.
        unique_future<core::result_wrapper_t<wal::id_t>> commit_txn(session_id_t session,
                                                                    uint64_t txn_id,
                                                                    wal_sync_mode sync_mode,
                                                                    components::catalog::oid_t database_oid,
                                                                    uint64_t commit_id);

        unique_future<core::result_wrapper_t<wal::id_t>> rollback_to(session_id_t session,
                                                                     uint64_t txn_id,
                                                                     uint64_t from_sub_id,
                                                                     components::catalog::oid_t database_oid);

        unique_future<core::error_t> truncate_before(session_id_t session, wal::id_t checkpoint_wal_id);

        unique_future<core::result_wrapper_t<wal::id_t>> current_wal_id(session_id_t session);

        // The lowest record id any worker still holds; the id_t maximum when the journal holds none.
        unique_future<core::result_wrapper_t<wal::id_t>> oldest_retained_wal_id(session_id_t session);

        // Self-sent by commit_txn when WAL growth trips the threshold; fire-and-forget.
        unique_future<void> run_auto_checkpoint(session_id_t session);

        unique_future<void> stop_auto_checkpoint(session_id_t session);
        // wal_contract: while held, no round starts.
        unique_future<void> hold_auto_checkpoint(session_id_t session);
        unique_future<void> release_auto_checkpoint(session_id_t session);

        unique_future<core::result_wrapper_t<wal::id_t>>
        write_physical_insert(session_id_t session,
                              components::catalog::oid_t table_oid,
                              column_attoids_t attoids,
                              std::pmr::vector<components::vector::data_chunk_t> chunks,
                              uint64_t row_start,
                              uint64_t row_count,
                              uint64_t txn_id,
                              uint64_t sub_id,
                              components::catalog::oid_t database_oid);

        unique_future<core::result_wrapper_t<wal::id_t>> write_physical_delete(session_id_t session,
                                                                               components::catalog::oid_t table_oid,
                                                                               std::pmr::vector<int64_t> row_ids,
                                                                               uint64_t count,
                                                                               uint64_t txn_id,
                                                                               uint64_t sub_id,
                                                                               components::catalog::oid_t database_oid);

        unique_future<core::result_wrapper_t<wal::id_t>>
        write_physical_update(session_id_t session,
                              components::catalog::oid_t table_oid,
                              std::pmr::vector<int64_t> row_ids,
                              column_attoids_t attoids,
                              std::pmr::vector<components::vector::data_chunk_t> new_data,
                              uint64_t count,
                              uint64_t txn_id,
                              uint64_t sub_id,
                              components::catalog::oid_t database_oid);

        unique_future<core::result_wrapper_t<wal::id_t>>
        write_physical_grow(session_id_t session,
                            components::catalog::oid_t table_oid,
                            std::unique_ptr<components::vector::data_chunk_t> schema_chunk,
                            uint64_t first_position,
                            column_attoids_t attoids,
                            std::pmr::vector<components::vector::data_chunk_t> chunks,
                            uint64_t row_start,
                            uint64_t row_count,
                            uint64_t txn_id,
                            uint64_t sub_id,
                            components::catalog::oid_t database_oid);

        unique_future<core::result_wrapper_t<wal::id_t>>
        write_physical_add_column(session_id_t session,
                                  components::catalog::oid_t table_oid,
                                  column_attoids_t attoids,
                                  std::unique_ptr<components::vector::data_chunk_t> schema_chunk,
                                  uint64_t first_position,
                                  uint64_t txn_id,
                                  uint64_t sub_id,
                                  components::catalog::oid_t database_oid);

        using dispatch_traits = actor_zeta::implements<wal_contract,
                                                       &manager_wal_replicate_t::load,
                                                       &manager_wal_replicate_t::commit_txn,
                                                       &manager_wal_replicate_t::rollback_to,
                                                       &manager_wal_replicate_t::truncate_before,
                                                       &manager_wal_replicate_t::current_wal_id,
                                                       &manager_wal_replicate_t::oldest_retained_wal_id,
                                                       &manager_wal_replicate_t::run_auto_checkpoint,
                                                       &manager_wal_replicate_t::stop_auto_checkpoint,
                                                       &manager_wal_replicate_t::write_physical_insert,
                                                       &manager_wal_replicate_t::write_physical_delete,
                                                       &manager_wal_replicate_t::write_physical_update,
                                                       &manager_wal_replicate_t::write_physical_grow,
                                                       &manager_wal_replicate_t::write_physical_add_column,
                                                       &manager_wal_replicate_t::hold_auto_checkpoint,
                                                       &manager_wal_replicate_t::release_auto_checkpoint>;

        wal::id_t next_wal_id();

        // Reads only; commit_txn resets the counter, run_auto_checkpoint rebases after the checkpoint.
        bool needs_auto_checkpoint() const noexcept {
            return config_.auto_checkpoint_threshold_bytes > 0 &&
                   wal_bytes_since_checkpoint_.load(std::memory_order_relaxed) >=
                       config_.auto_checkpoint_threshold_bytes;
        }
        void reset_auto_checkpoint_bytes() noexcept { wal_bytes_since_checkpoint_.store(0, std::memory_order_relaxed); }
        // Rebases on the CURRENT directory size, called after a checkpoint truncates the WAL.
        void rebase_auto_checkpoint_window() noexcept {
            wal_bytes_at_last_checkpoint_.store(total_wal_bytes(), std::memory_order_relaxed);
            reset_auto_checkpoint_bytes();
        }

        // The one exit of every round, so an abandoned round releases the dedup guard just like a completed one.
        void end_auto_checkpoint_round() noexcept;

        std::uintmax_t total_wal_bytes() const noexcept;

    private:
        // open_engine wires this before scheduler.start; empty in test topologies without a dispatcher.
        void set_manager_dispatcher_sync(actor_zeta::address_t address);

        wal_worker_t* get_or_create_worker(components::catalog::oid_t database_oid);
        wal_worker_t* spawn_worker(const journal_end_t& end);
#ifdef DEV_MODE
        unique_future<void> dev_park_round_(session_id_t session, auto_checkpoint_point_t point);
#endif

        std::pmr::memory_resource* resource_;
        actor_zeta::scheduler_raw scheduler_;
        configuration::config_wal config_;
        log_t log_;
        atomic_id_t global_id_{0};
        // Written from the commit_txn coroutine, read by the dispatcher thread via needs_auto_checkpoint().
        std::atomic<std::uintmax_t> wal_bytes_since_checkpoint_{0};

        // Holding the TOTAL directory size in the "since" counter instead makes every commit after
        // the first threshold trip re-trip it -- measured at one checkpoint per commit, 1009 of
        // them for 10k rows.
        std::atomic<std::uintmax_t> wal_bytes_at_last_checkpoint_{0};

        actor_zeta::address_t manager_disk_;
        actor_zeta::address_t manager_dispatcher_;
        actor_zeta::address_t manager_index_;

        // Single-actor state on loop_thread_ only, no atomic; prevents a commit burst from stacking checkpoints.
        bool auto_checkpoint_in_flight_{false};
        bool auto_checkpoint_stopped_{false};
        bool auto_checkpoint_held_{false};
        // Only engine shutdown stops the auto-checkpoint, once, so one waiter at most.
        std::optional<actor_zeta::promise<void>> round_end_waiter_;

        std::unordered_map<components::catalog::oid_t, wal_worker_ptr> wal_actors_;

        // Set when the ctor's segment scan couldn't read a segment; while set, every write/commit/truncate refuses.
        core::error_t recovery_error_;

        std::pmr::vector<unique_future<void>> pending_auto_checkpoint_{resource_};
        void poll_auto_checkpoint_();

        std::pmr::list<in_flight_entry_t> in_flight_{resource_};
        void loop_body();
        core::error_t construction_error_{core::error_t::no_error()};
        std::atomic<bool> loop_running_{true};
        boost::lockfree::queue<actor_zeta::mailbox::message*> inbox_{128};
        std::mutex mutex_; // guards the idle wait condition only.
        std::condition_variable pump_cv_;
        configuration::pump_intervals_t pump_;
        void wake_loop_() noexcept;
        loop_thread_t loop_thread_;
    };

    class manager_wal_replicate_t::bootstrap_t final {
    public:
        bootstrap_t(manager_wal_replicate_t& manager, const services::bootstrap_token_t&) noexcept
            : manager_(manager) {}

        void set_manager_dispatcher_sync(actor_zeta::address_t address) {
            manager_.set_manager_dispatcher_sync(std::move(address));
        }

    private:
        manager_wal_replicate_t& manager_;
    };

} // namespace services::wal
