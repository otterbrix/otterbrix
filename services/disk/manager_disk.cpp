#include "manager_disk.hpp"
#include <actor-zeta/spawn.hpp>
#include <algorithm>
#include <array>
#include <components/catalog/catalog_codes.hpp>
#include <components/catalog/dependency_walker.hpp>
#include <components/catalog/system_table_schemas.hpp>
#include <core/tracy/tracy.hpp>
#include <filesystem>
#include <fstream>
#include <limits>
#include <services/dev_pump.hpp>
#include <services/dispatcher/dispatcher.hpp>
#include <services/wal/manager_wal_replicate.hpp>
#include <system_error>
#include <unordered_set>

namespace services::disk {

    using namespace core::filesystem;
    namespace catalog = components::catalog;

    namespace {
        template<typename MethodList>
        struct behavior_expected_ids_t;

        template<auto... Ptrs>
        struct behavior_expected_ids_t<actor_zeta::type_traits::type_list<actor_zeta::method_map_entry<Ptrs>...>> {
            static constexpr std::array<actor_zeta::mailbox::message_id, sizeof...(Ptrs)> value{
                actor_zeta::msg_id<manager_disk_t, Ptrs>...};
        };

        constexpr auto kImplementedIds = behavior_expected_ids_t<manager_disk_t::dispatch_traits::methods>::value;

        constexpr std::array kBehaviorHandledIds{
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::checkpoint_all>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::vacuum_all>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::reclaim_oids>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::maybe_cleanup_many>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::create_storage_disk>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::drop_storage_many>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_types>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_total_rows>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_fetch_next_batch>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_close_cursor>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_fetch>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_append>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_update>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_delete_rows>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_publish_commits>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_publish_deletes>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_offer>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_run_block>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_close_block>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_release_block>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::undo_appends_and_storages>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::resolve_function_by_name>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::find_cast_oid>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::allocate_oids_batch>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::append_pg_catalog_row>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::delete_pg_catalog_rows>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::delete_pg_catalog_rows_many>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::update_pg_attribute_commit_id_fields>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::scan_by_keys>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::read_chunks_by_key>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::read_catalog_table>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::read_chunks_by_keys>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::compact_relkind_g_storage>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::add_storage_column>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::stamp_column_dropped>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::publish_column_stamps>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::rename_storage_column>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::on_horizon_advanced>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::mark_storage_dropped_many>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_dropped_committed>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::abort_transaction>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_open_scan_hold>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_compact_epoch>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_prepare>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_release_prepared>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_set_not_null>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::persist_txn_id_reservation>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_recover_begin>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_recover_apply>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_recover_finish>,
            actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_usage>,
        };

        constexpr bool behavior_covers_all_implements() noexcept {
            if (kImplementedIds.size() != kBehaviorHandledIds.size())
                return false;
            for (auto id : kImplementedIds) {
                bool found = false;
                for (auto hid : kBehaviorHandledIds) {
                    if (id == hid) {
                        found = true;
                        break;
                    }
                }
                if (!found)
                    return false;
            }
            return true;
        }

        static_assert(behavior_covers_all_implements(),
                      "behavior() is out of sync with dispatch_traits: "
                      "add a case to behavior() AND an entry to kBehaviorHandledIds");
    } // namespace

    table_storage_t::table_storage_t(std::pmr::memory_resource* resource,
                                     std::vector<components::table::column_definition_t> columns,
                                     const std::filesystem::path& otbx_path)
        : table_storage_t(resource, std::move(columns), otbx_path, components::table::storage::sync_mode_t::immediate) {
    }

    table_storage_t::table_storage_t(std::pmr::memory_resource* resource,
                                     std::vector<components::table::column_definition_t> columns,
                                     const std::filesystem::path& otbx_path,
                                     components::table::storage::sync_mode_t sync_mode)
        : buffer_pool_(resource, uint64_t(1) << 32, false, uint64_t(1) << 24)
        , buffer_manager_(resource, fs_, buffer_pool_) {
        if (buffer_pool_.construction_error().contains_error()) {
            construction_error_ = core::error_on(resource, buffer_pool_.construction_error());
            return;
        }
        auto bm = std::make_unique<components::table::storage::single_file_block_manager_t>(buffer_manager_,
                                                                                            fs_,
                                                                                            otbx_path.string());
        if (auto r = bm->create_new_database(sync_mode); r.has_error()) {
            // error_on, not a plain copy: a plain copy would leave the text on the wrong resource.
            construction_error_ = core::error_on(resource, r.error());
            return;
        }
        block_manager_ = std::move(bm);
        table_ = std::make_unique<components::table::data_table_t>(resource, *block_manager_, std::move(columns));
    }

    table_storage_t::table_storage_t(std::pmr::memory_resource* resource,
                                     const std::filesystem::path& otbx_path,
                                     std::vector<components::table::column_definition_t> catalog_columns,
                                     bool allow_schemaless)
        : buffer_pool_(resource, uint64_t(1) << 32, false, uint64_t(1) << 24)
        , buffer_manager_(resource, fs_, buffer_pool_) {
        if (buffer_pool_.construction_error().contains_error()) {
            construction_error_ = core::error_on(resource, buffer_pool_.construction_error());
            return;
        }
        auto bm = std::make_unique<components::table::storage::single_file_block_manager_t>(buffer_manager_,
                                                                                            fs_,
                                                                                            otbx_path.string());
        if (auto r = bm->load_existing_database(); r.has_error()) {
            construction_error_ = core::error_on(resource, r.error());
            return;
        }
        block_manager_ = std::move(bm);

        // INVALID_INDEX means the file is provably never checkpointed; feeding it to the metadata
        // reader would misread that as a read-past-end-of-chain corruption.
        if (block_manager_->meta_block() == components::table::storage::INVALID_INDEX) {
            if (catalog_columns.empty() && !allow_schemaless) {
                construction_error_ = core::error_t(
                    core::error_code_t::data_corruption,
                    std::pmr::string{otbx_path.string() +
                                         " has no checkpointed content (never checkpointed — legal), but the "
                                         "catalog supplies no columns for it; refusing to fabricate a schema-less "
                                         "table (the caller must defer the load until the catalog knows the table)",
                                     resource});
                return;
            }
            never_checkpointed_ = true;
            table_ = std::make_unique<components::table::data_table_t>(resource,
                                                                       *block_manager_,
                                                                       std::move(catalog_columns));
            return;
        }

        components::table::storage::metadata_manager_t meta_mgr(*block_manager_);
        auto meta_block = block_manager_->meta_block();
        components::table::storage::meta_block_pointer_t meta_ptr;
        meta_ptr.block_pointer = meta_block;
        components::table::storage::metadata_reader_t reader(meta_mgr, meta_ptr);
        auto loaded = components::table::data_table_t::load_from_disk(resource, *block_manager_, reader);
        if (loaded.has_error()) {
            construction_error_ = core::error_on(resource, loaded.error());
            return;
        }
        table_ = std::move(loaded.value());
#ifdef DEV_MODE
        capture_clean_fingerprint();
#endif
    }

    // A refused table_storage has no table_: the adapter stays null and the caller reads construction_failed().
    collection_storage_entry_t::collection_storage_entry_t(std::pmr::memory_resource* resource,
                                                           std::vector<components::table::column_definition_t> columns,
                                                           const std::filesystem::path& otbx_path_in,
                                                           bool is_computed_create)
        : collection_storage_entry_t(resource,
                                     std::move(columns),
                                     otbx_path_in,
                                     is_computed_create,
                                     components::table::storage::sync_mode_t::immediate) {}

    collection_storage_entry_t::collection_storage_entry_t(std::pmr::memory_resource* resource,
                                                           std::vector<components::table::column_definition_t> columns,
                                                           const std::filesystem::path& otbx_path_in,
                                                           bool is_computed_create,
                                                           components::table::storage::sync_mode_t sync_mode)
        : table_storage(resource, std::move(columns), otbx_path_in, sync_mode)
        , otbx_path(otbx_path_in)
        , is_computed(is_computed_create) {
        if (!table_storage.construction_failed()) {
            storage = std::make_unique<components::storage::table_storage_adapter_t>(table_storage.table(), resource);
        }
    }

    collection_storage_entry_t::collection_storage_entry_t(
        std::pmr::memory_resource* resource,
        const std::filesystem::path& otbx_path_in,
        std::vector<components::table::column_definition_t> catalog_columns,
        bool is_computed_load)
        : table_storage(resource, otbx_path_in, std::move(catalog_columns), is_computed_load)
        , otbx_path(otbx_path_in)
        , is_computed(is_computed_load) {
        if (!table_storage.construction_failed()) {
            storage = std::make_unique<components::storage::table_storage_adapter_t>(table_storage.table(), resource);
        }
    }

#ifdef DEV_MODE
    // Skips in-place UPDATE by design (data_table_t::update sets the modified flag itself); this net
    // only catches a future mutating method that forgets to.
    void table_storage_t::capture_clean_fingerprint() noexcept {
        if (!table_) {
            clean_fingerprint_ = clean_fingerprint_t{};
            return;
        }
        auto collection = table_->row_group();
        clean_fingerprint_.total_rows = collection->total_rows();
        clean_fingerprint_.committed_rows = collection->committed_row_count();
        clean_fingerprint_.column_count = table_->column_count();
    }
#endif

    uint64_t table_storage_t::allocated_bytes() const {
        return block_manager_->total_blocks() * block_manager_->block_allocation_size();
    }

    bool table_storage_t::needs_checkpoint() const noexcept {
        if (!table_) {
            return false;
        }
        if (table_->modified_since_checkpoint()) {
            return true;
        }
#ifdef DEV_MODE
        auto collection = table_->row_group();
        assert(collection->total_rows() == clean_fingerprint_.total_rows &&
               "clean table holds a different number of rows than the durable root was written from — a "
               "mutation path forgot to mark the table modified");
        assert(collection->committed_row_count() == clean_fingerprint_.committed_rows &&
               "clean table holds a different number of live rows than the durable root was written from — a "
               "mutation path forgot to mark the table modified");
        assert(table_->column_count() == clean_fingerprint_.column_count &&
               "clean table has a different column count than the durable root was written from — a "
               "mutation path forgot to mark the table modified");
#endif
        return false;
    }

    core::result_wrapper_t<bool> table_storage_t::make_durable() {
        if (!block_manager_) {
            return true;
        }
        return block_manager_->make_durable();
    }

    void table_storage_t::advance_wal_id_without_rewrite(wal::id_t new_wal_id) noexcept {
        prev_checkpoint_wal_id_ = checkpoint_wal_id_;
        checkpoint_wal_id_ = new_wal_id;
        checkpoint_wal_id_known_ = true;
        sidecar_current_ = false;
    }

    bool table_storage_t::has_versions_above(uint64_t watermark) const {
        if (!table_) {
            return false;
        }
        return table_->row_group()->has_version_above(watermark);
    }

    bool table_storage_t::storage_degraded() const noexcept {
        if (!block_manager_) {
            return false;
        }
        return block_manager_->degraded();
    }

    core::result_wrapper_t<bool> table_storage_t::checkpoint() {
        OTB_ZONE_N("table_storage::checkpoint");
        auto* disk_bm_check =
            static_cast<components::table::storage::single_file_block_manager_t*>(block_manager_.get());
        if (disk_bm_check->has_durability_error()) {
            disk_bm_check->roll_back_uncommitted_round();
            return core::error_t(disk_bm_check->durability_error());
        }
        if (disk_bm_check->has_allocation_error()) {
            disk_bm_check->roll_back_uncommitted_round();
            return core::error_t(disk_bm_check->allocation_error());
        }

        components::table::storage::metadata_manager_t meta_mgr(*block_manager_);
        components::table::storage::metadata_writer_t writer(meta_mgr);
        // A failure before write_header leaves the durable root unchanged; roll back this round's own
        // allocations rather than strand them (measured: ~655 KB/round leaked on a 7.8 MB table).
        auto cp_r = table_->checkpoint(writer);
        if (cp_r.has_error()) {
            disk_bm_check->roll_back_uncommitted_round();
            return cp_r;
        }
        if (auto flush_r = writer.flush(); flush_r.has_error()) {
            disk_bm_check->roll_back_uncommitted_round();
            return flush_r;
        }

        auto* disk_bm = static_cast<components::table::storage::single_file_block_manager_t*>(block_manager_.get());
        disk_bm->set_meta_block(writer.get_block_pointer().block_pointer);
        auto free_list_r = disk_bm->serialize_free_list();
        if (free_list_r.has_error()) {
            disk_bm->roll_back_uncommitted_round();
            return free_list_r.convert_error<bool>();
        }
        // W-TORN: this fsync makes metadata+data durable BEFORE the header swap, or a crash could
        // leave the header pointing at non-durable blocks.
        if (auto barrier_r = disk_bm->file_sync(); barrier_r.has_error()) {
            disk_bm->roll_back_uncommitted_round();
            return barrier_r;
        }
        components::table::storage::database_header_t header{};
        header.initialize();
        header.free_list = free_list_r.value().block_pointer;
        // The atomic point: write_header writes+fsyncs the slot in one call -- its fsync IS the commit.
        auto header_r = disk_bm->write_header(header);
        if (header_r.has_error()) {
            return header_r;
        }
        // Only here does the new root reach the device; every failure above must leave the entry dirty.
        table_->clear_modified_since_checkpoint();
#ifdef DEV_MODE
        capture_clean_fingerprint();
#endif
        return true;
    }

    core::result_wrapper_t<bool> table_storage_t::checkpoint(wal::id_t new_wal_id) {
        auto cp_r = checkpoint();
        if (cp_r.has_error()) {
            // Retried next round, but must NOT compact first -- see last_checkpoint_failed().
            last_checkpoint_failed_ = true;
            return cp_r;
        }
        last_checkpoint_failed_ = false;
        prev_checkpoint_wal_id_ = checkpoint_wal_id_;
        checkpoint_wal_id_ = new_wal_id;
        checkpoint_wal_id_known_ = true;
        sidecar_current_ = false;
        return true;
    }

    void table_storage_t::add_column(components::table::column_definition_t& col) {
        OTB_ZONE_N("table_storage::add_column");
        auto new_table = std::make_unique<components::table::data_table_t>(*table_, col);
        table_ = std::move(new_table);
    }

    core::result_wrapper_t<bool> table_storage_t::drop_column(const std::string& attname) {
        OTB_ZONE_N("table_storage::drop_column");
        if (!table_) {
            return false;
        }
        const auto& cols = table_->columns();
        std::uint64_t idx = 0;
        bool found = false;
        for (std::uint64_t i = 0; i < cols.size(); ++i) {
            if (cols[i].name() == attname) {
                idx = i;
                found = true;
                break;
            }
        }
        if (!found) {
            return false;
        }
        // Names the blocks before the rebuild drops the only record of them.
        std::pmr::vector<uint64_t> released(buffer_manager_.resource());
        if (block_manager_) {
            table_->collect_column_disk_block_ids(idx, released);
        }
        auto new_table = std::make_unique<components::table::data_table_t>(*table_, idx);
        if (new_table->has_construction_error()) {
            // The column is still live in table_, so its blocks must not be released either.
            return core::error_t(new_table->construction_error());
        }
        // The superseded collection dies with the parent table here; a block a surviving column still
        // packs into (or a reader still holds) stays registered and is freed with that handle instead.
        table_ = std::move(new_table);
        if (block_manager_) {
            components::table::release_disk_blocks(*block_manager_, std::move(released));
        }
        return true;
    }

    core::result_wrapper_t<bool> table_storage_t::rename_column(const std::string& old_attname,
                                                                const std::string& new_attname) {
        if (!table_) {
            // The caller's catalog rename is already committed, so this can't just answer "nothing to do".
            std::pmr::string msg{"table_storage_t::rename_column: no loaded table for column '",
                                 buffer_manager_.resource()};
            msg += std::pmr::string{old_attname, buffer_manager_.resource()};
            msg += std::pmr::string{"'", buffer_manager_.resource()};
            return core::error_t{core::error_code_t::internal_error, std::move(msg)};
        }
        return table_->rename_column(old_attname, new_attname);
    }

    manager_disk_t::manager_disk_t(std::pmr::memory_resource* resource,
                                   actor_zeta::scheduler_raw scheduler,
                                   actor_zeta::scheduler_raw scheduler_disk,
                                   configuration::config_disk config,
                                   log_t& log,
                                   configuration::pump_intervals_t pump)
        : actor_zeta::actor::actor_mixin<manager_disk_t>()
        , resource_(resource)
        , scheduler_(scheduler)
        , scheduler_disk_(scheduler_disk)
        , log_(log.clone())
        , config_(std::move(config))
        , pump_(pump) {
        trace(log_, "manager_disk start");
        // Refuses a relative-path database under the process CWD (every binding fills config_disk::path).
        if (config_.path.empty()) {
            construction_error_ = core::error_t(core::error_code_t::invalid_parameter,
                                                std::pmr::string{"manager_disk_t: config_disk::path is empty — there "
                                                                 "is no directory to keep the tables in",
                                                                 resource_});
            return;
        }
        // The engine factory creates the directory before it spawns the managers.
        assert([this] {
            std::error_code ec;
            return std::filesystem::is_directory(config_.path, ec);
        }());
        create_agent(config.agent);
        // This thread owns all message processing; senders only push into inbox_ and wake it.
        construction_error_ =
            loop_thread_.start<manager_disk_t, &manager_disk_t::loop_body>(resource_, "manager_disk", this);
        trace(log_, "manager_disk finish");
    }

    void manager_disk_t::loop_body() {
        auto& in_flight = in_flight_;
        while (loop_running_.load(std::memory_order_acquire) || !in_flight.empty()) {
            actor_zeta::mailbox::message* raw = nullptr;
            while (inbox_.pop(raw)) {
                in_flight.emplace_back();
                in_flight.back().pending_msg = actor_zeta::mailbox::message_ptr{raw};
            }
            bool progress = true;
            while (progress) {
                progress = false;
                // pending_msg stays in the slot: the coroutine holds a raw pointer to it across suspensions.
                for (auto& e : in_flight) {
                    if (e.pending_msg && !e.behavior) {
                        e.behavior = behavior(e.pending_msg.get());
                        progress = true;
                        break;
                    }
                }
                if (progress) {
                    continue;
                }
                {
                    actor_zeta::detail::coroutine_handle<> cont{};
                    for (auto& e : in_flight) {
                        if (e.behavior.is_awaited_ready()) {
                            cont = e.behavior.take_awaited_continuation();
                            if (cont) {
                                break;
                            }
                        }
                    }
                    if (cont) {
                        cont.resume(); // disk: no poll_pending — no pending_<T>_ containers.
                        progress = true;
                        continue;
                    }
                }
                for (auto it = in_flight.begin(); it != in_flight.end(); ++it) {
                    if (it->behavior && it->behavior.done()) {
                        in_flight.erase(it);
                        progress = true;
                        break;
                    }
                }
            }
#ifdef DEV_MODE
            const dev_pump_wait_t pump_probe{in_flight.empty()};
#endif
            std::unique_lock<std::mutex> lk(mutex_);
            pump_cv_.wait_for(lk, in_flight.empty() ? pump_.idle : pump_.in_flight, [this] {
                return !inbox_.empty() || !loop_running_.load(std::memory_order_acquire);
            });
        }
    }

    void manager_disk_t::stop_loop() noexcept {
        loop_running_.store(false, std::memory_order_release);
        wake_loop_();
        loop_thread_.join();
    }

    manager_disk_t::~manager_disk_t() {
        stop_loop();
        in_flight_.clear();
        actor_zeta::mailbox::message* raw = nullptr;
        while (inbox_.pop(raw)) {
            actor_zeta::mailbox::message_ptr drained{raw};
        }
        trace(log_, "delete manager_disk_t");
    }

    std::pair<bool, actor_zeta::detail::enqueue_result>
    manager_disk_t::enqueue_impl(actor_zeta::mailbox::message_ptr msg) {
        // push refuses only under real memory exhaustion; reclaim rather than leak and hang the sender.
        auto* raw = msg.release();
        if (!inbox_.push(raw)) {
            actor_zeta::mailbox::message_ptr reclaimed{raw};
            error(log_,
                  "manager_disk_t::enqueue_impl: inbox push refused (allocation failure) — the message is "
                  "dropped and its future completes as abandoned");
            return {false, actor_zeta::detail::enqueue_result::queue_closed};
        }
        wake_loop_();
        return {false, actor_zeta::detail::enqueue_result::success};
    }

    // The mutex is taken between the push and the notify, so the loop either sees the message before
    // it sleeps or is already waiting when the notify comes.
    void manager_disk_t::wake_loop_() noexcept {
        { std::lock_guard<std::mutex> guard(mutex_); }
        pump_cv_.notify_one();
    }

    actor_zeta::behavior_t manager_disk_t::behavior(actor_zeta::mailbox::message* msg) {
        switch (msg->command()) {
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::checkpoint_all>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::checkpoint_all, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::vacuum_all>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::vacuum_all, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::reclaim_oids>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::reclaim_oids, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::maybe_cleanup_many>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::maybe_cleanup_many, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::create_storage_disk>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::create_storage_disk, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::drop_storage_many>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::drop_storage_many, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_types>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_types, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_total_rows>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_total_rows, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_fetch_next_batch>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_fetch_next_batch, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_close_cursor>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_close_cursor, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_open_scan_hold>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_open_scan_hold, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_compact_epoch>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_compact_epoch, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_set_not_null>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_set_not_null, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::persist_txn_id_reservation>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::persist_txn_id_reservation, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_recover_begin>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_recover_begin, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_recover_apply>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_recover_apply, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_recover_finish>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_recover_finish, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_usage>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_usage, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_offer>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_offer, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_run_block>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_run_block, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_close_block>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_close_block, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_release_block>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_release_block, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_prepare>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_prepare, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_release_prepared>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_release_prepared, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_fetch>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_fetch, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_append>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_append, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_update>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_update, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_delete_rows>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_delete_rows, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_publish_commits>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_publish_commits, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_publish_deletes>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_publish_deletes, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::undo_appends_and_storages>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::undo_appends_and_storages, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::resolve_function_by_name>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::resolve_function_by_name, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::find_cast_oid>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::find_cast_oid, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::allocate_oids_batch>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::allocate_oids_batch, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::append_pg_catalog_row>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::append_pg_catalog_row, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::scan_by_keys>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::scan_by_keys, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::read_chunks_by_key>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::read_chunks_by_key, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::read_chunks_by_keys>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::read_chunks_by_keys, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::read_catalog_table>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::read_catalog_table, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::delete_pg_catalog_rows>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::delete_pg_catalog_rows, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::delete_pg_catalog_rows_many>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::delete_pg_catalog_rows_many, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::update_pg_attribute_commit_id_fields>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::update_pg_attribute_commit_id_fields, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::compact_relkind_g_storage>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::compact_relkind_g_storage, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::add_storage_column>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::add_storage_column, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::stamp_column_dropped>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::stamp_column_dropped, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::publish_column_stamps>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::publish_column_stamps, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::rename_storage_column>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::rename_storage_column, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::on_horizon_advanced>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::on_horizon_advanced, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::mark_storage_dropped_many>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::mark_storage_dropped_many, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::storage_dropped_committed>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::storage_dropped_committed, msg);
                break;
            }
            case actor_zeta::msg_id<manager_disk_t, &manager_disk_t::abort_transaction>: {
                co_await actor_zeta::dispatch(this, &manager_disk_t::abort_transaction, msg);
                break;
            }
            default:
                break;
        }
    }

    // Reached only from the dispatcher's horizon sweep, which does not route through the pipeline:
    // the DROP it reclaims already did, and the horizon keeps this off files a snapshot may read.
    manager_disk_t::unique_future<void> manager_disk_t::on_horizon_advanced(uint64_t new_horizon) {
        trace(log_, "manager_disk::on_horizon_advanced , horizon : {}", new_horizon);

        std::pmr::vector<unique_future<void>> agent_futures{resource()};
        agent_futures.reserve(agents_.size());
        for (auto& agent_ptr : agents_) {
            auto [needs_sched, fut] = actor_zeta::otterbrix::send(agent_ptr->address(),
                                                                  &agent_disk_t::on_horizon_advanced_inner,
                                                                  new_horizon);
            if (needs_sched) {
                scheduler_disk_->enqueue(agent_ptr.get());
            }
            agent_futures.emplace_back(std::move(fut));
        }
        for (auto& f : agent_futures) {
            co_await std::move(f);
        }

        co_return;
    }

    void manager_disk_t::set_manager_dispatcher_sync(const bootstrap_t& boot, actor_zeta::address_t address) {
        // Bootstrap-only; the manager keeps no copy since only the agents send to the dispatcher.
        for (auto& agent_ptr : agents_) {
            agent_disk_t::bootstrap_t{*agent_ptr, boot}.set_manager_dispatcher(address);
        }
    }

    collection_storage_entry_t* manager_disk_t::boot_entry(const bootstrap_t& boot,
                                                           components::catalog::oid_t table_oid) noexcept {
        if (agents_.empty()) {
            return nullptr;
        }
        return agent_disk_t::bootstrap_t{*agents_[pool_idx_for_oid(table_oid, agents_.size())], boot}.entry(table_oid);
    }

    void manager_disk_t::register_dropped_storage_sync(const bootstrap_t& boot,
                                                       components::catalog::oid_t oid,
                                                       uint64_t dropped_at_commit_id,
                                                       std::filesystem::path path) {
        // Bootstrap-only (the engine's rebuild from pg_class); runtime DROP uses mark_storage_dropped_many below.
        if (!agents_.empty()) {
            agent_disk_t::bootstrap_t{*agents_[pool_idx_for_oid(oid, agents_.size())], boot}.register_dropped(
                oid,
                dropped_at_commit_id,
                std::move(path));
        }
    }

    manager_disk_t::unique_future<core::result_wrapper_t<ddl_reply_t>>
    manager_disk_t::mark_storage_dropped_many(execution_context_t ctx,
                                              std::pmr::vector<components::catalog::oid_t> table_oids,
                                              std::pmr::vector<qualified_name_t> /*names*/) {
        // Each agent derives its own path, so the manager never borrows agent state across the boundary.
        const uint64_t dropped_at_commit_id = ctx.txn.transaction_id;
        trace(log_,
              "manager_disk_t::mark_storage_dropped_many , oids : {} , commit_id : {}",
              table_oids.size(),
              dropped_at_commit_id);
        ddl_reply_t reply{true, host_rows_t{}};
        if (agents_.empty()) {
            co_return reply;
        }
        std::pmr::vector<std::pmr::vector<components::catalog::oid_t>> per_agent{resource()};
        per_agent.reserve(agents_.size());
        for (std::size_t i = 0; i < agents_.size(); ++i) {
            per_agent.emplace_back();
        }
        for (auto oid : table_oids) {
            const std::size_t pool_idx = pool_idx_for_oid(oid, agents_.size());
            per_agent[pool_idx].push_back(oid);
        }
        std::pmr::vector<unique_future<void>> agent_futures{resource()};
        agent_futures.reserve(per_agent.size());
        for (std::size_t i = 0; i < per_agent.size(); ++i) {
            if (per_agent[i].empty()) {
                continue;
            }
            auto& agent = agents_[i];
            if (agent == nullptr) {
                continue;
            }
            auto [needs_sched, fut] = actor_zeta::otterbrix::send(agent->address(),
                                                                  &agent_disk_t::mark_storage_dropped_many_inner,
                                                                  std::move(per_agent[i]),
                                                                  dropped_at_commit_id);
            if (needs_sched) {
                scheduler_disk_->enqueue(agent.get());
            }
            agent_futures.emplace_back(std::move(fut));
        }
        for (auto& f : agent_futures) {
            co_await std::move(f);
        }
        co_return reply;
    }

    manager_disk_t::unique_future<void>
    manager_disk_t::storage_dropped_committed(session_id_t /*session*/, uint64_t txn_id, uint64_t commit_id) {
        // Only the txn_id placeholder is known, not which agent owns the oid, so fan out to all.
        trace(log_, "manager_disk::storage_dropped_committed , txn_id : {} , commit_id : {}", txn_id, commit_id);

        std::pmr::vector<unique_future<void>> agent_futures{resource()};
        agent_futures.reserve(agents_.size());
        for (auto& agent_ptr : agents_) {
            auto [needs_sched, fut] = actor_zeta::otterbrix::send(agent_ptr->address(),
                                                                  &agent_disk_t::storage_dropped_committed_inner,
                                                                  txn_id,
                                                                  commit_id);
            if (needs_sched) {
                scheduler_disk_->enqueue(agent_ptr.get());
            }
            agent_futures.emplace_back(std::move(fut));
        }
        for (auto& f : agent_futures) {
            co_await std::move(f);
        }
        co_return;
    }

    manager_disk_t::unique_future<core::error_t>
    manager_disk_t::abort_transaction(execution_context_t ctx,
                                      components::table::revert_from_t from,
                                      std::pmr::set<components::catalog::oid_t> tables) {
        trace(log_,
              "manager_disk::abort_transaction , txn_id : {} , from_sub_id : {} , from_command_id : {}",
              ctx.txn.transaction_id,
              from.sub_id,
              from.command_id);
        if (tables.empty()) {
            co_return core::error_t::no_error();
        }
        co_await storage_revert_deletes(ctx, from, std::vector<catalog::oid_t>{tables.begin(), tables.end()});
        co_await revert_column_stamps(ctx, from, std::move(tables));
        co_return core::error_t::no_error();
    }

    manager_disk_t::unique_future<core::error_t>
    manager_disk_t::undo_appends_and_storages(session_id_t session, components::table::txn_abort_drain_t drain) {
        trace(log_, "manager_disk::undo_appends_and_storages , txn_id : {}", drain.txn.transaction_id);
        const execution_context_t ctx{session, drain.txn, {}};

        auto reverted = core::error_t::no_error();
        std::vector<components::pg_catalog_append_range_t> appends = std::move(drain.swap_appends);
        appends.insert(appends.end(), drain.base_appends.begin(), drain.base_appends.end());
        if (!appends.empty()) {
            reverted = co_await storage_revert_appends(ctx, std::move(appends));
        }

        if (!drain.dropped_storage_oids.empty()) {
            co_await storage_drop_aborted(drain.txn.transaction_id, std::move(drain.dropped_storage_oids));
        }

        // manager_index_t::abort_transaction has already unregistered them
        if (!drain.created_storage_oids.empty()) {
            co_await drop_storage_many(session,
                                       std::pmr::vector<catalog::oid_t>{drain.created_storage_oids.begin(),
                                                                        drain.created_storage_oids.end(),
                                                                        resource()});
        }
        co_return reverted;
    }

    manager_disk_t::unique_future<std::pmr::vector<storage_usage_t>>
    manager_disk_t::storage_usage(session_id_t /*session*/) {
        std::pmr::vector<unique_future<std::pmr::vector<storage_usage_t>>> agent_futures{resource()};
        agent_futures.reserve(agents_.size());
        for (auto& agent_ptr : agents_) {
            auto [needs_sched, fut] =
                actor_zeta::otterbrix::send(agent_ptr->address(), &agent_disk_t::storage_usage_inner);
            if (needs_sched) {
                scheduler_disk_->enqueue(agent_ptr.get());
            }
            agent_futures.emplace_back(std::move(fut));
        }
        std::pmr::vector<storage_usage_t> usage{resource()};
        for (auto& future : agent_futures) {
            auto part = co_await std::move(future);
            usage.insert(usage.end(), part.begin(), part.end());
        }
        co_return usage;
    }

    manager_disk_t::unique_future<void> manager_disk_t::storage_drop_aborted(uint64_t txn_id,
                                                                             std::vector<catalog::oid_t> oids) {
        // Abort mirror of storage_dropped_committed: ERASES (not remaps) so the .otbx is never reclaimed.
        trace(log_, "manager_disk::storage_drop_aborted , txn_id : {} , oids : {}", txn_id, oids.size());

        std::pmr::vector<unique_future<void>> agent_futures{resource()};
        agent_futures.reserve(agents_.size());
        for (auto& agent_ptr : agents_) {
            auto [needs_sched, fut] =
                actor_zeta::otterbrix::send(agent_ptr->address(),
                                            &agent_disk_t::storage_drop_aborted_inner,
                                            txn_id,
                                            std::pmr::vector<catalog::oid_t>{oids.begin(), oids.end(), resource()});
            if (needs_sched) {
                scheduler_disk_->enqueue(agent_ptr.get());
            }
            agent_futures.emplace_back(std::move(fut));
        }
        for (auto& f : agent_futures) {
            co_await std::move(f);
        }
        co_return;
    }

} // namespace services::disk
