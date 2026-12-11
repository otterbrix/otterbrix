#include "btree_index_disk.hpp"

#include "btree_record_codec.hpp"

#include <core/tracy/tracy.hpp>

#include <algorithm>
#include <cassert>
#include <cstdlib>

namespace services::index {

    using namespace core::b_plus_tree;

    btree_index_disk_t::btree_index_disk_t(const path_t& path,
                                           std::pmr::memory_resource* resource,
                                           uint64_t flush_threshold,
                                           uint64_t memory_limit)
        : resource_(resource)
        , tree_budget_(resource, memory_limit)
        , flush_threshold_(flush_threshold)
        , path_(path)
        , fs_(core::filesystem::local_file_system_t())
        , db_(std::make_unique<btree_t>(&tree_budget_, fs_, path, item_key_getter)) {
        db_->load();
        load_shortfall_ = db_->take_memory_shortfall();
    }

    btree_index_disk_t::~btree_index_disk_t() = default;

    namespace {

        std::pmr::string shortfall_message(const std::filesystem::path& path,
                                           const memory_shortfall_t& shortfall,
                                           std::pmr::memory_resource* resource) {
            std::pmr::string message{"btree index ", resource};
            message += path.string();
            message += ": needs " + std::to_string(shortfall.needed) + " more bytes, with " +
                       std::to_string(shortfall.used) + " in use after offloading every block it could and " +
                       std::to_string(shortfall.reserved) + " reserved by other operations; the limit is " +
                       std::to_string(shortfall.limit) + ". Raise configuration.disk.btree_memory_limit and restart.";
            return message;
        }

        // Unread, a walk over an unreadable block comes back SHORT with no_error() (an accepted duplicate for
        // UNIQUE, a lost parent for an FK); sticky by design, so a damaged tree refuses every later question.
        core::error_t tree_load_refusal(core::b_plus_tree::load_failure_t failure,
                                        const std::filesystem::path& path,
                                        const memory_shortfall_t& load_shortfall,
                                        std::pmr::memory_resource* resource) {
            using core::b_plus_tree::load_failure_t;
            const auto code = failure == load_failure_t::data_corruption ? core::error_code_t::data_corruption
                              : failure == load_failure_t::out_of_memory ? core::error_code_t::out_of_memory
                                                                         : core::error_code_t::io_error;
            if (failure == load_failure_t::out_of_memory && load_shortfall.needed != 0) {
                return core::error_t{code, shortfall_message(path, load_shortfall, resource)};
            }
            std::pmr::string message{"btree index: the tree reports an unresolved load failure: ", resource};
            message += core::b_plus_tree::to_string(failure);
            return core::error_t{code, std::move(message)};
        }

        [[nodiscard]] core::error_t consult_failure_channel(const core::b_plus_tree::btree_t& db,
                                                            const std::filesystem::path& path,
                                                            const memory_shortfall_t& load_shortfall,
                                                            std::pmr::memory_resource* resource) {
            const auto failure = db.load_failure();
            if (failure == core::b_plus_tree::load_failure_t::none) {
                return core::error_t::no_error();
            }
            return tree_load_refusal(failure, path, load_shortfall, resource);
        }
    } // namespace

    core::error_t btree_index_disk_t::flush_if_needed() {
        if (should_flush()) {
            return force_flush();
        }
        return core::error_t::no_error();
    }

    core::error_t btree_index_disk_t::insert_bulk_unchecked(btree_t::item_data record) {
        RETURN_IF_ERROR(consult_failure_channel(*db_, path_, load_shortfall_, resource()));
        if (!db_->append(record)) {
            const auto shortfall = db_->take_memory_shortfall();
            if (shortfall.needed != 0) {
                return core::error_t{core::error_code_t::out_of_memory,
                                     shortfall_message(path_, shortfall, resource())};
            }
            RETURN_IF_ERROR(consult_failure_channel(*db_, path_, load_shortfall_, resource()));
        }
        mark_operation_dirty();
        return core::error_t::no_error();
    }

    core::error_t btree_index_disk_t::remove_bulk_unchecked(btree_t::item_data record) {
        RETURN_IF_ERROR(consult_failure_channel(*db_, path_, load_shortfall_, resource()));
        if (!db_->remove(record)) {
            const auto shortfall = db_->take_memory_shortfall();
            if (shortfall.needed != 0) {
                return core::error_t{core::error_code_t::out_of_memory,
                                     shortfall_message(path_, shortfall, resource())};
            }
            RETURN_IF_ERROR(consult_failure_channel(*db_, path_, load_shortfall_, resource()));
        }
        mark_operation_dirty();
        return core::error_t::no_error();
    }

    core::error_t btree_index_disk_t::force_flush() {
        OTB_ZONE_N("index::btree_disk::force_flush");
        if (db_) {
            RETURN_IF_ERROR(consult_failure_channel(*db_, path_, load_shortfall_, resource()));
        }
        if (is_dirty() && db_) {
            if (!db_->flush()) {
                return core::error_t{core::error_code_t::io_error,
                                     std::pmr::string{"btree index flush failed to reach the disk", resource()}};
            }
            reset_flush_state();
        }
        return core::error_t::no_error();
    }

    namespace {
        struct record_row_reader_t {
            const components::table::transaction_data* txn;
            bool last_ok{true};
            bool last_visible{false};
            bool all_ok{true};

            int64_t operator()(void* data, size_t size) {
                bool ok = true;
                const auto tail =
                    read_record_tail(btree_t::item_data{static_cast<data_ptr_t>(data), static_cast<uint32_t>(size)},
                                     &ok);
                last_ok = ok;
                last_visible = ok && record_visible(*txn, tail.stamps);
                all_ok = all_ok && ok;
                return tail.row_id;
            }
        };

        core::error_t unreadable_record(std::pmr::memory_resource* resource) {
            return core::error_t{core::error_code_t::data_corruption,
                                 std::pmr::string{"btree index: a stored record could not be decoded", resource}};
        }
    } // namespace

    core::error_t
    btree_index_disk_t::find(const key_t& value, const components::table::transaction_data& txn, result& res) const {
        OTB_ZONE_N("index::btree_disk::find");
        RETURN_IF_ERROR(consult_failure_channel(*db_, path_, load_shortfall_, resource()));
        const auto& index = value;
        size_t count = db_->item_count(index);
        if (const auto shortfall = db_->take_memory_shortfall(); shortfall.needed != 0) {
            return core::error_t{core::error_code_t::out_of_memory, shortfall_message(path_, shortfall, resource())};
        }
        res.reserve(res.size() + count);
        for (size_t i = 0; i < count; i++) {
            bool ok = true;
            const auto tail = read_record_tail(db_->get_item(index, i), &ok);
            if (!ok) {
                if (const auto shortfall = db_->take_memory_shortfall(); shortfall.needed != 0) {
                    return core::error_t{core::error_code_t::out_of_memory,
                                         shortfall_message(path_, shortfall, resource())};
                }
                return unreadable_record(resource());
            }
            if (record_visible(txn, tail.stamps)) {
                res.emplace_back(tail.row_id);
            }
        }
        RETURN_IF_ERROR(consult_failure_channel(*db_, path_, load_shortfall_, resource()));
        return core::error_t::no_error();
    }

    core::error_t btree_index_disk_t::scan_range(components::expressions::compare_type compare,
                                                 const key_t& value,
                                                 const components::table::transaction_data& txn,
                                                 result& res) const {
        OTB_ZONE_N("index::btree_disk::scan_range");
        using components::expressions::compare_type;

        RETURN_IF_ERROR(consult_failure_channel(*db_, path_, load_shortfall_, resource()));

        // Both scan_ascending bounds are inclusive: lt/gt exclude the probe's own key via their predicate.
        const auto& probe = value;
        record_row_reader_t reader{&txn};
        const auto read_row = [&reader](void* data, size_t size) { return reader(data, size); };
        const auto readable = [&reader](auto keep) {
            return [&reader, keep](const auto& index, const auto& row) {
                return reader.last_ok && reader.last_visible && keep(index, row);
            };
        };
        const auto ascending = [&](const auto& lo, const auto& hi, auto keep) {
            db_->scan_ascending(lo, hi, size_t(-1), &res, read_row, readable(keep));
        };
        const auto keep_all = [](const auto&, const auto&) { return true; };

        // All nulls are packed at the end of the tree, so the scan's tail holds the nulls txn reads
        const size_t rows_before = res.size();
        size_t visible_nulls = 0;
        if (compare != compare_type::eq) {
            const btree_t::index_t null_key;
            const size_t stored_nulls = db_->item_count(null_key);
            if (const auto shortfall = db_->take_memory_shortfall(); shortfall.needed != 0) {
                return core::error_t{core::error_code_t::out_of_memory,
                                     shortfall_message(path_, shortfall, resource())};
            }
            for (size_t i = 0; i < stored_nulls; ++i) {
                bool ok = true;
                const auto tail = read_record_tail(db_->get_item(null_key, i), &ok);
                if (!ok) {
                    if (const auto shortfall = db_->take_memory_shortfall(); shortfall.needed != 0) {
                        return core::error_t{core::error_code_t::out_of_memory,
                                             shortfall_message(path_, shortfall, resource())};
                    }
                    return unreadable_record(resource());
                }
                if (record_visible(txn, tail.stamps)) {
                    ++visible_nulls;
                }
            }
        }
        const auto drop_the_null_run = [&] {
            res.resize(res.size() - std::min(res.size() - rows_before, visible_nulls));
        };

        switch (compare) {
            case compare_type::eq:
                return find(value, txn, res);
            case compare_type::lt:
                ascending(std::numeric_limits<btree_t::index_t>::min(),
                          probe,
                          [&probe](const auto& index, const auto&) { return index < probe; });
                break;
            case compare_type::lte:
                ascending(std::numeric_limits<btree_t::index_t>::min(), probe, keep_all);
                break;
            case compare_type::gt:
                ascending(probe,
                          std::numeric_limits<btree_t::index_t>::max(),
                          [&probe](const auto& index, const auto&) { return index > probe; });
                drop_the_null_run();
                break;
            case compare_type::gte:
                ascending(probe, std::numeric_limits<btree_t::index_t>::max(), keep_all);
                drop_the_null_run();
                break;
            case compare_type::ne:
                db_->full_scan(&res, read_row, readable([&probe](const auto& index, const auto&) {
                    return index != probe;
                }));
                if (probe.type() != components::types::physical_type::NA) {
                    drop_the_null_run();
                }
                break;
            default:
                assert(false && "btree_index_disk_t::scan_range: predicate is not a value comparison");
                std::abort();
        }
        if (const auto shortfall = db_->take_memory_shortfall(); shortfall.needed != 0) {
            return core::error_t{core::error_code_t::out_of_memory, shortfall_message(path_, shortfall, resource())};
        }
        if (!reader.all_ok) {
            return unreadable_record(resource());
        }
        RETURN_IF_ERROR(consult_failure_channel(*db_, path_, load_shortfall_, resource()));
        return core::error_t::no_error();
    }

    core::error_t btree_index_disk_t::find_live_record(btree_t::item_data probe,
                                                       int64_t row_id,
                                                       const components::table::transaction_data& txn,
                                                       std::pmr::string* record,
                                                       bool* found) const {
        OTB_ZONE_N("index::btree_disk::find_live_record");
        RETURN_IF_ERROR(consult_failure_channel(*db_, path_, load_shortfall_, resource()));
        *found = false;
        const auto index = item_key_getter(probe);
        const size_t count = db_->item_count(index);
        if (const auto shortfall = db_->take_memory_shortfall(); shortfall.needed != 0) {
            return core::error_t{core::error_code_t::out_of_memory, shortfall_message(path_, shortfall, resource())};
        }
        for (size_t i = 0; i < count; ++i) {
            const auto item = db_->get_item(index, i);
            bool ok = true;
            const auto tail = read_record_tail(item, &ok);
            if (!ok) {
                if (const auto shortfall = db_->take_memory_shortfall(); shortfall.needed != 0) {
                    return core::error_t{core::error_code_t::out_of_memory,
                                         shortfall_message(path_, shortfall, resource())};
                }
                return unreadable_record(resource());
            }
            if (tail.row_id != row_id || tail.stamps.insert_id == components::table::ABORTED_ID ||
                tail.stamps.delete_id != components::table::NOT_DELETED_ID) {
                continue;
            }
            // A dead transaction's insert can share (key, row) with the one txn reads
            const bool visible =
                components::table::version_visible(txn, tail.stamps.insert_id, tail.stamps.insert_command);
            if (!*found || visible) {
                record->assign(reinterpret_cast<const char*>(item.data), item.size);
                *found = true;
            }
            if (visible) {
                break;
            }
        }
        RETURN_IF_ERROR(consult_failure_channel(*db_, path_, load_shortfall_, resource()));
        return core::error_t::no_error();
    }

    core::error_t
    btree_index_disk_t::update(btree_t::item_data old_record, btree_t::item_data new_record, bool* updated) {
        RETURN_IF_ERROR(consult_failure_channel(*db_, path_, load_shortfall_, resource()));
        *updated = db_->update(old_record, new_record);
        if (!*updated) {
            if (const auto shortfall = db_->take_memory_shortfall(); shortfall.needed != 0) {
                return core::error_t{core::error_code_t::out_of_memory,
                                     shortfall_message(path_, shortfall, resource())};
            }
            RETURN_IF_ERROR(consult_failure_channel(*db_, path_, load_shortfall_, resource()));
            return core::error_t::no_error();
        }
        mark_operation_dirty();
        return core::error_t::no_error();
    }

    namespace {

        enum class sweep_action_t : uint8_t
        {
            keep,
            remove,
            give_back
        };

        sweep_action_t
        sweep_action(const record_stamps_t& stamps, uint64_t watermark, const std::pmr::vector<uint64_t>& live_txns) {
            using components::table::ABORTED_ID;
            using components::table::NOT_DELETED_ID;
            using components::table::TRANSACTION_ID_START;
            const auto is_live = [&live_txns](uint64_t txn_id) {
                return std::binary_search(live_txns.begin(), live_txns.end(), txn_id);
            };
            if (stamps.insert_id == ABORTED_ID) {
                return sweep_action_t::remove;
            }
            if (stamps.insert_id >= TRANSACTION_ID_START && !is_live(stamps.insert_id)) {
                return sweep_action_t::remove;
            }
            if (stamps.delete_id == NOT_DELETED_ID) {
                return sweep_action_t::keep;
            }
            if (stamps.delete_id >= TRANSACTION_ID_START) {
                return is_live(stamps.delete_id) ? sweep_action_t::keep : sweep_action_t::give_back;
            }
            return stamps.delete_id <= watermark ? sweep_action_t::remove : sweep_action_t::keep;
        }

        constexpr size_t sweep_batch_size = 1024;

        btree_t::item_data as_item(const std::pmr::string& record) {
            return btree_t::item_data{const_cast<char*>(record.data()), static_cast<uint32_t>(record.size())};
        }

    } // namespace

    core::error_t btree_index_disk_t::sweep_versions(uint64_t watermark,
                                                     const std::pmr::vector<uint64_t>& live_txns,
                                                     sweep_counts_t* counts) {
        OTB_ZONE_N("index::btree_disk::sweep_versions");
        RETURN_IF_ERROR(consult_failure_channel(*db_, path_, load_shortfall_, resource()));

        bool all_readable = true;
        const auto copy_record = [this](void* data, size_t size) {
            return std::pmr::string{static_cast<const char*>(data), size, resource()};
        };
        const auto to_sweep = [&](const auto&, const std::pmr::string& record) {
            bool ok = true;
            const auto tail = read_record_tail(as_item(record), &ok);
            if (!ok) {
                all_readable = false;
                return false;
            }
            return sweep_action(tail.stamps, watermark, live_txns) != sweep_action_t::keep;
        };

        std::pmr::vector<std::pmr::string> batch(resource());
        batch.reserve(sweep_batch_size);
        // Owns the bytes the next pass's lower bound points into
        std::pmr::string resume_record(resource());
        bool resumes = false;
        while (true) {
            batch.clear();
            const auto lower =
                resumes ? item_key_getter(as_item(resume_record)) : std::numeric_limits<btree_t::index_t>::min();
            db_->scan_ascending(lower,
                                std::numeric_limits<btree_t::index_t>::max(),
                                sweep_batch_size,
                                &batch,
                                copy_record,
                                to_sweep);
            if (const auto shortfall = db_->take_memory_shortfall(); shortfall.needed != 0) {
                return core::error_t{core::error_code_t::out_of_memory,
                                     shortfall_message(path_, shortfall, resource())};
            }
            if (!all_readable) {
                return unreadable_record(resource());
            }
            RETURN_IF_ERROR(consult_failure_channel(*db_, path_, load_shortfall_, resource()));

            for (const auto& record : batch) {
                const auto item = as_item(record);
                bool ok = true;
                auto stamps = read_record_tail(item, &ok).stamps;
                if (sweep_action(stamps, watermark, live_txns) == sweep_action_t::remove) {
                    RETURN_IF_ERROR(remove_bulk_unchecked(item));
                    ++counts->removed;
                    continue;
                }
                std::pmr::string given_back{record, resource()};
                stamps.delete_id = components::table::NOT_DELETED_ID;
                stamps.delete_command = 0;
                write_record_stamps(given_back.data(), given_back.size(), stamps);
                bool updated = false;
                RETURN_IF_ERROR(update(item, as_item(given_back), &updated));
                if (updated) {
                    ++counts->given_back;
                }
            }
            if (batch.size() < sweep_batch_size) {
                return core::error_t::no_error();
            }
            resume_record = std::move(batch.back());
            resumes = true;
        }
    }

    void btree_index_disk_t::drop() {
        OTB_ZONE_N("index::btree_disk::drop");
        db_.reset();
        core::filesystem::remove_directory(fs_, path_);
    }

    core::error_t btree_index_disk_t::clear() {
        OTB_ZONE_N("index::btree_disk::clear");
        // Wipes tree contents in place (unlike drop(), the instance stays usable): re-creates an empty btree.
        db_.reset();
        const bool directory_removed = core::filesystem::remove_directory(fs_, path_);
        db_ = std::make_unique<btree_t>(&tree_budget_, fs_, path_, item_key_getter);
        db_->load();
        load_shortfall_ = db_->take_memory_shortfall();
        reset_flush_state();
        if (!directory_removed) {
            return core::error_t{
                core::error_code_t::io_error,
                std::pmr::string{"btree: the index directory " + path_.string() + " could not be removed for a clear",
                                 resource()}};
        }
        return core::error_t::no_error();
    }

    // apply_txn_inserts, apply_txn_deletes and set_bulk_mode are absent on purpose: this store
    // owns no txn log and no bulk window, so they would be unreachable stubs.

} // namespace services::index
