#include "single_file_block_manager.hpp"

#include <string>

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <stdexcept>

#include <absl/crc/crc32c.h>
#include <components/table/storage/metadata_manager.hpp>
#include <components/table/storage/metadata_reader.hpp>
#include <components/table/storage/metadata_writer.hpp>
#include <core/file/file_handle.hpp>
#include <core/file/local_file_system.hpp>

namespace components::table::storage {

    uint64_t database_header_t::compute_checksum() const {
        // Two spans: the checksum slot sits between the fields and the padding and can't cover itself.
        static constexpr size_t SLOT_OFFSET = offsetof(database_header_t, checksum);
        static constexpr size_t SLOT_END = SLOT_OFFSET + sizeof(uint64_t);
        static_assert(SLOT_END < sizeof(database_header_t), "checksum slot must leave a tail to cover");

        const auto* bytes = reinterpret_cast<const char*>(this);
        auto crc = absl::ComputeCrc32c({bytes, SLOT_OFFSET});
        crc = absl::ExtendCrc32c(crc, {bytes + SLOT_END, sizeof(database_header_t) - SLOT_END});
        return static_cast<uint64_t>(static_cast<uint32_t>(crc));
    }

    namespace {
        constexpr uint64_t header_slot_offset(uint64_t iteration) {
            return (iteration % 2 == 1) ? SECTOR_SIZE : (2 * SECTOR_SIZE);
        }

        // The header create_new_database() writes: the only root a file carries before its first checkpoint.
        // The file size is not part of the signature (write-through fills data blocks under this header).
        constexpr bool header_is_create_time(const database_header_t& h) {
            return h.iteration == 0 && h.meta_block == INVALID_INDEX && h.free_list == INVALID_INDEX &&
                   h.block_count == 0;
        }

        // Both database header slots as read back; the active root is the CRC-valid one with the higher iteration.
        struct header_slots_t {
            database_header_t slot1{};
            database_header_t slot2{};
            bool slot1_read = false;
            bool slot2_read = false;

            bool slot1_valid() const { return slot1_read && slot1.checksum_ok(); }
            bool slot2_valid() const { return slot2_read && slot2.checksum_ok(); }

            // nullptr when neither slot is usable: the caller names that refusal itself.
            const database_header_t* active() const {
                const bool valid1 = slot1_valid();
                const bool valid2 = slot2_valid();
                if (!valid1 && !valid2) {
                    return nullptr;
                }
                return (valid1 && (!valid2 || slot1.iteration >= slot2.iteration)) ? &slot1 : &slot2;
            }
        };

        // read_at(destination, size, offset) -> bool reads one positional range of the file.
        template<typename ReadAt>
        header_slots_t read_header_slots(ReadAt&& read_at) {
            header_slots_t slots;
            slots.slot1_read = read_at(&slots.slot1, sizeof(slots.slot1), SECTOR_SIZE);
            slots.slot2_read = read_at(&slots.slot2, sizeof(slots.slot2), 2 * SECTOR_SIZE);
            return slots;
        }
    } // namespace

    single_file_block_manager_t::single_file_block_manager_t(buffer_manager_t& buffer_manager,
                                                             core::filesystem::local_file_system_t& fs,
                                                             const std::string& path,
                                                             uint64_t block_alloc_size)
        : block_manager_t(buffer_manager, block_alloc_size)
        , fs_(fs)
        , path_(path)
#ifdef DEV_MODE
        , dev_issued_(buffer_manager.resource())
        , dev_freed_(buffer_manager.resource())
#endif
    {
    }

    single_file_block_manager_t::~single_file_block_manager_t() = default;

    core::result_wrapper_t<bool>
    single_file_block_manager_t::file_is_never_checkpointed(const std::string& path,
                                                            std::pmr::memory_resource* resource) {
        std::ifstream f(path, std::ios::binary);
        main_header_t main_header;
        if (!f || !f.read(reinterpret_cast<char*>(&main_header), sizeof(main_header)) || !main_header.magic_ok()) {
            return core::error_t(core::error_code_t::data_corruption,
                                 std::pmr::string{"Cannot read the main header of " + path +
                                                      " (missing, short, or bad magic); it is not a database file",
                                                  resource});
        }
        const auto slots = read_header_slots([&f](void* destination, uint64_t size, uint64_t offset) {
            f.clear();
            return static_cast<bool>(f.seekg(static_cast<std::streamoff>(offset)) &&
                                     f.read(static_cast<char*>(destination), static_cast<std::streamsize>(size)));
        });
        const auto* active = slots.active();
        if (active == nullptr) {
            return core::error_t(
                core::error_code_t::data_corruption,
                std::pmr::string{"No recoverable root in " + path + ": neither database header slot is usable",
                                 resource});
        }
        return active->meta_block == INVALID_INDEX;
    }

#ifdef DEV_MODE
    namespace {
        single_file_block_manager_t::file_handle_interposer_t* dev_file_interposer_ = nullptr;
    }

    void single_file_block_manager_t::dev_set_file_interposer(file_handle_interposer_t* interposer) {
        dev_file_interposer_ = interposer;
    }

    bool single_file_block_manager_t::dev_file_interposer_installed() { return dev_file_interposer_ != nullptr; }
#endif

    uint64_t single_file_block_manager_t::block_location(uint64_t block_id) const {
        // Ids >= MAXIMUM_BLOCK would alias a real block here and pass its checksum, hiding the corruption.
        assert(block_id < MAXIMUM_BLOCK && "block_location called with a non-file block id");
        return BLOCK_START + block_id * block_allocation_size();
    }

    core::result_wrapper_t<bool> single_file_block_manager_t::create_new_database() {
        return create_new_database(sync_mode_t::immediate);
    }

    bool single_file_block_manager_t::sync_handle() { return sync_mode_ == sync_mode_t::deferred || handle_->sync(); }

    core::result_wrapper_t<bool> single_file_block_manager_t::create_new_database(sync_mode_t mode) {
        using namespace core::filesystem;
        sync_mode_ = mode;

        if (auto usable = set_block_allocation_size(block_allocation_size()); usable.has_error()) {
            return usable;
        }

        handle_ = open_file(fs_,
                            path_,
                            file_flags::WRITE | file_flags::READ | file_flags::FILE_CREATE_NEW,
                            file_lock_type::WRITE_LOCK);
        if (!handle_) {
            return core::error_t(
                core::error_code_t::io_error,
                std::pmr::string{"Failed to create database file: " + path_, buffer_manager.resource()});
        }
#ifdef DEV_MODE
        if (dev_file_interposer_ != nullptr) {
            handle_ = dev_file_interposer_->wrap(std::move(handle_));
        }
#endif

        main_header_t main_header;
        main_header.initialize();
        if (!handle_->write(&main_header, sizeof(main_header), 0)) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"Failed to write main header of new database file: " + path_,
                                                  buffer_manager.resource()});
        }

        database_header_t db_header{};
        db_header.initialize();
        db_header.block_alloc_size = block_allocation_size();
        db_header.checksum = db_header.compute_checksum();

        if (!handle_->write(&db_header, sizeof(db_header), header_slot_offset(db_header.iteration))) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"Failed to write the initial database header of: " + path_,
                                                  buffer_manager.resource()});
        }

        if (!sync_handle()) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"Failed to fsync the newly created database file: " + path_,
                                                  buffer_manager.resource()});
        }

        iteration_ = 0;
        max_block_ = 0;
        meta_block_ = INVALID_INDEX;
        durable_meta_block_ = INVALID_INDEX;
        durable_free_list_ = INVALID_INDEX;
        return true;
    }

    core::result_wrapper_t<bool> single_file_block_manager_t::load_existing_database() {
        using namespace core::filesystem;

        std::error_code exists_ec;
        const bool present = std::filesystem::exists(path_, exists_ec);
        if (exists_ec) {
            return core::error_t(
                core::error_code_t::io_error,
                std::pmr::string{"Database file " + path_ + " could not be examined: " + exists_ec.message(),
                                 buffer_manager.resource()});
        }
        if (!present) {
            return core::error_t(
                core::error_code_t::io_error,
                std::pmr::string{"Database file does not exist: " + path_ +
                                     " (a load never creates the file; only the create path lays down a database)",
                                 buffer_manager.resource()});
        }
        handle_ = open_file(fs_, path_, file_flags::WRITE | file_flags::READ, file_lock_type::WRITE_LOCK);
        if (!handle_) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"Failed to open database file: " + path_, buffer_manager.resource()});
        }
#ifdef DEV_MODE
        if (dev_file_interposer_ != nullptr) {
            handle_ = dev_file_interposer_->wrap(std::move(handle_));
        }
#endif

        const uint64_t file_bytes = handle_->file_size();
        if (file_bytes < sizeof(main_header_t)) {
            return core::error_t(
                core::error_code_t::io_error,
                std::pmr::string{"Failed to read main header of " + path_ + ": the file is " +
                                     std::to_string(file_bytes) +
                                     " bytes (empty or truncated below one header sector); it is not a database and "
                                     "is left untouched",
                                 buffer_manager.resource()});
        }
        main_header_t main_header;
        if (!handle_->read(&main_header, sizeof(main_header), 0)) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"Failed to read main header", buffer_manager.resource()});
        }
        if (!main_header.magic_ok()) {
            return core::error_t(core::error_code_t::data_corruption,
                                 std::pmr::string{"Invalid database file: bad magic", buffer_manager.resource()});
        }
        if (main_header.version != main_header_t::CURRENT_VERSION) {
            return core::error_t(core::error_code_t::data_corruption,
                                 std::pmr::string{"Unsupported database file version " +
                                                      std::to_string(main_header.version) + ", this build writes " +
                                                      std::to_string(main_header_t::CURRENT_VERSION) +
                                                      " (the on-disk layout changed; the file must be recreated)",
                                                  buffer_manager.resource()});
        }

        // Branched, never asserted — an abort here would make the database permanently unopenable.
        const auto slots = read_header_slots([this](void* destination, uint64_t size, uint64_t offset) {
            return handle_->read(destination, size, offset);
        });
        const auto* active_slot = slots.active();
        if (active_slot == nullptr) {
            auto describe_slot = [](const char* name, bool read_ok, const database_header_t& h) -> std::string {
                if (!read_ok) {
                    return std::string(name) + ": unreadable (positional read failed)";
                }
                char stored[19];
                char computed[19];
                std::snprintf(stored, sizeof(stored), "0x%016llx", static_cast<unsigned long long>(h.checksum));
                std::snprintf(computed,
                              sizeof(computed),
                              "0x%016llx",
                              static_cast<unsigned long long>(h.compute_checksum()));
                return std::string(name) + ": claims iteration " + std::to_string(h.iteration) + ", checksum stored " +
                       stored + " != computed " + computed + ", meta_block " + std::to_string(h.meta_block) +
                       ", block_count " + std::to_string(h.block_count);
            };
            return core::error_t(core::error_code_t::data_corruption,
                                 std::pmr::string{"No recoverable root in " + path_ +
                                                      ": neither database header slot is usable. " +
                                                      describe_slot("slot 1", slots.slot1_read, slots.slot1) + "; " +
                                                      describe_slot("slot 2", slots.slot2_read, slots.slot2) +
                                                      ". The file is left byte-identical for offline inspection.",
                                                  buffer_manager.resource()});
        }

        const database_header_t& active = *active_slot;

        // The file size says nothing here: write-through fills data blocks before any root exists, so a
        // never-checkpointed file is any size >= BLOCK_START. The CREATE-time header itself is the signature.
        if (active.meta_block == INVALID_INDEX && active.iteration == 0 && !header_is_create_time(active)) {
            return core::error_t(
                core::error_code_t::data_corruption,
                std::pmr::string{"Refusing to open " + path_ +
                                     ": the selected root is at iteration 0 with no metadata pointer, which is "
                                     "legal only for the CREATE-time header, but this header claims block_count " +
                                     std::to_string(active.block_count) + " and free_list " +
                                     std::to_string(active.free_list) + " (file size " + std::to_string(file_bytes) +
                                     " bytes). The file is left byte-identical for offline inspection.",
                                 buffer_manager.resource()});
        }

        if (auto adopted = set_block_allocation_size(active.block_alloc_size); adopted.has_error()) {
            return core::error_t(core::error_code_t::data_corruption,
                                 std::pmr::string{"Database header of " + path_ +
                                                      " is unusable: " + std::string(adopted.error().what.c_str()),
                                                  buffer_manager.resource()});
        }

        iteration_ = active.iteration;
        meta_block_ = active.meta_block;
        max_block_ = active.block_count;
        // Recorded now, before the next checkpoint overwrites meta_block_ via set_meta_block.
        durable_meta_block_ = active.meta_block;
        durable_free_list_ = active.free_list;

        if (active.free_list != INVALID_INDEX) {
            return deserialize_free_list(meta_block_pointer_t{active.free_list, 0});
        }
        return true;
    }

    core::result_wrapper_t<bool> single_file_block_manager_t::read(block_t& block) {
        auto location = block_location(block.id);
        // Checked before checksumming — stale bytes from a failed read could otherwise misreport as data_corruption.
        if (!block.read(*handle_, location)) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"Failed to read block " + std::to_string(block.id) + " of " + path_,
                                                  buffer_manager.resource()});
        }

        if (!verify_checksum(block)) {
            return core::error_t(core::error_code_t::data_corruption,
                                 std::pmr::string{"Block checksum mismatch for block " + std::to_string(block.id),
                                                  buffer_manager.resource()});
        }
        return true;
    }

    core::result_wrapper_t<bool>
    single_file_block_manager_t::read_blocks(file_buffer_t& buffer, uint64_t start_block, uint64_t /*count*/) {
        auto location = block_location(start_block);
        if (!buffer.read(*handle_, location)) {
            return core::error_t(
                core::error_code_t::io_error,
                std::pmr::string{"Failed to batch-read blocks from " + std::to_string(start_block) + " of " + path_,
                                 buffer_manager.resource()});
        }
        return true;
    }

    core::result_wrapper_t<bool> single_file_block_manager_t::write(file_buffer_t& buffer, uint64_t block_id) {
        return checksum_and_write(buffer, block_id);
    }

    // A block still being grown is rewritten in place: acceptable only because no durable root names
    // it (the append packer seals before every checkpoint), so recovery never reads it; a live write
    // failure latches durability_error_ like any other.
    uint32_t single_file_block_manager_t::range_payload_crc(file_buffer_t& buffer, uint64_t covered) {
        const auto* payload = reinterpret_cast<const char*>(buffer.internal_buffer() + sizeof(uint64_t));
        return static_cast<uint32_t>(absl::ComputeCrc32c({payload, covered}));
    }

    core::error_t single_file_block_manager_t::write_range_impl(file_buffer_t& buffer,
                                                                uint64_t block_id,
                                                                uint64_t offset,
                                                                uint64_t length,
                                                                std::optional<uint32_t> covered_crc) {
        auto* data = buffer.internal_buffer();
        auto alloc_size = buffer.allocation_size();
        auto* checksum_slot = reinterpret_cast<uint64_t*>(data);
        auto* payload = data + sizeof(uint64_t);
        // The append packer never hands out a range past its block.
        assert(offset + length <= alloc_size - sizeof(uint64_t));
        const auto location = block_location(block_id);
        // A block past the end of the file is extended first (sparse zeros, which the buffer holds
        // too, so the checksum below still matches a later whole-block read).
        const uint64_t block_end = location + alloc_size;
        if (handle_->file_size() < block_end && !handle_->truncate(static_cast<int64_t>(block_end))) {
            return latch_durability_error(
                core::error_t(core::error_code_t::io_error,
                              std::pmr::string{"Failed to extend " + path_ + " for block " + std::to_string(block_id),
                                               buffer_manager.resource()}));
        }
        // The range lands BEFORE the slot, and the slot names the bytes it covers ([0, offset+length):
        // length in the high 32 bits, 0 = the whole payload), so a write refused between the two
        // leaves the previous slot valid for every byte an earlier segment of this block reads.
        // Rejected: slot-then-range broke the block for those segments at that cut (unwind_limits L4).
        if (!handle_->write(payload + offset, length, location + sizeof(uint64_t) + offset)) {
            return latch_durability_error(
                core::error_t(core::error_code_t::io_error,
                              std::pmr::string{"Failed to rewrite block " + std::to_string(block_id) + " (offset " +
                                                   std::to_string(location) + ") of " + path_,
                                               buffer_manager.resource()}));
        }
        const uint64_t covered = offset + length;
        assert(!covered_crc || *covered_crc == range_payload_crc(buffer, covered));
        *checksum_slot = (covered << 32) | (covered_crc ? *covered_crc : range_payload_crc(buffer, covered));
        if (!handle_->write(data, sizeof(uint64_t), location)) {
            return latch_durability_error(
                core::error_t(core::error_code_t::io_error,
                              std::pmr::string{"Failed to rewrite the checksum of block " + std::to_string(block_id) +
                                                   " (offset " + std::to_string(location) + ") of " + path_,
                                               buffer_manager.resource()}));
        }
        return core::error_t::no_error();
    }

    core::error_t
    single_file_block_manager_t::write_prefix_impl(file_buffer_t& buffer, uint64_t block_id, uint64_t length) {
        // A reused id still carries its previous bytes past the prefix; only a block past the end
        // of the file is guaranteed to read back zeros there (the sparse extension in write_range).
        const uint64_t block_end = block_location(block_id) + buffer.allocation_size();
        if (handle_->file_size() >= block_end) {
            if (auto written = checksum_and_write(buffer, block_id); written.has_error()) {
                return written.error();
            }
            return core::error_t::no_error();
        }
        return write_range_impl(buffer, block_id, 0, length, std::nullopt);
    }

    uint64_t single_file_block_manager_t::free_block_id() {
        uint64_t block_id = INVALID_INDEX;
        bool from_free_list = false;

        // Draws from reusable_ only, never pending_free_; a live id found here is disk corruption, not an assert.
        while (!reusable_.empty()) {
            auto it = reusable_.begin();
            const uint64_t candidate = *it;
            reusable_.erase(it);
            if (registry_alive(candidate)) {
                latch_allocation_error(candidate, "it has a live handle in the block registry");
                continue;
            }
            block_id = candidate;
            from_free_list = true;
            break;
        }
        if (!from_free_list) {
            block_id = max_block_++;
        }

        freed_while_held_.erase(block_id);
        used_blocks_.insert(block_id);
        issued_since_root_.insert(block_id);
#ifdef DEV_MODE
        dev_issued_.push_back(block_id);
#endif
        return block_id;
    }

    void single_file_block_manager_t::latch_allocation_error(uint64_t block_id, const std::string& reason) {
        if (allocation_error_.contains_error()) {
            return;
        }
        allocation_error_ = core::error_t(core::error_code_t::data_corruption,
                                          std::pmr::string{"Block accounting of " + path_ + " refused block " +
                                                               std::to_string(block_id) + ": " + reason,
                                                           buffer_manager.resource()});
    }

    // Latches rather than rolling back: propagation alone leaves degraded() false, letting compact retry forever
    // (measured +18 blocks/round on a 12k-row table).
    core::error_t single_file_block_manager_t::latch_reclaim_failure(const core::error_t& cause,
                                                                     const char* which_chain) {
        core::error_t composed(cause.type,
                               std::pmr::string{"Superseded root of " + path_ + " cannot be accounted for: its " +
                                                    which_chain + " chain could not be walked (" +
                                                    std::string(cause.what.c_str()) +
                                                    ") — refusing all further checkpoints on this file until it "
                                                    "is rebuilt",
                                                buffer_manager.resource()});
        if (!allocation_error_.contains_error()) {
            allocation_error_ = composed;
        }
        return composed;
    }

    core::error_t single_file_block_manager_t::latch_durability_error(core::error_t error) {
        if (!durability_error_.contains_error()) {
            durability_error_ = error;
        }
        return error;
    }

    uint64_t single_file_block_manager_t::peek_free_block_id() {
        for (uint64_t candidate : reusable_) {
            if (registry_alive(candidate)) {
                continue;
            }
            return candidate;
        }
        return max_block_;
    }

    bool single_file_block_manager_t::is_root_block(meta_block_pointer_t root) {
        return root.block_pointer == meta_block_;
    }

    void single_file_block_manager_t::mark_as_free(uint64_t block_id) {
        // Not an assert(): ids are disk-fed. max_block_ is the issuance mark (can trail the file's real extent), not
        // the domain limit.
        if (block_id >= max_block_) {
            latch_allocation_error(block_id,
                                   block_id >= MAXIMUM_BLOCK ? std::string("it is outside the addressable block domain")
                                                             : "the file holds " + std::to_string(max_block_) +
                                                                   " blocks, so it is past the end of the file");
            return;
        }
        if (registry_alive(block_id)) {
            freed_while_held_.insert(block_id); // somebody still reads it: freed once that handle is gone
            return;
        }
        used_blocks_.erase(block_id);
        modified_blocks_.erase(block_id);
#ifdef DEV_MODE
        dev_freed_.push_back(block_id);
#endif
        if (reusable_.count(block_id) != 0) {
            return;
        }
        pending_free_.insert(block_id);
    }

    void single_file_block_manager_t::mark_as_used(uint64_t block_id) {
        reusable_.erase(block_id);
        pending_free_.erase(block_id);
        freed_while_held_.erase(block_id);
        used_blocks_.insert(block_id);
    }

    // Called only once the header is proven durable; chain pointers and data blocks are adopted together so a
    // crash can't recover a mismatched pair.
    void single_file_block_manager_t::promote_durable_root(uint64_t meta_block, uint64_t free_list) {
        reusable_.insert(pending_free_.begin(), pending_free_.end());
        pending_free_.clear();
        durable_meta_block_ = meta_block;
        durable_free_list_ = free_list;
        durable_root_data_ = std::move(pending_root_data_);
        pending_root_data_.clear();
        issued_since_root_.clear();
    }

    void single_file_block_manager_t::adopt_durable_root_data_blocks(const std::pmr::vector<uint64_t>& block_ids) {
        durable_root_data_.clear();
        durable_root_data_.insert(block_ids.begin(), block_ids.end());
    }

    // free = {root N's blocks, its metadata chain, its free-list chain} - {root N+1's blocks} - {registry-live ids}.
    // Freed ids land in pending_free_, not reusable_: the file holds TWO copies until the new root is durable.
    core::result_wrapper_t<uint64_t>
    single_file_block_manager_t::reclaim_superseded_root(const std::pmr::vector<uint64_t>& new_root_data_blocks) {
        auto* resource = buffer_manager.resource();
        pending_root_data_.clear();
        pending_root_data_.insert(new_root_data_blocks.begin(), new_root_data_blocks.end());

        const uint64_t durable_meta = durable_meta_block_;
        const uint64_t durable_free = durable_free_list_;
        std::pmr::vector<uint64_t> candidates(resource);
        candidates.assign(durable_root_data_.begin(), durable_root_data_.end());
        if (durable_meta == INVALID_INDEX && durable_free == INVALID_INDEX && candidates.empty()) {
            return uint64_t{0};
        }

        metadata_manager_t chain_mgr(*this);
        if (durable_meta != INVALID_INDEX) {
            if (auto walked = chain_mgr.chain_blocks(meta_block_pointer_t(durable_meta, 0), candidates);
                walked.has_error()) {
                return core::result_wrapper_t<uint64_t>(latch_reclaim_failure(walked.error(), "table-metadata"));
            }
        }
        if (durable_free != INVALID_INDEX) {
            if (auto walked = chain_mgr.chain_blocks(meta_block_pointer_t(durable_free, 0), candidates);
                walked.has_error()) {
                return core::result_wrapper_t<uint64_t>(latch_reclaim_failure(walked.error(), "free-list"));
            }
        }

        uint64_t reclaimed = 0;
        for (uint64_t block_id : candidates) {
            if (block_id >= max_block_) {
                mark_as_free(block_id);
                continue;
            }
            if (pending_root_data_.count(block_id) != 0 || issued_since_root_.count(block_id) != 0) {
                continue;
            }
            mark_as_free(block_id); // held by a reader the new root does not name: freed once it lets go
            ++reclaimed;
        }
        return reclaimed;
    }

    // A failed header write leaves unregistered blocks stuck in issued_since_root_ forever (measured ~655 KB per
    // round, 7.8 MB table); releasable ids move from issued_since_root_ to reusable_, not pending_free_.
    uint64_t single_file_block_manager_t::roll_back_uncommitted_round() {
        if (durable_root_indeterminate_) {
            return 0;
        }

        std::set<uint64_t> released;
        for (uint64_t block_id : issued_since_root_) {
            if (registry_alive(block_id)) {
                continue;
            }
            released.insert(block_id);
        }

        for (uint64_t block_id : released) {
            issued_since_root_.erase(block_id);
            used_blocks_.erase(block_id);
            modified_blocks_.erase(block_id);
            // Load-bearing: a second failed round can free the first round's still-unpromoted ids too (measured
            // 14 ids, two failed 12k-row rounds; test_failed_round_rollback.cpp).
            pending_free_.erase(block_id);
            freed_while_held_.erase(block_id);
            reusable_.insert(block_id);
#ifdef DEV_MODE
            dev_freed_.push_back(block_id);
#endif
        }

        pending_root_data_.clear();
        meta_block_ = durable_meta_block_;

        for (auto it = released.rbegin(); it != released.rend() && max_block_ != 0 && *it + 1 == max_block_; ++it) {
            --max_block_;
            reusable_.erase(*it);
        }

        return static_cast<uint64_t>(released.size());
    }

    void single_file_block_manager_t::mark_as_modified(uint64_t block_id) { modified_blocks_.insert(block_id); }

    void single_file_block_manager_t::increase_block_ref_count(uint64_t /*block_id*/) {
        // ref counting not yet needed for single-file mode
    }

    uint64_t single_file_block_manager_t::meta_block() { return meta_block_; }

    std::unique_ptr<block_t> single_file_block_manager_t::create_block(uint64_t block_id,
                                                                       file_buffer_t* source_buffer) {
        auto& bm = buffer_manager;
        auto resource = bm.resource();

        if (source_buffer) {
            auto result = std::make_unique<block_t>(*source_buffer, block_id);
            return result;
        }
        return std::make_unique<block_t>(resource, block_id, static_cast<uint64_t>(block_size()));
    }

    std::unique_ptr<block_t> single_file_block_manager_t::convert_block(uint64_t block_id,
                                                                        file_buffer_t& source_buffer) {
        return std::make_unique<block_t>(source_buffer, block_id);
    }

    uint64_t single_file_block_manager_t::total_blocks() { return max_block_; }

    uint64_t single_file_block_manager_t::free_blocks() { return reusable_.size() + pending_free_.size(); }

    core::result_wrapper_t<bool> single_file_block_manager_t::checksum_and_write(file_buffer_t& buffer,
                                                                                 uint64_t block_id) {
        auto* data = buffer.internal_buffer();
        auto alloc_size = buffer.allocation_size();

        // first 8 bytes = checksum slot
        auto* checksum_slot = reinterpret_cast<uint64_t*>(data);
        auto* payload = data + sizeof(uint64_t);
        auto payload_size = alloc_size - sizeof(uint64_t);

        auto crc = static_cast<uint64_t>(
            static_cast<uint32_t>(absl::ComputeCrc32c({reinterpret_cast<const char*>(payload), payload_size})));
        *checksum_slot = crc;

        auto location = block_location(block_id);
        if (!buffer.write(*handle_, location)) {
            return latch_durability_error(
                core::error_t(core::error_code_t::io_error,
                              std::pmr::string{"Failed to write block " + std::to_string(block_id) + " (offset " +
                                                   std::to_string(location) + ") of " + path_,
                                               buffer_manager.resource()}));
        }
        return true;
    }

    bool single_file_block_manager_t::verify_checksum(file_buffer_t& buffer) {
        auto* data = buffer.internal_buffer();
        auto alloc_size = buffer.allocation_size();

        auto stored_checksum = *reinterpret_cast<uint64_t*>(data);
        auto* payload = data + sizeof(uint64_t);
        auto payload_size = alloc_size - sizeof(uint64_t);

        // The high 32 bits name the covered prefix (0 = the whole payload, as every whole-block
        // write and every file written before range slots stores it).
        uint64_t covered = stored_checksum >> 32;
        if (covered == 0 || covered > payload_size) {
            covered = payload_size;
        }
        const auto computed =
            static_cast<uint32_t>(absl::ComputeCrc32c({reinterpret_cast<const char*>(payload), covered}));
        return static_cast<uint32_t>(stored_checksum) == computed;
    }

    core::result_wrapper_t<bool> single_file_block_manager_t::write_header(const database_header_t& header) {
        if (allocation_error_.contains_error()) {
            roll_back_uncommitted_round();
            return core::error_t(allocation_error_);
        }
        if (durability_error_.contains_error()) {
            roll_back_uncommitted_round();
            return core::error_t(durability_error_);
        }

        const uint64_t next_iteration = iteration_ + 1;

        database_header_t write_header = header;
        write_header.iteration = next_iteration;
        write_header.block_count = max_block_;
        write_header.block_alloc_size = block_allocation_size();
        write_header.meta_block = meta_block_;
        std::memset(write_header.padding, 0, sizeof(write_header.padding));
        write_header.checksum = write_header.compute_checksum();

        // Shadow paging: writes only this iteration's slot; the other keeps the PREVIOUS root, lost if both written.
        const uint64_t slot = header_slot_offset(next_iteration);
        bool write_ok = handle_->write(&write_header, sizeof(write_header), slot);
        if (write_ok && next_iteration == 1) {
            // Root 1 also replaces the CREATE-time header in the other slot (it names no data, so nothing is lost):
            // from here on rot in either slot leaves root 1 recoverable instead of a fallback to "empty". Ordered
            // after its own slot's fsync so a torn copy is never the only trace of the root.
            write_ok = sync_handle() &&
                       handle_->write(&write_header, sizeof(write_header), header_slot_offset(next_iteration + 1));
        }
        // Issued unconditionally, even after a reported write failure, so the read-back below is evidence, not a guess.
        const bool sync_ok = sync_handle();
        if (write_ok && sync_ok) {
            iteration_ = next_iteration;
            // Order matters: earlier (before fsync confirmed) would free these blocks while the OLD root stood.
            promote_durable_root(write_header.meta_block, write_header.free_list);
            return true;
        }
        return reconcile_failed_header_write(next_iteration, write_ok, sync_ok);
    }

    // A torn 4 KiB write can leave a CRC-valid new-generation header on disk while write() reports failure.
    core::result_wrapper_t<bool>
    single_file_block_manager_t::reconcile_failed_header_write(uint64_t next_iteration, bool write_ok, bool sync_ok) {
        const std::string what = std::string("iteration ") + std::to_string(next_iteration) + " of " + path_ + " (" +
                                 (write_ok ? "write ok" : "write failed") + ", " +
                                 (sync_ok ? "fsync ok" : "fsync failed") + ")";

        const auto slots = read_header_slots([this](void* destination, uint64_t size, uint64_t offset) {
            return handle_->read(destination, size, offset);
        });
        const auto* active_slot = slots.active();
        if (active_slot == nullptr) {
            durable_root_indeterminate_ = true;
            return latch_durability_error(core::error_t(
                core::error_code_t::data_corruption,
                std::pmr::string{"Header write failed and NEITHER slot reads back usable: " + what +
                                     " — the durable root is gone, refusing all further checkpoints on this file",
                                 buffer_manager.resource()}));
        }

        const database_header_t& active = *active_slot;

        if (active.iteration == next_iteration && sync_ok) {
            iteration_ = next_iteration;
            meta_block_ = active.meta_block;
            max_block_ = active.block_count;
            promote_durable_root(active.meta_block, active.free_list);
            return true;
        }

        if (active.iteration == iteration_) {
            // Deliberately NOT latched, or a transient ENOSPC becomes permanent degradation.
            roll_back_uncommitted_round();
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"Failed to write database header, " + what +
                                                      "; the previous root (iteration " + std::to_string(iteration_) +
                                                      ") stands and is unchanged",
                                                  buffer_manager.resource()});
        }

        // Must NOT roll back: an unconfirmed, landed-looking slot may still be the recovered root.
        durable_root_indeterminate_ = true;
        return latch_durability_error(core::error_t(
            core::error_code_t::io_error,
            std::pmr::string{"Failed to write database header, " + what + "; the slots read back as iteration " +
                                 std::to_string(active.iteration) + " while this manager believed " +
                                 std::to_string(iteration_) +
                                 " — the durable root is indeterminate, refusing all further checkpoints on this file",
                             buffer_manager.resource()}));
    }

    core::result_wrapper_t<bool> single_file_block_manager_t::file_sync() {
        // Makes this round's blocks durable before the root naming them commits; latched, so failure can't be ignored.
        if (!handle_) {
            return latch_durability_error(
                core::error_t(core::error_code_t::io_error,
                              std::pmr::string{"file_sync on a block manager with no open file: " + path_,
                                               buffer_manager.resource()}));
        }
        if (!sync_handle()) {
            return latch_durability_error(core::error_t(
                core::error_code_t::io_error,
                std::pmr::string{"Failed to fsync data and metadata blocks of " + path_, buffer_manager.resource()}));
        }
        return true;
    }

    core::result_wrapper_t<bool> single_file_block_manager_t::make_durable() {
        if (sync_mode_ == sync_mode_t::immediate) {
            return true;
        }
        if (!handle_ || !handle_->sync()) {
            return latch_durability_error(core::error_t(
                core::error_code_t::io_error,
                std::pmr::string{"Failed to fsync the writes deferred on " + path_, buffer_manager.resource()}));
        }
        sync_mode_ = sync_mode_t::immediate;
        return true;
    }

    core::result_wrapper_t<bool> single_file_block_manager_t::truncate() {
        if (!handle_) {
            return core::error_t(
                core::error_code_t::io_error,
                std::pmr::string{"truncate on a block manager with no open file: " + path_, buffer_manager.resource()});
        }
        // Precondition: max_block_ can sit below the durable header's block_count after a rollback.
        auto file_end = block_location(max_block_);
        if (!handle_->truncate(static_cast<int64_t>(file_end))) {
            return core::error_t(core::error_code_t::io_error,
                                 std::pmr::string{"Failed to truncate " + path_ + " to " + std::to_string(file_end),
                                                  buffer_manager.resource()});
        }
        return true;
    }

    // Persisted list = reusable_ u pending_free_ u {live-only blocks the new root doesn't name}, since reclaim
    // only walks roots (measured 8 blocks, 2 MiB leaked per restart at 6k rows without the third term).
    core::result_wrapper_t<meta_block_pointer_t> single_file_block_manager_t::serialize_free_list() {
        prune_expired_slots();
        // A free parked under a handle lands in pending_free_ the first round after that handle died, so
        // this header publishes it and the next round may draw it, like any other free of this round.
        for (auto it = freed_while_held_.begin(); it != freed_while_held_.end();) {
            if (registry_alive(*it)) {
                ++it;
                continue;
            }
            const uint64_t released = *it;
            it = freed_while_held_.erase(it);
            mark_as_free(released);
        }
        std::set<uint64_t> live_unnamed;
        for (uint64_t block_id : live_registry_ids()) {
            if (block_id >= max_block_) {
                const std::string reason =
                    block_id >= MAXIMUM_BLOCK
                        ? std::string("it is outside the addressable block domain")
                        : "the file holds " + std::to_string(max_block_) + " blocks, so it is past the end of the file";
                latch_allocation_error(block_id, reason);
                return core::error_t(core::error_code_t::data_corruption,
                                     std::pmr::string{"Free list of " + path_ +
                                                          " refuses to publish registry-live block " +
                                                          std::to_string(block_id) + ": " + reason,
                                                      buffer_manager.resource()});
            }
            if (pending_root_data_.count(block_id) == 0) {
                live_unnamed.insert(block_id);
            }
        }
        if (reusable_.empty() && pending_free_.empty() && live_unnamed.empty()) {
            return meta_block_pointer_t{};
        }
        const uint64_t candidate_count =
            static_cast<uint64_t>(reusable_.size() + pending_free_.size() + live_unnamed.size());
        metadata_manager_t meta_mgr(*this);

        // Allocated before the snapshot (of the very pool free_block_id draws from), to avoid reallocating mid-write.
        const uint64_t sub_block_size = meta_mgr.sub_block_size();
        const uint64_t payload_bytes = (candidate_count + 1) * sizeof(uint64_t);
        const uint64_t needed_sub_blocks = metadata_writer_t::sub_blocks_for(payload_bytes, sub_block_size);
        if (needed_sub_blocks == 0) {
            // 0 means a sub-block too small for its own chain header — unusable, never "nothing to reserve".
            return core::error_t(core::error_code_t::data_corruption,
                                 std::pmr::string{"Free list of " + path_ + " cannot be written: sub-block size " +
                                                      std::to_string(sub_block_size) +
                                                      " is too small to hold a metadata chain header",
                                                  buffer_manager.resource()});
        }
        meta_mgr.reserve(needed_sub_blocks);

        metadata_writer_t writer(meta_mgr);

        std::set<uint64_t> merged = reusable_;
        merged.insert(pending_free_.begin(), pending_free_.end());
        merged.insert(live_unnamed.begin(), live_unnamed.end());
        std::pmr::vector<uint64_t> published(buffer_manager.resource());
        published.reserve(merged.size());
        published.assign(merged.begin(), merged.end());

        writer.write<uint64_t>(static_cast<uint64_t>(published.size()));
        for (auto block_id : published) {
            writer.write<uint64_t>(block_id);
        }
        if (auto flushed = writer.flush(); flushed.has_error()) {
            return flushed.convert_error<meta_block_pointer_t>();
        }

        std::pmr::vector<uint64_t> chain(buffer_manager.resource());
        if (auto walked = meta_mgr.chain_blocks(writer.get_block_pointer(), chain); walked.has_error()) {
            return walked.convert_error<meta_block_pointer_t>();
        }
        for (uint64_t chain_block : chain) {
            if (std::binary_search(published.begin(), published.end(), chain_block)) {
                return core::error_t(core::error_code_t::data_corruption,
                                     std::pmr::string{"Free list of " + path_ + " would publish block " +
                                                          std::to_string(chain_block) +
                                                          ", which its own chain occupies",
                                                      buffer_manager.resource()});
            }
        }
        return writer.get_block_pointer();
    }

    core::result_wrapper_t<bool> single_file_block_manager_t::deserialize_free_list(meta_block_pointer_t pointer) {
        if (!pointer.is_valid()) {
            return true;
        }
        metadata_manager_t meta_mgr(*this);
        metadata_reader_t reader(meta_mgr, pointer);
        auto count = reader.read<uint64_t>();
        std::pmr::vector<uint64_t> staged(buffer_manager.resource());
        for (uint64_t i = 0; i < count && !reader.finished(); ++i) {
            const uint64_t block_id = reader.read<uint64_t>();
            if (block_id >= max_block_) {
                return core::error_t(
                    core::error_code_t::data_corruption,
                    std::pmr::string{"Free list of " + path_ + " contains block id " + std::to_string(block_id) +
                                         (block_id >= MAXIMUM_BLOCK
                                              ? std::string(", which is outside the addressable block domain")
                                              : ", but the header of this file records only " +
                                                    std::to_string(max_block_) +
                                                    " blocks (the last addressable id is " +
                                                    std::to_string(max_block_ == 0 ? 0 : max_block_ - 1) + ")"),
                                     buffer_manager.resource()});
            }
            staged.push_back(block_id);
        }
        if (reader.has_error()) {
            return core::error_t(reader.error());
        }
        // reusable_, not pending_free_ — the DURABLE root's own statement, nothing in flight to quarantine.
        reusable_.insert(staged.begin(), staged.end());
        return true;
    }

} // namespace components::table::storage
