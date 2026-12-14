#include <algorithm>
#include <atomic>
#include <catch2/catch_test_macros.hpp>

#include <components/log/log.hpp>
#include <core/b_plus_tree/b_plus_tree.hpp>
#include <core/file/file_system.hpp>
#include <core/pmr.hpp>
#include <core/pmr/budget_resource.hpp>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <limits>
#include <random>
#include <string>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

namespace {
    // Keyed by pid so concurrent runs cannot collide (a relative path would land in the repo root).
    std::filesystem::path scratch_dir(const char* name) {
        const auto base =
            std::filesystem::temp_directory_path() / ("otterbrix_b_plus_tree_" + std::to_string(::getpid()));
        std::error_code ec;
        std::filesystem::create_directories(base, ec);
        return base / name;
    }

    template<typename T>
    T read_unaligned(const void* ptr) {
        T val;
        std::memcpy(&val, ptr, sizeof(val));
        return val;
    }
    template<typename T>
    void write_unaligned(void* ptr, T val) {
        std::memcpy(ptr, &val, sizeof(val));
    }

    std::vector<char> slurp(core::filesystem::local_file_system_t& fs, const core::filesystem::path_t& path) {
        auto handle = open_file(fs, path, core::filesystem::file_flags::READ);
        REQUIRE(handle != nullptr);
        std::vector<char> bytes(static_cast<size_t>(handle->file_size()));
        REQUIRE(handle->read(bytes.data(), bytes.size(), 0));
        return bytes;
    }

    // The fault model for the checksum tests: the block's shape stays intact, only its content changes.
    size_t
    flip_a_bit_in(core::filesystem::local_file_system_t& fs, const core::filesystem::path_t& path, uint64_t marker) {
        const auto bytes = slurp(fs, path);
        for (size_t off = core::b_plus_tree::segment_tree_t::header_size; off + sizeof(marker) <= bytes.size(); off++) {
            if (read_unaligned<uint64_t>(bytes.data() + off) == marker) {
                auto handle =
                    open_file(fs, path, core::filesystem::file_flags::READ | core::filesystem::file_flags::WRITE);
                REQUIRE(handle != nullptr);
                char poisoned = static_cast<char>(bytes[off] ^ 0x01);
                REQUIRE(handle->write(&poisoned, 1, off));
                REQUIRE(handle->sync());
                return off;
            }
        }
        return 0;
    }

    // DEV_MODE ceilings are process-wide statics; a plain restore call wouldn't run if REQUIRE throws.
    struct scoped_max_segments_t {
        explicit scoped_max_segments_t(size_t limit) { core::b_plus_tree::dev_set_max_segments(limit); }
        ~scoped_max_segments_t() { core::b_plus_tree::dev_set_max_segments(0); }
        scoped_max_segments_t(const scoped_max_segments_t&) = delete;
        scoped_max_segments_t& operator=(const scoped_max_segments_t&) = delete;
    };
    struct scoped_max_leaf_nodes_t {
        explicit scoped_max_leaf_nodes_t(size_t limit) { core::b_plus_tree::dev_set_max_leaf_nodes(limit); }
        ~scoped_max_leaf_nodes_t() { core::b_plus_tree::dev_set_max_leaf_nodes(0); }
        scoped_max_leaf_nodes_t(const scoped_max_leaf_nodes_t&) = delete;
        scoped_max_leaf_nodes_t& operator=(const scoped_max_leaf_nodes_t&) = delete;
    };

    // Never pass this wrapper into a filesystem free function -- it resolves to a garbage descriptor.
    struct io_faults_t {
        bool refuse_block_reads = false;
        bool refuse_block_writes = false;
        // Refuses the Nth block read (1-based; 0 = none), unlike the all-or-nothing knob above.
        uint64_t refuse_block_read_number = 0;
        // A one-shot refusal is transient (a leaf re-reads); this is the OTHER fault -- stays bad.
        bool refuse_that_block_forever = false;
        uint64_t refused_offset = 0;
        bool refused_offset_known = false;
        uint64_t block_reads_seen = 0;
        uint64_t reads_refused = 0;
        uint64_t writes_refused = 0;
    };

    class faulty_leaf_file_t final : public core::filesystem::file_handle_t {
    public:
        faulty_leaf_file_t(std::unique_ptr<core::filesystem::file_handle_t> inner, io_faults_t& faults)
            : core::filesystem::file_handle_t(inner->fs_, inner->path())
            , inner_(std::move(inner))
            , faults_(faults) {}

        bool read(void* buffer, uint64_t nr_bytes, uint64_t location) override {
            if (location >= core::b_plus_tree::segment_tree_t::header_size) {
                faults_.block_reads_seen++;
                const bool stuck = faults_.refused_offset_known && location == faults_.refused_offset;
                const bool nth = faults_.block_reads_seen == faults_.refuse_block_read_number;
                if (faults_.refuse_block_reads || stuck || nth) {
                    if (nth && faults_.refuse_that_block_forever) {
                        faults_.refused_offset = location;
                        faults_.refused_offset_known = true;
                    }
                    faults_.reads_refused++;
                    return false;
                }
            }
            return inner_->read(buffer, nr_bytes, location);
        }
        int64_t read(void* buffer, uint64_t nr_bytes) override { return inner_->read(buffer, nr_bytes); }
        bool write(void* buffer, uint64_t nr_bytes, uint64_t location) override {
            if (faults_.refuse_block_writes && location >= core::b_plus_tree::segment_tree_t::header_size) {
                faults_.writes_refused++;
                return false;
            }
            return inner_->write(buffer, nr_bytes, location);
        }
        core::filesystem::write_result_t write(void* buffer, uint64_t nr_bytes) override {
            return inner_->write(buffer, nr_bytes);
        }
        bool seek(uint64_t location) override { return inner_->seek(location); }
        uint64_t seek_position() override { return inner_->seek_position(); }
        bool sync() override { return inner_->sync(); }
        bool truncate(int64_t new_size) override { return inner_->truncate(new_size); }
        bool trim(uint64_t offset_bytes, uint64_t length_bytes) override {
            return inner_->trim(offset_bytes, length_bytes);
        }
        uint64_t file_size() override { return inner_->file_size(); }
        core::error_t close() override { return inner_->close(); }

    private:
        std::unique_ptr<core::filesystem::file_handle_t> inner_;
        io_faults_t& faults_;
    };
} // namespace

// TODO: separate functional tests and high load ones.
// Stress tests in main test in main procedure are not stressing enough or slow down everything else way to much

using namespace std;
using namespace core::b_plus_tree;
using namespace core::filesystem;

struct dummy_alloc {
    data_ptr_t buffer;
    uint32_t size;
};

constexpr uint64_t no_limit = std::numeric_limits<uint64_t>::max();

std::string gen_random(size_t len, std::size_t seed) {
    std::string result;
    result.reserve(len);
    std::default_random_engine e{static_cast<std::default_random_engine::result_type>(seed)};
    std::uniform_int_distribution<int> uniform_dist('a', 'z');

    for (size_t i = 0; i < len; ++i) {
        result += static_cast<char>(uniform_dist(e));
    }

    return result;
}

TEST_CASE("core::b_plus_tree::block_t") {
    path_t testing_directory = scratch_dir("block_test");
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);

    INFO("initialization");
    {
        local_file_system_t fs = local_file_system_t();
        if (directory_exists(fs, testing_directory)) {
            remove_directory(fs, testing_directory);
        }
        create_directory(fs, testing_directory);
    }

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint32_t>(data.data));
    };

    INFO("test unique ids");
    {
        local_file_system_t fs = local_file_system_t();
        auto fname = testing_directory;
        fname /= "block_test_file";
        std::vector<std::string> test_data_sorted, test_data_shuffled;

        for (char i = 0; i < 100; i++) {
            std::string str;
            str.push_back(i);
            str.push_back(0);
            str.push_back(0);
            str.push_back(0);
            for (char j = 0; j < i; j++) {
                str.push_back('a' + j);
            }
            test_data_sorted.emplace_back(str);
        }

        test_data_shuffled = test_data_sorted;

        std::shuffle(test_data_shuffled.begin(), test_data_shuffled.end(), std::default_random_engine{0});

        {
            std::unique_ptr<block_t> test_block = create_initialize(&resource, key_getter);

            REQUIRE(test_block->available_memory() == DEFAULT_BLOCK_SIZE - test_block->header_size);
            REQUIRE(test_block->count() == 0);
            for (uint64_t i = 0; i < test_data_shuffled.size(); i++) {
                REQUIRE(test_block->append(static_cast<data_ptr_t>(test_data_shuffled[i].data()),
                                           static_cast<uint32_t>(test_data_shuffled[i].size())));
                auto index = key_getter({static_cast<data_ptr_t>(test_data_shuffled[i].data()),
                                         static_cast<uint32_t>(test_data_shuffled[i].size())});
                REQUIRE(test_block->contains_index(index));
                REQUIRE(test_block->count() == test_block->unique_indices_count());
            }
            REQUIRE(test_block->count() == test_data_shuffled.size());
            REQUIRE(test_block->unique_indices_count() == test_data_shuffled.size());

            REQUIRE(test_block->end() - test_block->begin() == static_cast<int64_t>(test_data_shuffled.size()));
            for (auto it = test_block->begin(); it != test_block->end(); ++it) {
                size_t sorted_index = static_cast<size_t>(it - test_block->begin());
                REQUIRE(std::memcmp(it->item.data, (test_data_sorted[sorted_index]).data(), it->item.size) == 0);
            }
            for (auto it = test_block->rbegin(); it != test_block->rend(); ++it) {
                size_t sorted_index = test_data_sorted.size() - static_cast<size_t>(it - test_block->rbegin()) - 1;
                REQUIRE(std::memcmp(it->item.data, (test_data_sorted[sorted_index]).data(), it->item.size) == 0);
            }

            test_block->recalculate_checksum();

            unique_ptr<file_handle_t> handle =
                open_file(fs, fname, file_flags::WRITE | file_flags::FILE_CREATE, file_lock_type::NO_LOCK);
            handle->write(test_block->internal_buffer(), test_block->block_size(), 0);
            handle.reset();
        }
        {
            std::unique_ptr<block_t> test_block = create_initialize(&resource, key_getter);

            unique_ptr<file_handle_t> handle =
                open_file(fs, fname, file_flags::READ | file_flags::FILE_CREATE, file_lock_type::NO_LOCK);
            handle->read(test_block->internal_buffer(), test_block->block_size(), 0);
            handle.reset();

            test_block->restore_block();

            REQUIRE(test_block->varify_checksum());
            REQUIRE(test_block->unique_indices_count() == test_data_sorted.size());
            REQUIRE(test_block->count() == test_data_sorted.size());

            REQUIRE(test_block->end() - test_block->begin() == static_cast<int64_t>(test_data_sorted.size()));
            for (auto it = test_block->begin(); it != test_block->end(); ++it) {
                size_t sorted_index = static_cast<size_t>(it - test_block->begin());
                REQUIRE(std::memcmp(it->item.data, (test_data_sorted[sorted_index]).data(), it->item.size) == 0);
            }
            for (auto it = test_block->rbegin(); it != test_block->rend(); ++it) {
                size_t sorted_index = test_data_sorted.size() - static_cast<size_t>(it - test_block->rbegin()) - 1;
                REQUIRE(std::memcmp(it->item.data, (test_data_sorted[sorted_index]).data(), it->item.size) == 0);
            }

            for (uint64_t i = 0; i < test_data_shuffled.size(); i++) {
                REQUIRE(test_block->remove(static_cast<data_ptr_t>(test_data_shuffled[i].data()),
                                           static_cast<uint32_t>(test_data_shuffled[i].size())));
                REQUIRE_FALSE(
                    test_block->contains_index(key_getter({static_cast<data_ptr_t>(test_data_shuffled[i].data()),
                                                           static_cast<uint32_t>(test_data_shuffled[i].size())})));
            }
            REQUIRE(test_block->count() == 0);
            REQUIRE(test_block->available_memory() == DEFAULT_BLOCK_SIZE - test_block->header_size);
        }
        {
            std::unique_ptr<block_t> test_block_1 = create_initialize(&resource, key_getter);

            unique_ptr<file_handle_t> handle =
                open_file(fs, fname, file_flags::READ | file_flags::FILE_CREATE, file_lock_type::NO_LOCK);
            handle->read(test_block_1->internal_buffer(), test_block_1->block_size(), 0);
            handle.reset();

            test_block_1->restore_block();

            REQUIRE(test_block_1->varify_checksum());
            REQUIRE(test_block_1->unique_indices_count() == test_data_sorted.size());
            REQUIRE(test_block_1->count() == test_data_sorted.size());

            std::unique_ptr<block_t> test_block_2 =
                test_block_1->split(static_cast<uint32_t>(test_data_sorted.size() / 2));
            REQUIRE(test_block_1->unique_indices_count() * 2 == test_data_sorted.size());
            REQUIRE(test_block_1->count() * 2 == test_data_sorted.size());
            REQUIRE(test_block_2->unique_indices_count() * 2 == test_data_sorted.size());
            REQUIRE(test_block_2->count() * 2 == test_data_sorted.size());

            for (size_t i = 0; i < test_data_sorted.size() / 2; i++) {
                REQUIRE(test_block_1->contains({static_cast<data_ptr_t>(test_data_sorted[i].data()),
                                                static_cast<uint32_t>(test_data_sorted[i].size())}));
            }
            for (size_t i = test_data_sorted.size() / 2; i < test_data_sorted.size(); i++) {
                REQUIRE(test_block_2->contains({static_cast<data_ptr_t>(test_data_sorted[i].data()),
                                                static_cast<uint32_t>(test_data_sorted[i].size())}));
            }

            test_block_1->merge(std::move(test_block_2));
            REQUIRE(test_block_1->occupied_memory());
            REQUIRE(test_block_1->count() == test_data_shuffled.size());
            REQUIRE(test_block_1->unique_indices_count() == test_data_shuffled.size());

            REQUIRE(test_block_1->end() - test_block_1->begin() == static_cast<int64_t>(test_data_shuffled.size()));
            for (auto it = test_block_1->begin(); it != test_block_1->end(); ++it) {
                auto sorted_index = static_cast<size_t>(it - test_block_1->begin());
                REQUIRE(std::memcmp(it->item.data, (test_data_sorted[sorted_index]).data(), it->item.size) == 0);
            }
            for (auto it = test_block_1->rbegin(); it != test_block_1->rend(); ++it) {
                auto sorted_index = test_data_sorted.size() - static_cast<size_t>(it - test_block_1->rbegin()) - 1;
                REQUIRE(std::memcmp(it->item.data, (test_data_sorted[sorted_index]).data(), it->item.size) == 0);
            }
        }
        remove_file(fs, fname);
    }
    INFO("block: repeated ids");
    {
        local_file_system_t fs = local_file_system_t();
        auto fname = testing_directory;
        fname /= "block_test_file";
        size_t test_data_size = 100;
        size_t duplicate_count = 4;

        auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
            return block_t::index_t(read_unaligned<uint32_t>(data.data));
        };

        std::vector<std::string> test_data;

        for (uint64_t i = 0; i < test_data_size; i++) {
            std::string str;
            str.push_back(static_cast<char>(i));
            str.push_back(0);
            str.push_back(0);
            str.push_back(0);
            for (uint64_t j = 0; j < i; j++) {
                str.push_back('a' + static_cast<char>(j));
            }
            for (size_t j = 0; j < duplicate_count; j++) {
                test_data.emplace_back(str + std::to_string(j));
            }
        }

        std::shuffle(test_data.begin(), test_data.end(), std::default_random_engine{0});

        {
            std::unique_ptr<block_t> test_block = create_initialize(&resource, key_getter);

            REQUIRE(test_block->available_memory() == DEFAULT_BLOCK_SIZE - test_block->header_size);
            REQUIRE(test_block->count() == 0);
            for (uint64_t i = 0; i < test_data.size(); i++) {
                REQUIRE(test_block->append(static_cast<data_ptr_t>(test_data[i].data()),
                                           static_cast<uint32_t>(test_data[i].size())));
                auto index = key_getter(
                    {static_cast<data_ptr_t>(test_data[i].data()), static_cast<uint32_t>(test_data[i].size())});
                REQUIRE(test_block->contains_index(index));
                for (auto it = test_block->begin(); it != test_block->end(); ++it) {
                    auto test_item = std::find_if(test_data.begin(), test_data.end(), [it](const auto& item) {
                        return item.size() == it->item.size &&
                               std::memcmp(it->item.data, item.data(), it->item.size) == 0;
                    });
                    REQUIRE(test_item != test_data.end());
                    REQUIRE(block_t::index_t(read_unaligned<uint32_t>(test_item->data())) == it->index);
                    REQUIRE(std::memcmp(it->item.data, (*test_item).data(), it->item.size) == 0);
                }
                for (auto it = test_block->rbegin(); it != test_block->rend(); ++it) {
                    auto test_item = std::find_if(test_data.begin(), test_data.end(), [it](const auto& item) {
                        return item.size() == it->item.size &&
                               std::memcmp(it->item.data, item.data(), it->item.size) == 0;
                    });
                    REQUIRE(test_item != test_data.end());
                    REQUIRE(block_t::index_t(read_unaligned<uint32_t>(test_item->data())) == it->index);
                    REQUIRE(std::memcmp(it->item.data, (*test_item).data(), it->item.size) == 0);
                }
            }
            REQUIRE(test_block->count() == test_data_size * duplicate_count);
            REQUIRE(test_block->unique_indices_count() == test_data_size);

            unique_ptr<file_handle_t> handle = open_file(fs,
                                                         fname,
                                                         file_flags::WRITE | file_flags::READ | file_flags::FILE_CREATE,
                                                         file_lock_type::NO_LOCK);
            handle->write(test_block->internal_buffer(), test_block->block_size(), 0);
            handle->sync();

            REQUIRE(test_block->count() == test_data_size * duplicate_count);
            REQUIRE(test_block->unique_indices_count() == test_data_size);
            for (uint32_t i = 0; i < test_data_size; i++) {
                auto index = key_getter({reinterpret_cast<data_ptr_t>(&i), sizeof(uint32_t)});
                REQUIRE(test_block->remove_index(index));
                REQUIRE_FALSE(test_block->contains_index(index));
            }
            REQUIRE(test_block->count() == 0);
            REQUIRE(test_block->unique_indices_count() == 0);
            REQUIRE(test_block->available_memory() == DEFAULT_BLOCK_SIZE - test_block->header_size);

            handle->read(test_block->internal_buffer(), test_block->block_size(), 0);
            test_block->restore_block();

            REQUIRE(test_block->count() == test_data_size * duplicate_count);
            REQUIRE(test_block->unique_indices_count() == test_data_size);
            for (uint64_t i = 0; i < test_data.size(); i++) {
                REQUIRE(test_block->remove(static_cast<data_ptr_t>(test_data[i].data()),
                                           static_cast<uint32_t>(test_data[i].size())));
            }
            REQUIRE(test_block->count() == 0);
            REQUIRE(test_block->unique_indices_count() == 0);
            REQUIRE(test_block->available_memory() == DEFAULT_BLOCK_SIZE - test_block->header_size);

            handle.reset();
        }
        remove_file(fs, fname);
    }

    INFO("block: string keys");
    {
        constexpr size_t test_count = 500;
        constexpr size_t test_length = 255;
        std::vector<std::string> test_data;
        test_data.reserve(test_count);
        for (size_t i = 0; i < test_count; i++) {
            test_data.emplace_back(gen_random(test_length, i + 1));
        }

        auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
            return block_t::index_t(std::string_view(data.data, data.size));
        };

        std::unique_ptr<block_t> test_block = create_initialize(&resource, key_getter);

        for (uint64_t i = 0; i < test_count; i++) {
            REQUIRE(test_block->count() == i);
            REQUIRE(test_block->unique_indices_count() == i);
            REQUIRE(test_block->append(static_cast<data_ptr_t>(test_data[i].data()),
                                       static_cast<uint32_t>(test_data[i].size())));
            REQUIRE(test_block->contains(
                {static_cast<data_ptr_t>(test_data[i].data()), static_cast<uint32_t>(test_data[i].size())}));
            REQUIRE(test_block->count() == i + 1);
            REQUIRE(test_block->unique_indices_count() == i + 1);
        }

        std::sort(test_data.begin(), test_data.end());
        for (uint64_t i = 0; i < test_count; i++) {
            REQUIRE(test_block->contains_index(key_getter(
                {static_cast<data_ptr_t>(test_data[i].data()), static_cast<uint32_t>(test_data[i].size())})));
        }
    }

    INFO("deinitialization");
    {
        local_file_system_t fs = local_file_system_t();
        if (directory_exists(fs, testing_directory)) {
            remove_directory(fs, testing_directory);
        }
    }
}

TEST_CASE("core::b_plus_tree::a_block_over_budget_is_a_value_and_the_block_stays_whole") {
    auto upstream = core::pmr::otterbrix_resource();
    core::pmr::budget_resource_t budget(&upstream, DEFAULT_BLOCK_SIZE);
    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };

    INFO("a block the budget cannot hold");
    CHECK(create_initialize(&budget, key_getter, 2 * DEFAULT_BLOCK_SIZE) == nullptr);
    CHECK(budget.used() == 0);

    std::unique_ptr<block_t> block = create_initialize(&budget, key_getter);
    REQUIRE(block != nullptr);
    REQUIRE(budget.used() == DEFAULT_BLOCK_SIZE);

    constexpr uint32_t item_size = DEFAULT_BLOCK_SIZE / 32;
    std::vector<char> buffer(item_size, 0);
    uint64_t stored = 0;
    while (block->is_memory_available(item_size)) {
        write_unaligned<uint64_t>(buffer.data(), stored);
        REQUIRE(block->append({buffer.data(), item_size}));
        stored++;
    }
    REQUIRE(stored > 1);

    INFO("a split the budget cannot hold");
    write_unaligned<uint64_t>(buffer.data(), stored);
    auto split = block->split_append(block_t::index_t(stored), {buffer.data(), item_size});
    CHECK(split.first == nullptr);
    CHECK(split.second == nullptr);
    CHECK(block->count() == stored);
    for (uint64_t i = 0; i < stored; i++) {
        CHECK(block->contains_index(block_t::index_t(i)));
    }
    CHECK_FALSE(block->contains_index(block_t::index_t(stored)));
    CHECK(budget.used() == DEFAULT_BLOCK_SIZE);
}

TEST_CASE("core::b_plus_tree::a_refused_middle_block_puts_the_split_tail_back") {
    auto upstream = core::pmr::otterbrix_resource();
    core::pmr::budget_resource_t budget(&upstream, 2 * DEFAULT_BLOCK_SIZE);
    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };

    std::unique_ptr<block_t> block = create_initialize(&budget, key_getter);
    REQUIRE(block != nullptr);
    constexpr uint32_t item_size = 64;
    std::vector<char> small(item_size, 0);
    for (uint64_t i = 0; i < 10; i++) {
        write_unaligned<uint64_t>(small.data(), i);
        REQUIRE(block->append({small.data(), item_size}));
    }

    INFO("the tail is split off, neither half takes the item, and the middle block is refused");
    constexpr uint32_t big_size = DEFAULT_BLOCK_SIZE + 4096;
    std::vector<char> big(big_size, 0);
    write_unaligned<uint64_t>(big.data(), uint64_t{5});
    auto split = block->split_append(block_t::index_t(uint64_t{5}), {big.data(), big_size});
    CHECK(split.first == nullptr);
    CHECK(split.second == nullptr);
    CHECK(block->count() == 10);
    for (uint64_t i = 6; i < 10; i++) {
        CHECK(block->contains_index(block_t::index_t(i)));
    }
    CHECK(budget.used() == DEFAULT_BLOCK_SIZE);
}

TEST_CASE("core::b_plus_tree::segment_tree") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_test");

    INFO("initialization");
    {
        local_file_system_t fs = local_file_system_t();
        if (directory_exists(fs, testing_directory)) {
            remove_directory(fs, testing_directory);
        }
        create_directory(fs, testing_directory);
    }

    INFO("segment_tree: even blocks");
    {
        local_file_system_t fs = local_file_system_t();
        auto fname = testing_directory;
        fname /= "segtree_test_file_1";
        unique_ptr<file_handle_t> handle =
            open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE);

        std::vector<dummy_alloc> test_data;
        for (uint64_t i = 1; i < 500; i += 2) {
            dummy_alloc dummy;
            dummy.size = DEFAULT_BLOCK_SIZE / 32;
            dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
            write_unaligned<uint64_t>(dummy.buffer, i);
            test_data.push_back(dummy);
        }
        for (uint64_t i = 0; i < 500; i += 2) {
            dummy_alloc dummy;
            dummy.size = DEFAULT_BLOCK_SIZE / 32;
            dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
            write_unaligned<uint64_t>(dummy.buffer, i);
            test_data.push_back(dummy);
        }

        auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
            uint64_t val;
            std::memcpy(&val, data.data, sizeof(val));
            return block_t::index_t(val);
        };

        segment_tree_t tree(&resource, key_getter, std::move(handle));

        REQUIRE(tree.blocks_count() == 0);
        REQUIRE(tree.count() == 0);

        for (uint64_t i = 0; i < 500; i++) {
            tree.contains_index(segment_tree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer)));
            REQUIRE(tree.count() == i);
            REQUIRE(tree.unique_indices_count() == i);
            REQUIRE(tree.append(test_data[i].buffer, test_data[i].size));
            REQUIRE(tree.count() == i + 1);
            REQUIRE(tree.unique_indices_count() == i + 1);

            for (auto block = tree.begin(); block != tree.end(); block++) {
                for (auto it = block->begin(); it != block->end(); it++) {
                    auto test_item = std::find_if(test_data.begin(), test_data.end(), [it](const auto& item) {
                        return read_unaligned<uint64_t>(item.buffer) ==
                               (*it).index.value<components::types::physical_type::UINT64>();
                    });
                    REQUIRE((*it).index.value<components::types::physical_type::UINT64>() ==
                            read_unaligned<uint64_t>(test_item->buffer));
                    REQUIRE(test_item->size == (*it).item.size);
                    REQUIRE(memcmp(test_item->buffer, (*it).item.data, (*it).item.size) == 0);
                }
            }
            for (auto block = tree.rbegin(); block != tree.rend(); block++) {
                for (auto it = block->rbegin(); it != block->rend(); it++) {
                    auto test_item = std::find_if(test_data.begin(), test_data.end(), [it](const auto& item) {
                        return read_unaligned<uint64_t>(item.buffer) ==
                               (*it).index.value<components::types::physical_type::UINT64>();
                    });
                    REQUIRE((*it).index.value<components::types::physical_type::UINT64>() ==
                            read_unaligned<uint64_t>(test_item->buffer));
                    REQUIRE(test_item->size == (*it).item.size);
                    REQUIRE(memcmp(test_item->buffer, (*it).item.data, (*it).item.size) == 0);
                }
            }
            REQUIRE(tree.contains_index(segment_tree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer))));
        }

        for (uint64_t i = 0; i < 500; i++) {
            auto item = tree.get_item(segment_tree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer)), 0);
            REQUIRE(test_data[i].size == item.size);
            REQUIRE(memcmp(test_data[i].buffer, item.data, item.size) == 0);
        }

        REQUIRE(tree.count() == 500);

        REQUIRE(tree.flush());
        tree.clean_load();

        REQUIRE(tree.count() == 500);

        for (uint64_t i = 0; i < 500; i++) {
            REQUIRE(tree.count() == 500 - i);
            REQUIRE(tree.unique_indices_count() == 500 - i);
            REQUIRE(tree.contains_index(segment_tree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer))));
            REQUIRE(tree.remove_index(segment_tree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer))));
            REQUIRE_FALSE(tree.contains_index(segment_tree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer))));
            REQUIRE(tree.count() == 500 - i - 1);
            REQUIRE(tree.unique_indices_count() == 500 - i - 1);
        }

        REQUIRE(tree.count() == 0);
        REQUIRE(tree.unique_indices_count() == 0);
        tree.clean_load();
        REQUIRE(tree.count() == 500);
        REQUIRE(tree.unique_indices_count() == 500);

        for (uint64_t i = 0; i < 500; i++) {
            auto item = tree.get_item(segment_tree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer)), 0);
            REQUIRE(test_data[i].size == item.size);
            REQUIRE(memcmp(test_data[i].buffer, item.data, item.size) == 0);
        }

        for (uint64_t i = 450; i < 500; i++) {
            REQUIRE(tree.contains_index(segment_tree_t::index_t(i)));
            REQUIRE(tree.remove_index(segment_tree_t::index_t(i)));
            REQUIRE_FALSE(tree.contains_index(segment_tree_t::index_t(i)));
        }

        REQUIRE(tree.count() == 450);
        REQUIRE(tree.unique_indices_count() == 450);

        REQUIRE(tree.flush());
        tree.clean_load();

        REQUIRE(tree.count() == 450);
        REQUIRE(tree.unique_indices_count() == 450);

        for (uint64_t i = 0; i < 450; i++) {
            REQUIRE(tree.contains_index(segment_tree_t::index_t(i)));
            REQUIRE(tree.remove_index(segment_tree_t::index_t(i)));
            REQUIRE_FALSE(tree.contains_index(segment_tree_t::index_t(i)));
        }

        REQUIRE(tree.blocks_count() == 0);
        REQUIRE(tree.count() == 0);
        REQUIRE(tree.unique_indices_count() == 0);

        tree.lazy_load();

        REQUIRE(tree.count() == 450);
        REQUIRE(tree.unique_indices_count() == 450);

        for (uint64_t i = 0; i < 450; i++) {
            REQUIRE(tree.contains_index(segment_tree_t::index_t(i)));
            REQUIRE(tree.remove_index(segment_tree_t::index_t(i)));
            REQUIRE_FALSE(tree.contains_index(segment_tree_t::index_t(i)));
        }

        REQUIRE(tree.blocks_count() == 0);
        REQUIRE(tree.count() == 0);
        REQUIRE(tree.unique_indices_count() == 0);

        for (uint64_t i = 0; i < 500; i++) {
            resource.deallocate(test_data[i].buffer, test_data[i].size);
        }
    }

    INFO("segment_tree: uneven blocks");
    {
        local_file_system_t fs = local_file_system_t();
        auto fname = testing_directory;
        fname /= "segtree_test_file_2";
        unique_ptr<file_handle_t> handle =
            open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE);

        auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
            uint64_t val;
            std::memcpy(&val, data.data, sizeof(val));
            return block_t::index_t(val);
        };

        std::vector<dummy_alloc> test_data;
        for (uint64_t i = 0; i < 500; i += 2) {
            dummy_alloc dummy;
            dummy.size = DEFAULT_BLOCK_SIZE / 32 * ((i % 50) + 1);
            dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
            write_unaligned<uint64_t>(dummy.buffer, i);
            test_data.push_back(dummy);
        }
        for (uint64_t i = 1; i < 500; i += 2) {
            dummy_alloc dummy;
            dummy.size = DEFAULT_BLOCK_SIZE / 32 * ((i % 50) + 1);
            dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
            write_unaligned<uint64_t>(dummy.buffer, i);
            test_data.push_back(dummy);
        }

        segment_tree_t tree(&resource, key_getter, std::move(handle));

        REQUIRE(tree.blocks_count() == 0);
        REQUIRE(tree.count() == 0);

        for (uint64_t i = 0; i < 500; i++) {
            REQUIRE_FALSE(tree.contains_index(segment_tree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer))));
            REQUIRE(tree.count() == i);
            REQUIRE(tree.unique_indices_count() == i);
            REQUIRE(tree.append(test_data[i].buffer, test_data[i].size));
            REQUIRE(tree.count() == i + 1);
            REQUIRE(tree.unique_indices_count() == i + 1);
            REQUIRE(tree.contains_index(segment_tree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer))));
        }

        for (uint64_t i = 0; i < 500; i++) {
            auto item = tree.get_item(segment_tree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer)), 0);
            REQUIRE(test_data[i].size == item.size);
            REQUIRE(memcmp(test_data[i].buffer, item.data, item.size) == 0);
        }

        REQUIRE(tree.count() == 500);
        REQUIRE(tree.unique_indices_count() == 500);

        REQUIRE(tree.flush());
        tree.clean_load();

        REQUIRE(tree.count() == 500);
        REQUIRE(tree.unique_indices_count() == 500);

        for (uint64_t i = 0; i < 500; i++) {
            REQUIRE(tree.count() == 500 - i);
            REQUIRE(tree.unique_indices_count() == 500 - i);
            REQUIRE(tree.contains_index(segment_tree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer))));
            REQUIRE(tree.remove_index(segment_tree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer))));
            REQUIRE_FALSE(tree.contains_index(segment_tree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer))));
            REQUIRE(tree.count() == 500 - i - 1);
            REQUIRE(tree.unique_indices_count() == 500 - i - 1);
        }

        REQUIRE(tree.count() == 0);
        REQUIRE(tree.unique_indices_count() == 0);
        tree.clean_load();
        REQUIRE(tree.count() == 500);
        REQUIRE(tree.unique_indices_count() == 500);

        for (uint64_t i = 0; i < 500; i++) {
            auto item = tree.get_item(segment_tree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer)), 0);
            REQUIRE(test_data[i].size == item.size);
            REQUIRE(memcmp(test_data[i].buffer, item.data, item.size) == 0);
        }

        for (uint64_t i = 450; i < 500; i++) {
            REQUIRE(tree.contains_index(segment_tree_t::index_t(i)));
            REQUIRE(tree.remove_index(segment_tree_t::index_t(i)));
            REQUIRE_FALSE(tree.contains_index(segment_tree_t::index_t(i)));
        }

        REQUIRE(tree.count() == 450);
        REQUIRE(tree.unique_indices_count() == 450);

        REQUIRE(tree.flush());
        tree.clean_load();

        REQUIRE(tree.count() == 450);
        REQUIRE(tree.unique_indices_count() == 450);

        for (uint64_t i = 0; i < 450; i++) {
            REQUIRE(tree.contains_index(segment_tree_t::index_t(i)));
            REQUIRE(tree.remove_index(segment_tree_t::index_t(i)));
            REQUIRE_FALSE(tree.contains_index(segment_tree_t::index_t(i)));
        }

        REQUIRE(tree.blocks_count() == 0);
        REQUIRE(tree.count() == 0);
        REQUIRE(tree.unique_indices_count() == 0);

        tree.lazy_load();

        REQUIRE(tree.count() == 450);
        REQUIRE(tree.unique_indices_count() == 450);

        for (uint64_t i = 0; i < 450; i++) {
            REQUIRE(tree.contains_index(segment_tree_t::index_t(i)));
            REQUIRE(tree.remove_index(segment_tree_t::index_t(i)));
            REQUIRE_FALSE(tree.contains_index(segment_tree_t::index_t(i)));
        }

        REQUIRE(tree.blocks_count() == 0);
        REQUIRE(tree.count() == 0);
        REQUIRE(tree.unique_indices_count() == 0);

        for (uint64_t i = 0; i < 500; i++) {
            resource.deallocate(test_data[i].buffer, test_data[i].size);
        }
    }

    INFO("segment_tree: duplicates");
    {
        uint32_t fake_item_size = 8192;
        size_t duplicate_count = 50;
        size_t key_num = 1000;
        local_file_system_t fs = local_file_system_t();
        auto fname = testing_directory;
        fname /= "segtree_test_file_1";
        unique_ptr<file_handle_t> handle =
            open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE);

        auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
            uint64_t val;
            std::memcpy(&val, data.data, sizeof(val));
            return block_t::index_t(val);
        };

        segment_tree_t tree(&resource, key_getter, std::move(handle));
        std::vector<std::pair<uint64_t, uint64_t>> test_data;
        test_data.reserve(key_num * duplicate_count);
        for (uint64_t i = 0; i < key_num; i++) {
            for (uint64_t j = 0; j < duplicate_count; j++) {
                test_data.emplace_back(i, j);
            }
        }
        std::shuffle(test_data.begin(), test_data.end(), std::default_random_engine{0});

        std::vector<size_t> duplicates(key_num, 0);
        size_t unique_added = 0;
        uint64_t* fake_buffer = static_cast<uint64_t*>(resource.allocate(fake_item_size));

        for (uint64_t i = 0; i < key_num * duplicate_count; i++) {
            *fake_buffer = test_data[i].first;
            *(fake_buffer + 1) = test_data[i].second;
            REQUIRE(tree.item_count(btree_t::index_t(test_data[i].first)) == duplicates[test_data[i].first]);
            REQUIRE(tree.unique_indices_count() == unique_added);
            REQUIRE(tree.append({reinterpret_cast<data_ptr_t>(fake_buffer), fake_item_size}));
            REQUIRE(tree.contains_index(btree_t::index_t(test_data[i].first)));
            REQUIRE(tree.contains(btree_t::index_t(test_data[i].first),
                                  {reinterpret_cast<data_ptr_t>(fake_buffer), fake_item_size}));
            if (duplicates[test_data[i].first] == 0) {
                unique_added++;
            }
            duplicates[test_data[i].first]++;
            REQUIRE(tree.item_count(btree_t::index_t(test_data[i].first)) == duplicates[test_data[i].first]);
            REQUIRE(tree.unique_indices_count() == unique_added);
        }
        REQUIRE(tree.count() == key_num * duplicate_count);
        REQUIRE(tree.unique_indices_count() == key_num);
        for (uint64_t i = 0; i < key_num; i++) {
            REQUIRE(tree.contains_index(segment_tree_t::index_t(i)));
            REQUIRE(tree.item_count(segment_tree_t::index_t(i)) == duplicate_count);
        }
        for (uint64_t i = 0; i < key_num; i++) {
            REQUIRE(tree.remove_index(segment_tree_t::index_t(i)));
            REQUIRE(tree.count() == (key_num - i - 1) * duplicate_count);
        }
        REQUIRE(tree.count() == 0);
        REQUIRE(tree.unique_indices_count() == 0);

        resource.deallocate(fake_buffer, fake_item_size);
    }

    INFO("segment_tree: memory overflow");
    {
        core::pmr::budget_resource_t limited_resource(&upstream, DEFAULT_BLOCK_SIZE * 64);

        local_file_system_t fs = local_file_system_t();
        auto fname = testing_directory;
        fname /= "segtree_test_file_1";
        unique_ptr<file_handle_t> handle =
            open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE);

        auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
            uint64_t val;
            std::memcpy(&val, data.data, sizeof(val));
            return block_t::index_t(val);
        };

        segment_tree_t tree(&limited_resource, key_getter, std::move(handle));

        size_t dummy_size = DEFAULT_BLOCK_SIZE / 32;
        size_t test_count = 5000;
        uint64_t* buffer = static_cast<uint64_t*>(resource.allocate(dummy_size));
        std::vector<uint64_t> test_data;
        test_data.resize(test_count);
        for (uint64_t i = 0; i < test_count; i++) {
            test_data[i] = i;
        }
        std::shuffle(test_data.begin(), test_data.end(), std::default_random_engine{0});

        for (uint64_t i = 0; i < test_count; i++) {
            *buffer = test_data[i];
            REQUIRE(tree.count() == i);
            REQUIRE(tree.unique_indices_count() == i);
            REQUIRE(tree.append(reinterpret_cast<data_ptr_t>(buffer), static_cast<uint32_t>(dummy_size)));
            REQUIRE(tree.count() == i + 1);
            REQUIRE(tree.unique_indices_count() == i + 1);
        }

        for (uint64_t i = 0; i < test_count; i++) {
            REQUIRE(tree.contains_index(segment_tree_t::index_t(i)));
        }

        REQUIRE(tree.flush());
        tree.clean_load();
        CHECK(tree.load_failure() == load_failure_t::out_of_memory);
        CHECK_FALSE(tree.poisoned());
        tree.reset_load_failure();

        for (uint64_t i = 0; i < test_count; i++) {
            REQUIRE(tree.remove_index(segment_tree_t::index_t(i)));
        }

        resource.deallocate(buffer, dummy_size);
    }

    INFO("string keys");
    {
        local_file_system_t fs = local_file_system_t();
        auto fname = testing_directory;
        fname /= "segtree_test_file_1";
        unique_ptr<file_handle_t> handle =
            open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE);

        constexpr size_t test_count = 500;
        constexpr size_t test_length = 255;
        std::vector<std::string> test_data;
        test_data.reserve(test_count);
        for (size_t i = 0; i < test_count; i++) {
            test_data.emplace_back(gen_random(test_length, i + 1));
        }

        auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
            return block_t::index_t(std::string_view(data.data, data.size));
        };

        segment_tree_t tree(&resource, key_getter, std::move(handle));

        for (uint64_t i = 0; i < test_count; i++) {
            REQUIRE(tree.count() == i);
            REQUIRE(tree.unique_indices_count() == i);
            REQUIRE(
                tree.append(static_cast<data_ptr_t>(test_data[i].data()), static_cast<uint32_t>(test_data[i].size())));
            REQUIRE(tree.contains(
                {static_cast<data_ptr_t>(test_data[i].data()), static_cast<uint32_t>(test_data[i].size())}));
            REQUIRE(tree.count() == i + 1);
            REQUIRE(tree.unique_indices_count() == i + 1);
        }

        REQUIRE(tree.flush());
        tree.clean_load();

        for (uint64_t i = 0; i < test_count; i++) {
            segment_tree_t::index_t index =
                key_getter({static_cast<data_ptr_t>(test_data[i].data()), static_cast<uint32_t>(test_data[i].size())});
            REQUIRE(tree.contains_index(index));
            REQUIRE(tree.remove_index(index));
            REQUIRE_FALSE(tree.contains_index(index));
        }

        tree.lazy_load();

        for (uint64_t i = 0; i < test_count; i++) {
            segment_tree_t::index_t index =
                key_getter({static_cast<data_ptr_t>(test_data[i].data()), static_cast<uint32_t>(test_data[i].size())});
            REQUIRE(tree.contains_index(index));
            REQUIRE(tree.remove(
                {static_cast<data_ptr_t>(test_data[i].data()), static_cast<uint32_t>(test_data[i].size())}));
            REQUIRE_FALSE(tree.contains_index(index));
        }
    }

    INFO("deinitialization");
    {
        local_file_system_t fs = local_file_system_t();
        if (directory_exists(fs, testing_directory)) {
            remove_directory(fs, testing_directory);
        }
    }
}

// Regression: two of three sites shrinking a block in place never marked it modified, so flush() never rewrote it.
TEST_CASE("core::b_plus_tree::segment_tree_split_persists_the_shrunk_source") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_split_persistence");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        uint64_t val;
        std::memcpy(&val, data.data, sizeof(val));
        return block_t::index_t(val);
    };

    auto collect = [](segment_tree_t& tree) {
        std::vector<uint64_t> out;
        for (auto block = tree.begin(); block != tree.end(); block++) {
            for (auto it = block->begin(); it != block->end(); it++) {
                out.push_back((*it).index.value<components::types::physical_type::UINT64>());
            }
        }
        std::sort(out.begin(), out.end());
        return out;
    };

    constexpr uint64_t kItems = 600;
    std::vector<dummy_alloc> test_data;
    for (uint64_t i = 0; i < kItems; i++) {
        dummy_alloc dummy;
        dummy.size = DEFAULT_BLOCK_SIZE / 32;
        dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
        write_unaligned<uint64_t>(dummy.buffer, i);
        test_data.push_back(dummy);
    }

    auto left_name = testing_directory;
    left_name /= "split_left";
    auto right_name = testing_directory;
    right_name /= "split_right";

    segment_tree_t tree(&resource,
                        key_getter,
                        open_file(fs, left_name, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
    for (uint64_t i = 0; i < kItems; i++) {
        REQUIRE(tree.append(test_data[i].buffer, test_data[i].size));
    }
    REQUIRE(tree.blocks_count() > 1);

    // Must flush before splitting, or the fill-time `modified` flags mask the defect.
    REQUIRE(tree.flush());
    tree.clean_load();

    auto other = tree.split(open_file(fs, right_name, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
    REQUIRE(other != nullptr);

    const auto left_before = collect(tree);
    const auto right_before = collect(*other);
    REQUIRE(left_before.size() + right_before.size() == kItems);

    REQUIRE(tree.flush());
    REQUIRE(other->flush());
    tree.clean_load();
    other->clean_load();

    const auto left_after = collect(tree);
    const auto right_after = collect(*other);

    INFO("left leaf held " << left_before.size() << " items before the flush and " << left_after.size()
                           << " after reloading them from disk");
    CHECK(left_after == left_before);
    CHECK(right_after == right_before);

    std::vector<uint64_t> all;
    all.insert(all.end(), left_after.begin(), left_after.end());
    all.insert(all.end(), right_after.begin(), right_after.end());
    std::sort(all.begin(), all.end());
    REQUIRE(all.size() == kItems);
    for (uint64_t i = 0; i < kItems; i++) {
        CHECK(all[i] == i);
    }

    for (auto& dummy : test_data) {
        resource.deallocate(dummy.buffer, dummy.size);
    }
}

TEST_CASE("core::b_plus_tree::segment_tree_balance_persists_the_shrunk_source") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_balance_persistence");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        uint64_t val;
        std::memcpy(&val, data.data, sizeof(val));
        return block_t::index_t(val);
    };

    auto collect = [](segment_tree_t& tree) {
        std::vector<uint64_t> out;
        for (auto block = tree.begin(); block != tree.end(); block++) {
            for (auto it = block->begin(); it != block->end(); it++) {
                out.push_back((*it).index.value<components::types::physical_type::UINT64>());
            }
        }
        std::sort(out.begin(), out.end());
        return out;
    };

    constexpr uint64_t kFull = 600;
    constexpr uint64_t kSparse = 560;
    std::vector<dummy_alloc> test_data;
    for (uint64_t i = 0; i < kFull + kSparse; i++) {
        dummy_alloc dummy;
        dummy.size = DEFAULT_BLOCK_SIZE / 32;
        dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
        write_unaligned<uint64_t>(dummy.buffer, i);
        test_data.push_back(dummy);
    }

    auto low_name = testing_directory;
    low_name /= "balance_low";
    auto high_name = testing_directory;
    high_name /= "balance_high";

    segment_tree_t low(&resource,
                       key_getter,
                       open_file(fs, low_name, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
    auto high = std::make_unique<segment_tree_t>(
        &resource,
        key_getter,
        open_file(fs, high_name, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));

    for (uint64_t i = 0; i < kFull; i++) {
        REQUIRE(high->append(test_data[i].buffer, test_data[i].size));
    }
    for (uint64_t i = kFull; i < kFull + kSparse; i++) {
        REQUIRE(low.append(test_data[i].buffer, test_data[i].size));
    }
    REQUIRE(high->blocks_count() > 1);

    REQUIRE(low.flush());
    REQUIRE(high->flush());
    low.clean_load();
    high->clean_load();

    low.balance_with(high);

    const auto low_before = collect(low);
    const auto high_before = collect(*high);
    REQUIRE(low_before.size() + high_before.size() == kFull + kSparse);

    REQUIRE(low.flush());
    REQUIRE(high->flush());
    low.clean_load();
    high->clean_load();

    INFO("after balancing, the donor held " << high_before.size() << " items before the flush and "
                                            << collect(*high).size() << " after reloading from disk");
    CHECK(collect(low) == low_before);
    CHECK(collect(*high) == high_before);

    std::vector<uint64_t> all;
    const auto l = collect(low);
    const auto h = collect(*high);
    all.insert(all.end(), l.begin(), l.end());
    all.insert(all.end(), h.begin(), h.end());
    std::sort(all.begin(), all.end());
    REQUIRE(all.size() == kFull + kSparse);
    for (uint64_t i = 0; i < kFull + kSparse; i++) {
        CHECK(all[i] == i);
    }

    for (auto& dummy : test_data) {
        resource.deallocate(dummy.buffer, dummy.size);
    }
}

// Regression: close_gaps_() moved a metadata-only block without writing its bytes; the next load read unwritten space.
TEST_CASE("core::b_plus_tree::segment_tree_close_gaps_moves_unloaded_blocks") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_close_gaps");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        uint64_t val;
        std::memcpy(&val, data.data, sizeof(val));
        return block_t::index_t(val);
    };

    auto collect = [](segment_tree_t& tree) {
        std::vector<uint64_t> out;
        for (auto block = tree.begin(); block != tree.end(); block++) {
            for (auto it = block->begin(); it != block->end(); it++) {
                out.push_back((*it).index.value<components::types::physical_type::UINT64>());
            }
        }
        std::sort(out.begin(), out.end());
        return out;
    };

    constexpr uint64_t kItems = 600;
    std::vector<dummy_alloc> test_data;
    for (uint64_t i = 0; i < kItems; i++) {
        dummy_alloc dummy;
        dummy.size = DEFAULT_BLOCK_SIZE / 32;
        dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
        write_unaligned<uint64_t>(dummy.buffer, i);
        test_data.push_back(dummy);
    }

    auto fname = testing_directory;
    fname /= "close_gaps_file";
    segment_tree_t tree(&resource,
                        key_getter,
                        open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
    for (uint64_t i = 0; i < kItems; i++) {
        REQUIRE(tree.append(test_data[i].buffer, test_data[i].size));
    }
    REQUIRE(tree.blocks_count() > 2);
    REQUIRE(tree.flush());
    tree.clean_load();

    std::vector<uint64_t> first_block_keys;
    {
        auto block = tree.begin();
        for (auto it = block->begin(); it != block->end(); it++) {
            first_block_keys.push_back((*it).index.value<components::types::physical_type::UINT64>());
        }
    }
    REQUIRE(first_block_keys.size() > 1);

    tree.lazy_load();

    for (uint64_t key : first_block_keys) {
        REQUIRE(tree.remove_index(segment_tree_t::index_t(key)));
    }

    REQUIRE(tree.flush());
    tree.clean_load();

    std::vector<uint64_t> expected;
    for (uint64_t i = 0; i < kItems; i++) {
        if (std::find(first_block_keys.begin(), first_block_keys.end(), i) == first_block_keys.end()) {
            expected.push_back(i);
        }
    }
    const auto actual = collect(tree);
    INFO("expected " << expected.size() << " surviving items, read " << actual.size() << " back from disk");
    CHECK(actual == expected);

    for (auto& dummy : test_data) {
        resource.deallocate(dummy.buffer, dummy.size);
    }
}

// Regression: remove_index() loaded the FIRST block of a multi-block range but not the LAST.
TEST_CASE("core::b_plus_tree::segment_tree_remove_index_loads_the_last_block_of_the_range") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_remove_index_lazy");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        uint64_t val;
        std::memcpy(&val, data.data, sizeof(val));
        return block_t::index_t(val);
    };

    constexpr uint64_t kShared = 42;
    constexpr uint64_t kSharedCount = 40;
    constexpr uint64_t kOthers = 60;
    std::vector<dummy_alloc> test_data;
    for (uint64_t i = 0; i < kSharedCount; i++) {
        dummy_alloc dummy;
        dummy.size = DEFAULT_BLOCK_SIZE / 32;
        dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
        std::memset(dummy.buffer, 0, dummy.size);
        write_unaligned<uint64_t>(dummy.buffer, kShared);
        write_unaligned<uint64_t>(dummy.buffer + sizeof(uint64_t), i);
        test_data.push_back(dummy);
    }
    for (uint64_t i = 0; i < kOthers; i++) {
        dummy_alloc dummy;
        dummy.size = DEFAULT_BLOCK_SIZE / 32;
        dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
        std::memset(dummy.buffer, 0, dummy.size);
        write_unaligned<uint64_t>(dummy.buffer, 1000 + i);
        test_data.push_back(dummy);
    }

    auto fname = testing_directory;
    fname /= "remove_index_lazy_file";
    segment_tree_t tree(&resource,
                        key_getter,
                        open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
    for (const auto& item : test_data) {
        REQUIRE(tree.append(item.buffer, item.size));
    }
    REQUIRE(tree.blocks_count() > 2);

    REQUIRE(tree.flush());
    tree.lazy_load();

    REQUIRE(tree.remove_index(segment_tree_t::index_t(kShared)));

    CHECK(tree.count() == kOthers);
    CHECK_FALSE(tree.contains_index(segment_tree_t::index_t(kShared)));
    for (uint64_t i = 0; i < kOthers; i++) {
        CHECK(tree.contains_index(segment_tree_t::index_t(1000 + i)));
    }

    for (auto& dummy : test_data) {
        resource.deallocate(dummy.buffer, dummy.size);
    }
}

// Regression: remove() charged unique_id_count_ once per-BLOCK, so a key spanning K blocks was charged K times.
TEST_CASE("core::b_plus_tree::segment_tree_remove_charges_a_multi_block_key_once") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_remove_unique_count");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        uint64_t val;
        std::memcpy(&val, data.data, sizeof(val));
        return block_t::index_t(val);
    };

    constexpr uint64_t kDoomed = 1;
    constexpr uint64_t kSurvivor = 2;
    constexpr uint64_t kPerKey = 40;
    std::vector<dummy_alloc> doomed_items;
    std::vector<dummy_alloc> survivor_items;
    for (uint64_t i = 0; i < kPerKey; i++) {
        dummy_alloc dummy;
        dummy.size = DEFAULT_BLOCK_SIZE / 32;
        dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
        std::memset(dummy.buffer, 0, dummy.size);
        write_unaligned<uint64_t>(dummy.buffer, kDoomed);
        write_unaligned<uint64_t>(dummy.buffer + sizeof(uint64_t), i);
        doomed_items.push_back(dummy);
    }
    for (uint64_t i = 0; i < kPerKey; i++) {
        dummy_alloc dummy;
        dummy.size = DEFAULT_BLOCK_SIZE / 32;
        dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
        std::memset(dummy.buffer, 0, dummy.size);
        write_unaligned<uint64_t>(dummy.buffer, kSurvivor);
        write_unaligned<uint64_t>(dummy.buffer + sizeof(uint64_t), i);
        survivor_items.push_back(dummy);
    }

    auto fname = testing_directory;
    fname /= "remove_unique_count_file";
    segment_tree_t tree(&resource,
                        key_getter,
                        open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
    for (const auto& item : doomed_items) {
        REQUIRE(tree.append(item.buffer, item.size));
    }
    for (const auto& item : survivor_items) {
        REQUIRE(tree.append(item.buffer, item.size));
    }
    REQUIRE(tree.blocks_count() > 2);
    REQUIRE(tree.count() == 2 * kPerKey);
    REQUIRE(tree.unique_indices_count() == 2);

    for (uint64_t i = 0; i < kPerKey; i++) {
        REQUIRE(tree.remove({doomed_items[i].buffer, doomed_items[i].size}));
        const size_t expected = (i + 1 == kPerKey) ? 1 : 2;
        REQUIRE(tree.unique_indices_count() == expected);
    }

    CHECK_FALSE(tree.contains_index(segment_tree_t::index_t(kDoomed)));
    CHECK(tree.contains_index(segment_tree_t::index_t(kSurvivor)));
    CHECK(tree.count() == kPerKey);
    CHECK(tree.unique_indices_count() == 1);

    for (auto& dummy : doomed_items) {
        resource.deallocate(dummy.buffer, dummy.size);
    }
    for (auto& dummy : survivor_items) {
        resource.deallocate(dummy.buffer, dummy.size);
    }
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
}

namespace {
    // [key u64][row u64][fill]
    std::string make_keyed_record(uint64_t key, uint64_t row, size_t size, char fill) {
        std::string record(size, fill);
        write_unaligned<uint64_t>(record.data(), key);
        write_unaligned<uint64_t>(record.data() + sizeof(uint64_t), row);
        return record;
    }

    block_t::item_data as_item(std::string& record) {
        return block_t::item_data{record.data(), static_cast<uint32_t>(record.size())};
    }

    block_t::index_t keyed_record_key(const block_t::item_data& data) {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    }

    void verify_segment_tree(segment_tree_t& tree, std::vector<std::string>& records, size_t unique_keys) {
        REQUIRE(tree.count() == records.size());
        REQUIRE(tree.unique_indices_count() == unique_keys);
        for (auto& record : records) {
            REQUIRE(tree.contains(as_item(record)));
        }
        size_t stored = 0;
        for (auto block = tree.begin(); block != tree.end(); block++) {
            for (auto it = block->begin(); it != block->end(); it++) {
                stored++;
            }
        }
        REQUIRE(stored == records.size());
    }
} // namespace

TEST_CASE("core::b_plus_tree::update") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);

    SECTION("block") {
        // [key length][key][payload]: the key is a view into the record, so a shifted record needs its key rebased
        auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
            return block_t::index_t(std::string_view(data.data + 1, static_cast<uint8_t>(data.data[0])));
        };
        constexpr size_t key_length = 20;
        auto make_record = [](const std::string& key, size_t payload_size, char payload) {
            std::string record;
            record.push_back(static_cast<char>(key.size()));
            record += key;
            record.append(payload_size, payload);
            return record;
        };

        std::vector<std::string> records;
        for (size_t i = 0; i < 50; i++) {
            records.emplace_back(make_record(gen_random(key_length, i + 1), 8, 'a'));
        }
        std::unique_ptr<block_t> block = create_initialize(&resource, key_getter);
        REQUIRE(block != nullptr);
        for (auto& record : records) {
            REQUIRE(block->append(as_item(record)));
        }

        auto verify = [&](const block_t& checked) {
            REQUIRE(checked.count() == records.size());
            for (auto& record : records) {
                REQUIRE(checked.contains(as_item(record)));
                REQUIRE(checked.contains_index(key_getter(as_item(record))));
            }
            std::vector<std::string> sorted = records;
            std::sort(sorted.begin(), sorted.end(), [&](std::string& lhs, std::string& rhs) {
                return key_getter(as_item(lhs)) < key_getter(as_item(rhs));
            });
            size_t position = 0;
            for (auto it = checked.begin(); it != checked.end(); ++it, ++position) {
                REQUIRE(it->index == key_getter(as_item(sorted[position])));
                REQUIRE(std::string_view(it->item.data, it->item.size) == sorted[position]);
            }
            REQUIRE(position == records.size());
        };

        // appended 11th: the records appended after it sit at higher offsets and move on a size change
        constexpr size_t target = 10;
        const std::string key = records[target].substr(1, key_length);

        INFO("same size");
        {
            const size_t available = block->available_memory();
            std::string updated = make_record(key, 8, 'b');
            REQUIRE(block->update(key_getter(as_item(updated)), as_item(records[target]), as_item(updated)));
            records[target] = updated;
            REQUIRE(block->available_memory() == available);
            verify(*block);
        }

        INFO("larger");
        {
            const size_t available = block->available_memory();
            std::string updated = make_record(key, 40, 'c');
            REQUIRE(block->update(key_getter(as_item(updated)), as_item(records[target]), as_item(updated)));
            records[target] = updated;
            REQUIRE(block->available_memory() == available - 32);
            verify(*block);
        }

        INFO("smaller");
        {
            const size_t available = block->available_memory();
            std::string updated = make_record(key, 3, 'd');
            REQUIRE(block->update(key_getter(as_item(updated)), as_item(records[target]), as_item(updated)));
            records[target] = updated;
            REQUIRE(block->available_memory() == available + 37);
            verify(*block);
        }

        INFO("no record with these bytes");
        {
            std::string absent = make_record(key, 3, 'x');
            std::string updated = make_record(key, 3, 'e');
            REQUIRE_FALSE(block->update(key_getter(as_item(updated)), as_item(absent), as_item(updated)));
            verify(*block);
        }

        INFO("more than the free room");
        {
            const size_t available = block->available_memory();
            std::string updated = make_record(key, 3 + available + 1, 'f');
            REQUIRE_FALSE(block->update(key_getter(as_item(updated)), as_item(records[target]), as_item(updated)));
            REQUIRE(block->available_memory() == available);
            verify(*block);
        }

        INFO("the rewritten buffer restores");
        {
            std::unique_ptr<block_t> restored = create_initialize(&resource, key_getter);
            REQUIRE(restored != nullptr);
            std::memcpy(restored->internal_buffer(), block->internal_buffer(), block->block_size());
            restored->restore_block();
            REQUIRE(restored->available_memory() == block->available_memory());
            verify(*restored);
        }
    }

    SECTION("segment tree") {
        path_t testing_directory = scratch_dir("segment_tree_update");
        local_file_system_t fs = local_file_system_t();
        if (directory_exists(fs, testing_directory)) {
            remove_directory(fs, testing_directory);
        }
        create_directory(fs, testing_directory);

        constexpr size_t record_size = DEFAULT_BLOCK_SIZE / 32;
        constexpr size_t unique_keys = 10;
        // key 1 spans several blocks
        std::vector<std::string> records;
        for (uint64_t key = 0; key < unique_keys; key++) {
            const uint64_t rows = key == 1 ? 40 : 5;
            for (uint64_t row = 0; row < rows; row++) {
                records.emplace_back(make_keyed_record(key, row, record_size, 'a'));
            }
        }

        auto fname = testing_directory;
        fname /= "update_file";
        segment_tree_t tree(&resource,
                            keyed_record_key,
                            open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
        for (auto& record : records) {
            REQUIRE(tree.append(as_item(record)));
        }
        REQUIRE(tree.blocks_count() > 2);
        verify_segment_tree(tree, records, unique_keys);

        // past the first block of key 1
        const size_t target = 5 + 30;
        const segment_tree_t::index_t key(uint64_t{1});

        INFO("in place");
        {
            std::string updated = make_keyed_record(1, 30, record_size, 'b');
            REQUIRE(tree.update(key, as_item(records[target]), as_item(updated)) == update_result_t::updated);
            REQUIRE_FALSE(tree.contains(as_item(records[target])));
            records[target] = updated;
            verify_segment_tree(tree, records, unique_keys);
        }

        INFO("no room in the record's block, then relocated");
        {
            std::string updated = make_keyed_record(1, 30, DEFAULT_BLOCK_SIZE - 4096, 'c');
            REQUIRE(tree.update(key, as_item(records[target]), as_item(updated)) == update_result_t::no_room);
            verify_segment_tree(tree, records, unique_keys);
            REQUIRE(tree.relocate(key, as_item(records[target]), as_item(updated)));
            REQUIRE_FALSE(tree.contains(as_item(records[target])));
            records[target] = updated;
            verify_segment_tree(tree, records, unique_keys);
        }

        INFO("smaller, in place");
        {
            std::string updated = make_keyed_record(1, 30, record_size / 2, 'd');
            REQUIRE(tree.update(key, as_item(records[target]), as_item(updated)) == update_result_t::updated);
            REQUIRE_FALSE(tree.contains(as_item(records[target])));
            records[target] = updated;
            verify_segment_tree(tree, records, unique_keys);
        }

        INFO("no record with these bytes");
        {
            std::string absent = make_keyed_record(1, 30, record_size, 'x');
            std::string updated = make_keyed_record(1, 30, record_size, 'e');
            REQUIRE(tree.update(key, as_item(absent), as_item(updated)) == update_result_t::absent);
            REQUIRE_FALSE(tree.relocate(key, as_item(absent), as_item(updated)));
            verify_segment_tree(tree, records, unique_keys);
        }

        INFO("another key");
        {
            std::string moved = make_keyed_record(2, 30, records[target].size(), 'k');
            REQUIRE(tree.update(key, as_item(records[target]), as_item(moved)) == update_result_t::key_changed);
            REQUIRE_FALSE(tree.relocate(key, as_item(records[target]), as_item(moved)));
            REQUIRE_FALSE(tree.contains(as_item(moved)));
            verify_segment_tree(tree, records, unique_keys);
        }

        INFO("a block that is not in memory");
        {
            REQUIRE(tree.flush());
            tree.lazy_load();
            // key 7, row 2
            const size_t lazy_target = 5 + 40 + 5 * 5 + 2;
            std::string updated = make_keyed_record(7, 2, record_size, 'f');
            REQUIRE(tree.update(segment_tree_t::index_t(uint64_t{7}),
                                as_item(records[lazy_target]),
                                as_item(updated)) == update_result_t::updated);
            records[lazy_target] = updated;
            verify_segment_tree(tree, records, unique_keys);
        }

        INFO("written and read back");
        {
            REQUIRE(tree.flush());
            tree.clean_load();
            REQUIRE(tree.load_failure() == load_failure_t::none);
            verify_segment_tree(tree, records, unique_keys);
        }

        if (directory_exists(fs, testing_directory)) {
            remove_directory(fs, testing_directory);
        }
    }

    SECTION("unreadable block") {
        path_t testing_directory = scratch_dir("segment_tree_update_unreadable");
        local_file_system_t fs = local_file_system_t();
        if (directory_exists(fs, testing_directory)) {
            remove_directory(fs, testing_directory);
        }
        create_directory(fs, testing_directory);

        constexpr size_t record_size = DEFAULT_BLOCK_SIZE / 32;
        std::vector<std::string> records;
        for (uint64_t key = 0; key < 100; key++) {
            records.emplace_back(make_keyed_record(key, 0, record_size, 'a'));
        }
        auto fname = testing_directory;
        fname /= "update_unreadable_file";
        {
            segment_tree_t tree(&resource,
                                keyed_record_key,
                                open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
            for (auto& record : records) {
                REQUIRE(tree.append(as_item(record)));
            }
            REQUIRE(tree.blocks_count() > 1);
            REQUIRE(tree.flush());
        }

        io_faults_t faults;
        auto inner = open_file(fs, fname, file_flags::READ | file_flags::WRITE);
        segment_tree_t tree(&resource,
                            keyed_record_key,
                            std::make_unique<faulty_leaf_file_t>(std::move(inner), faults));
        tree.lazy_load();
        REQUIRE(tree.load_failure() == load_failure_t::none);

        const segment_tree_t::index_t key(uint64_t{50});
        std::string updated = make_keyed_record(50, 0, record_size, 'b');
        std::string grown = make_keyed_record(50, 0, DEFAULT_BLOCK_SIZE - 4096, 'c');
        faults.refuse_block_reads = true;
        REQUIRE(tree.update(key, as_item(records[50]), as_item(updated)) == update_result_t::absent);
        REQUIRE(tree.load_failure() == load_failure_t::io_error);
        REQUIRE_FALSE(tree.relocate(key, as_item(records[50]), as_item(grown)));

        faults.refuse_block_reads = false;
        tree.reset_load_failure();
        REQUIRE(tree.count() == records.size());
        REQUIRE(tree.contains(as_item(records[50])));
        REQUIRE_FALSE(tree.contains(as_item(updated)));
        REQUIRE_FALSE(tree.contains(as_item(grown)));
        REQUIRE(tree.update(key, as_item(records[50]), as_item(updated)) == update_result_t::updated);
        REQUIRE(tree.contains(as_item(updated)));

        if (directory_exists(fs, testing_directory)) {
            remove_directory(fs, testing_directory);
        }
    }

    SECTION("btree") {
        path_t testing_directory = scratch_dir("btree_update");
        local_file_system_t fs = local_file_system_t();
        if (directory_exists(fs, testing_directory)) {
            remove_directory(fs, testing_directory);
        }
        create_directory(fs, testing_directory);

        constexpr size_t record_size = 64;
        constexpr uint64_t unique_keys = 301;
        std::vector<std::string> records;
        for (uint64_t key = 0; key < unique_keys; key++) {
            records.emplace_back(make_keyed_record(key, 0, record_size, 'a'));
        }
        // a dozen keys per leaf: the records below sit in different leaves
        btree_t tree(&resource, fs, testing_directory, keyed_record_key, 12);
        for (auto& record : records) {
            REQUIRE(tree.append(as_item(record)));
        }
        auto verify = [&]() {
            REQUIRE(tree.size() == records.size());
            REQUIRE(tree.unique_indices_count() == unique_keys);
            for (auto& record : records) {
                REQUIRE(tree.contains(keyed_record_key(as_item(record)), as_item(record)));
            }
        };
        auto update = [&](uint64_t key, size_t size, char fill) {
            std::string updated = make_keyed_record(key, 0, size, fill);
            REQUIRE(tree.update(as_item(records[key]), as_item(updated)));
            REQUIRE_FALSE(tree.contains(btree_t::index_t(key), as_item(records[key])));
            records[key] = updated;
        };

        INFO("in place");
        for (uint64_t key : {uint64_t{0}, uint64_t{150}, uint64_t{300}}) {
            update(key, record_size, 'b');
        }
        verify();

        INFO("larger than a block");
        update(151, DEFAULT_BLOCK_SIZE + 4096, 'c');
        verify();

        INFO("no record with these bytes");
        {
            std::string absent = make_keyed_record(20, 0, record_size, 'x');
            std::string updated = make_keyed_record(20, 0, record_size, 'e');
            REQUIRE_FALSE(tree.update(as_item(absent), as_item(updated)));
            verify();
        }

        INFO("another key");
        {
            std::string moved = make_keyed_record(21, 0, record_size, 'k');
            REQUIRE_FALSE(tree.update(as_item(records[20]), as_item(moved)));
            REQUIRE_FALSE(tree.contains(btree_t::index_t(uint64_t{21}), as_item(moved)));
            REQUIRE_FALSE(tree.contains(btree_t::index_t(uint64_t{20}), as_item(moved)));
            verify();
        }

        INFO("written and read back");
        REQUIRE(tree.flush());
        tree.load();
        REQUIRE(tree.load_failure() == load_failure_t::none);
        verify();
        update(151, record_size, 'd');
        verify();

        remove_directory(fs, testing_directory);
    }

    SECTION("btree budget") {
        core::pmr::budget_resource_t budget(&upstream, no_limit);
        path_t testing_directory = scratch_dir("btree_update_budget");
        local_file_system_t fs = local_file_system_t();
        if (directory_exists(fs, testing_directory)) {
            remove_directory(fs, testing_directory);
        }
        create_directory(fs, testing_directory);

        constexpr size_t record_size = 64;
        std::vector<std::string> records;
        for (uint64_t key = 0; key < 10; key++) {
            records.emplace_back(make_keyed_record(key, 0, record_size, 'a'));
        }
        // one leaf: nothing else to evict for room
        btree_t tree(&budget, fs, testing_directory, keyed_record_key, 12);
        for (auto& record : records) {
            REQUIRE(tree.append(as_item(record)));
        }
        REQUIRE(budget.set_limit(budget.used() + DEFAULT_BLOCK_SIZE / 2));

        std::string same_size = make_keyed_record(3, 0, record_size, 'b');
        REQUIRE(tree.update(as_item(records[3]), as_item(same_size)));
        REQUIRE(tree.contains(btree_t::index_t(uint64_t{3}), as_item(same_size)));

        std::string grown = make_keyed_record(5, 0, DEFAULT_BLOCK_SIZE + 4096, 'c');
        REQUIRE_FALSE(tree.update(as_item(records[5]), as_item(grown)));
        REQUIRE(tree.take_memory_shortfall().needed != 0);
        REQUIRE(tree.size() == records.size());
        REQUIRE(tree.contains(btree_t::index_t(uint64_t{5}), as_item(records[5])));
        REQUIRE_FALSE(tree.contains(btree_t::index_t(uint64_t{5}), as_item(grown)));

        REQUIRE(budget.set_limit(no_limit));
        REQUIRE(tree.update(as_item(records[5]), as_item(grown)));
        REQUIRE(tree.contains(btree_t::index_t(uint64_t{5}), as_item(grown)));
        REQUIRE(tree.size() == records.size());

        remove_directory(fs, testing_directory);
    }
}

TEST_CASE("core::b_plus_tree::flush_does_not_write_uninitialised_memory") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_uninitialised");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    constexpr uint8_t kPoison = 0xAB;
    constexpr size_t kLeafHeaderSize = 2 * DEFAULT_BLOCK_SIZE;

    auto poison_the_pool = [&](size_t bytes) {
        constexpr size_t kChunks = 32;
        std::vector<void*> scratch;
        scratch.reserve(kChunks);
        for (size_t i = 0; i < kChunks; i++) {
            void* p = resource.allocate(bytes, alignof(size_t));
            std::memset(p, kPoison, bytes);
            scratch.push_back(p);
        }
        for (auto it = scratch.rbegin(); it != scratch.rend(); ++it) {
            resource.deallocate(*it, bytes, alignof(size_t));
        }
    };

    // Counts a RUN of the pattern, not single matches — a single coincidence hit once on a CI runner.
    auto count_poison = [&](const path_t& file, size_t bytes) {
        constexpr size_t kMinRun = 8;
        std::vector<uint8_t> raw(bytes, 0);
        auto handle = open_file(fs, file, file_flags::READ);
        handle->read(static_cast<void*>(raw.data()), bytes, 0);
        size_t total = 0;
        size_t run = 0;
        for (uint8_t b : raw) {
            if (b == kPoison) {
                ++run;
                continue;
            }
            if (run >= kMinRun) {
                total += run;
            }
            run = 0;
        }
        if (run >= kMinRun) {
            total += run;
        }
        return total;
    };

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        uint64_t val;
        std::memcpy(&val, data.data, sizeof(val));
        return block_t::index_t(val);
    };

    INFO("leaf header");
    {
        poison_the_pool(kLeafHeaderSize);

        auto fname = testing_directory;
        fname /= "leaf_header_file";
        segment_tree_t tree(&resource,
                            key_getter,
                            open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
        std::vector<dummy_alloc> items;
        for (uint64_t i = 0; i < 4; i++) {
            dummy_alloc dummy;
            dummy.size = DEFAULT_BLOCK_SIZE / 32;
            dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
            std::memset(dummy.buffer, 0, dummy.size);
            write_unaligned<uint64_t>(dummy.buffer, i);
            items.push_back(dummy);
            REQUIRE(tree.append(dummy.buffer, dummy.size));
        }
        REQUIRE(tree.flush());

        const auto leaked = count_poison(fname, kLeafHeaderSize);
        INFO("bytes of recognisable heap poison found in the leaf header on disk: " << leaked);
        CHECK(leaked == 0);

        std::vector<uint8_t> tail(kLeafHeaderSize / 4, kPoison);
        auto handle = open_file(fs, fname, file_flags::READ);
        handle->read(static_cast<void*>(tail.data()), tail.size(), kLeafHeaderSize - tail.size());
        CHECK(std::all_of(tail.begin(), tail.end(), [](uint8_t b) { return b == 0; }));

        for (auto& dummy : items) {
            resource.deallocate(dummy.buffer, dummy.size);
        }
    }
}

// Regression: clean_load()/lazy_load() replaced the whole leaf without clearing dirty_, so every restart reflushed all leaves.
TEST_CASE("core::b_plus_tree::loading_a_leaf_leaves_nothing_to_flush") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_load_clears_dirty");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        uint64_t val;
        std::memcpy(&val, data.data, sizeof(val));
        return block_t::index_t(val);
    };

    auto fname = testing_directory;
    fname /= "load_clears_dirty_file";

    {
        segment_tree_t tree(&resource,
                            key_getter,
                            open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
        std::vector<dummy_alloc> items;
        for (uint64_t i = 0; i < 200; i++) {
            dummy_alloc dummy;
            dummy.size = DEFAULT_BLOCK_SIZE / 32;
            dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
            std::memset(dummy.buffer, 0, dummy.size);
            write_unaligned<uint64_t>(dummy.buffer, i);
            items.push_back(dummy);
            REQUIRE(tree.append(dummy.buffer, dummy.size));
        }
        REQUIRE(tree.flush());

        for (auto& dummy : items) {
            resource.deallocate(dummy.buffer, dummy.size);
        }
    }

    {
        segment_tree_t reopened(&resource, key_getter, open_file(fs, fname, file_flags::READ | file_flags::WRITE));
        reopened.clean_load();
        core::b_plus_tree::reset_leaf_flushes();
        REQUIRE(reopened.flush());
        const auto after_clean_load = core::b_plus_tree::leaf_flushes();
        INFO("leaf flushes caused by the first flush after clean_load() on a reopened leaf: " << after_clean_load);
        CHECK(after_clean_load == 0);
    }

    {
        segment_tree_t reopened(&resource, key_getter, open_file(fs, fname, file_flags::READ | file_flags::WRITE));
        reopened.lazy_load();
        core::b_plus_tree::reset_leaf_flushes();
        REQUIRE(reopened.flush());
        const auto after_lazy_load = core::b_plus_tree::leaf_flushes();
        INFO("leaf flushes caused by the first flush after lazy_load() on a reopened leaf: " << after_lazy_load);
        CHECK(after_lazy_load == 0);

        dummy_alloc extra;
        extra.size = DEFAULT_BLOCK_SIZE / 32;
        extra.buffer = static_cast<data_ptr_t>(resource.allocate(extra.size));
        std::memset(extra.buffer, 0, extra.size);
        write_unaligned<uint64_t>(extra.buffer, uint64_t{9999});
        REQUIRE(reopened.append(extra.buffer, extra.size));
        core::b_plus_tree::reset_leaf_flushes();
        REQUIRE(reopened.flush());
        REQUIRE(core::b_plus_tree::leaf_flushes() == 1);

        resource.deallocate(extra.buffer, extra.size);
    }
}

// Regression: flush() threw away write()/sync() results and cleared dirty regardless, reporting a failed write as success.
TEST_CASE("core::b_plus_tree::flush_reports_io_failure_and_stays_dirty") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_io_failure");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        uint64_t val;
        std::memcpy(&val, data.data, sizeof(val));
        return block_t::index_t(val);
    };

    auto fname = testing_directory;
    fname /= "io_failure_file";
    { auto create = open_file(fs, fname, file_flags::WRITE | file_flags::FILE_CREATE); }

    segment_tree_t tree(&resource, key_getter, open_file(fs, fname, file_flags::READ));
    std::vector<dummy_alloc> items;
    for (uint64_t i = 0; i < 8; i++) {
        dummy_alloc dummy;
        dummy.size = DEFAULT_BLOCK_SIZE / 32;
        dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
        std::memset(dummy.buffer, 0, dummy.size);
        write_unaligned<uint64_t>(dummy.buffer, i);
        items.push_back(dummy);
        REQUIRE(tree.append(dummy.buffer, dummy.size));
    }

    INFO("a flush that could not write must say so");
    CHECK_FALSE(tree.flush());

    INFO("and the leaf must still be dirty, so a retry actually retries");
    CHECK_FALSE(tree.flush());

    for (auto& dummy : items) {
        resource.deallocate(dummy.buffer, dummy.size);
    }
}

// Regression: flush() returned early with no leaves left, and nothing unlinks a leaf file, so load() rebuilt the whole pre-delete tree.
TEST_CASE("core::b_plus_tree::flush_persists_an_emptied_tree") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("btree_emptied");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        uint64_t val;
        std::memcpy(&val, data.data, sizeof(val));
        return block_t::index_t(val);
    };

    constexpr uint64_t kItems = 500;

    {
        btree_t tree(&resource, fs, testing_directory, key_getter);
        std::vector<dummy_alloc> items;
        for (uint64_t i = 0; i < kItems; i++) {
            dummy_alloc dummy;
            dummy.size = DEFAULT_BLOCK_SIZE / 32;
            dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
            std::memset(dummy.buffer, 0, dummy.size);
            write_unaligned<uint64_t>(dummy.buffer, i);
            items.push_back(dummy);
            REQUIRE(tree.append(dummy.buffer, dummy.size));
        }
        REQUIRE(tree.flush());

        for (uint64_t i = 0; i < kItems; i++) {
            REQUIRE(tree.remove_index(btree_t::index_t(i)));
        }
        REQUIRE(tree.size() == 0);
        REQUIRE(tree.flush());

        for (auto& dummy : items) {
            resource.deallocate(dummy.buffer, dummy.size);
        }
    }

    {
        btree_t reopened(&resource, fs, testing_directory, key_getter);
        reopened.load();
        INFO("items the emptied tree brought back from disk: " << reopened.size());
        CHECK(reopened.size() == 0);
        CHECK_FALSE(reopened.contains_index(btree_t::index_t(uint64_t{0})));
        CHECK_FALSE(reopened.contains_index(btree_t::index_t(kItems / 2)));
    }
}

// Regression: the checksum only ever ran inside an assert, so release builds (-DNDEBUG) never ran it.
TEST_CASE("core::b_plus_tree::a_flipped_bit_in_a_block_is_refused_not_served") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_bitflip");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };

    constexpr uint32_t item_size = 64;
    constexpr uint64_t items = 8;
    constexpr uint64_t marker = 0xA5A5A5A5A5A5A5A5ull;
    auto fname = testing_directory;
    fname /= "bitflip_leaf";

    {
        segment_tree_t tree(&resource,
                            key_getter,
                            open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
        auto* buffer = static_cast<data_ptr_t>(resource.allocate(item_size));
        for (uint64_t i = 0; i < items; i++) {
            std::memset(buffer, 0, item_size);
            write_unaligned<uint64_t>(buffer, i);
            write_unaligned<uint64_t>(buffer + 8, marker);
            REQUIRE(tree.append(buffer, item_size));
        }
        resource.deallocate(buffer, item_size);
        REQUIRE(tree.flush());
    }

    const size_t flipped_at = flip_a_bit_in(fs, fname, marker);
    INFO("flipped one bit at file offset " << flipped_at);
    REQUIRE(flipped_at != 0);

    const auto probe = segment_tree_t::index_t(uint64_t{0});

    INFO("clean_load(): the site that read the block and then asserted on its checksum");
    {
        segment_tree_t reopened(&resource, key_getter, open_file(fs, fname, file_flags::READ | file_flags::WRITE));
        reopened.clean_load();
        CHECK(reopened.load_failure() == load_failure_t::data_corruption);
        CHECK(reopened.poisoned());
        const size_t count = reopened.item_count(probe);
        CHECK(count == 0);
        for (size_t i = 0; i < count; i++) {
            auto item = reopened.get_item(probe, i);
            REQUIRE(item.data != nullptr);
            CHECK(read_unaligned<uint64_t>(item.data + 8) == marker);
        }
        CHECK_FALSE(reopened.flush());
    }

    INFO("lazy_load() + the on-demand load: the second site, with the same assert");
    {
        segment_tree_t reopened(&resource, key_getter, open_file(fs, fname, file_flags::READ | file_flags::WRITE));
        reopened.lazy_load();
        CHECK(reopened.load_failure() == load_failure_t::none);
        const size_t count = reopened.item_count(probe);
        CHECK(count == 0);
        for (size_t i = 0; i < count; i++) {
            auto item = reopened.get_item(probe, i);
            REQUIRE(item.data != nullptr);
            CHECK(read_unaligned<uint64_t>(item.data + 8) == marker);
        }
        CHECK(reopened.load_failure() == load_failure_t::data_corruption);
    }

    const auto bytes = slurp(fs, fname);
    size_t surviving_markers = 0;
    for (size_t off = segment_tree_t::header_size; off + sizeof(marker) <= bytes.size(); off++) {
        surviving_markers += read_unaligned<uint64_t>(bytes.data() + off) == marker ? 1u : 0u;
    }
    INFO("markers still recognisable in the leaf file");
    CHECK(surviving_markers >= items - 1);

    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
}

// Regression: all four load sites dropped file_->read()'s result, so an unread block was "restored" as empty and later reflushed as such.
TEST_CASE("core::b_plus_tree::a_block_that_could_not_be_read_is_never_written_back") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_refused_read");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };
    constexpr uint32_t item_size = 64;
    constexpr uint64_t items = 8;
    auto fname = testing_directory;
    fname /= "rotten_leaf";

    io_faults_t faults;
    {
        auto inner = open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE);
        segment_tree_t tree(&resource, key_getter, std::make_unique<faulty_leaf_file_t>(std::move(inner), faults));
        auto* buffer = static_cast<data_ptr_t>(resource.allocate(item_size));
        for (uint64_t i = 0; i < items; i++) {
            std::memset(buffer, 0, item_size);
            write_unaligned<uint64_t>(buffer, i);
            REQUIRE(tree.append(buffer, item_size));
        }
        resource.deallocate(buffer, item_size);
        REQUIRE(tree.flush());
    }

    {
        faults.refuse_block_read_number = 1;
        faults.refuse_that_block_forever = true;
        auto inner = open_file(fs, fname, file_flags::READ | file_flags::WRITE);
        segment_tree_t reopened(&resource, key_getter, std::make_unique<faulty_leaf_file_t>(std::move(inner), faults));
        reopened.clean_load();
        CHECK(faults.reads_refused == 1);
        CHECK(reopened.load_failure() == load_failure_t::io_error);

        auto* buffer = static_cast<data_ptr_t>(resource.allocate(item_size));
        std::memset(buffer, 0, item_size);
        write_unaligned<uint64_t>(buffer, uint64_t{3});
        [[maybe_unused]] const bool appended = reopened.append(buffer, item_size);
        resource.deallocate(buffer, item_size);

        INFO("a leaf holding a block it could not read must not write anything");
        CHECK_FALSE(reopened.flush());
    }

    {
        segment_tree_t healthy(&resource, key_getter, open_file(fs, fname, file_flags::READ | file_flags::WRITE));
        healthy.clean_load();
        CHECK(healthy.load_failure() == load_failure_t::none);
        for (uint64_t i = 0; i < items; i++) {
            INFO("key " << i);
            CHECK(healthy.contains_index(segment_tree_t::index_t(i)));
        }
    }

    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
}

// A string-keyed metadata entry's min/max index is a POINTER, so re-deriving it means re-reading the block.
TEST_CASE("core::b_plus_tree::a_string_keyed_leaf_that_will_not_load_gives_up_whole") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_string_bitflip");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(std::string_view(data.data, data.size));
    };
    constexpr size_t test_count = 200;
    constexpr size_t test_length = 255;
    std::vector<std::string> test_data;
    test_data.reserve(test_count);
    for (size_t i = 0; i < test_count; i++) {
        test_data.emplace_back(gen_random(test_length, i + 1));
    }

    auto fname = testing_directory;
    fname /= "string_leaf";
    {
        segment_tree_t tree(&resource,
                            key_getter,
                            open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
        for (auto& key : test_data) {
            REQUIRE(tree.append(static_cast<data_ptr_t>(key.data()), static_cast<uint32_t>(key.size())));
        }
        REQUIRE(tree.flush());
    }

    {
        auto handle = open_file(fs, fname, file_flags::READ | file_flags::WRITE);
        REQUIRE(handle != nullptr);
        const size_t at = segment_tree_t::header_size + block_t::header_size + 3;
        char byte = 0;
        REQUIRE(handle->read(&byte, 1, at));
        byte = static_cast<char>(byte ^ 0x01);
        REQUIRE(handle->write(&byte, 1, at));
        REQUIRE(handle->sync());
    }

    for (int lazy = 0; lazy < 2; lazy++) {
        INFO("load mode (0 = clean_load, 1 = lazy_load): " << lazy);
        segment_tree_t reopened(&resource, key_getter, open_file(fs, fname, file_flags::READ | file_flags::WRITE));
        if (lazy) {
            reopened.lazy_load();
        } else {
            reopened.clean_load();
        }
        CHECK(reopened.load_failure() == load_failure_t::data_corruption);
        CHECK(reopened.poisoned());
        CHECK(reopened.count() == 0);
        CHECK(reopened.blocks_count() == 0);
        for (auto& key : test_data) {
            CHECK_FALSE(reopened.contains_index(
                key_getter({static_cast<data_ptr_t>(key.data()), static_cast<uint32_t>(key.size())})));
        }
        CHECK_FALSE(reopened.flush());
    }

    const auto bytes = slurp(fs, fname);
    size_t found = 0;
    for (size_t i = 1; i < test_count; i++) {
        const bool present =
            std::search(bytes.begin(), bytes.end(), test_data[i].begin(), test_data[i].end()) != bytes.end();
        found += present ? 1u : 0u;
    }
    INFO("keys still recognisable inside the leaf file");
    CHECK(found == test_count - 1);

    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
}

TEST_CASE("core::b_plus_tree::a_failed_eviction_write_does_not_drop_the_block") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_eviction");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };
    constexpr uint32_t item_size = DEFAULT_BLOCK_SIZE / 32;
    constexpr uint64_t items = 400;
    auto fname = testing_directory;
    fname /= "evicting_leaf";

    io_faults_t faults;
    faults.refuse_block_writes = true;
    uint64_t accepted = 0;
    {
        core::pmr::budget_resource_t budget(&upstream, segment_tree_t::header_size + 6 * DEFAULT_BLOCK_SIZE);
        auto inner = open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE);
        segment_tree_t tree(&budget, key_getter, std::make_unique<faulty_leaf_file_t>(std::move(inner), faults));

        auto* buffer = static_cast<data_ptr_t>(resource.allocate(item_size));
        for (uint64_t i = 0; i < items; i++) {
            std::memset(buffer, 0, item_size);
            write_unaligned<uint64_t>(buffer, i);
            if (!tree.append(buffer, item_size)) {
                break;
            }
            accepted = i + 1;
        }
        resource.deallocate(buffer, item_size);
        INFO("eviction writes the file refused");
        CHECK(faults.writes_refused > 0);
        CHECK(tree.load_failure() == load_failure_t::io_error);

        faults.refuse_block_writes = false;
        REQUIRE(tree.flush());
    }
    REQUIRE(accepted > 0);

    {
        segment_tree_t reopened(&resource, key_getter, open_file(fs, fname, file_flags::READ | file_flags::WRITE));
        reopened.lazy_load();
        size_t missing = 0;
        for (uint64_t i = 0; i < accepted; i++) {
            missing += reopened.contains_index(segment_tree_t::index_t(i)) ? 0u : 1u;
        }
        INFO("accepted keys that did not survive the restart, out of " << accepted);
        CHECK(missing == 0);
    }

    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
}

// A budget refusal on the load path is a value: the append answers false, the channel says out_of_memory.
TEST_CASE("core::b_plus_tree::an_allocation_refusal_comes_back_as_a_value") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_no_room");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };
    auto fname = testing_directory;
    fname /= "cramped_leaf";

    core::pmr::budget_resource_t budget(&upstream, segment_tree_t::header_size + 4096);
    segment_tree_t tree(&budget,
                        key_getter,
                        open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));

    constexpr uint32_t item_size = 64;
    auto* buffer = static_cast<data_ptr_t>(resource.allocate(item_size));
    std::memset(buffer, 0, item_size);
    INFO("the append must come back false rather than leaving through an exception");
    CHECK_FALSE(tree.append(buffer, item_size));
    CHECK(tree.load_failure() == load_failure_t::out_of_memory);
    CHECK(tree.count() == 0);
    CHECK(tree.unique_indices_count() == 0);
    resource.deallocate(buffer, item_size);

    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
}

// Loud, not fatal: the corruption is reported, never a hard failure.
TEST_CASE("core::b_plus_tree::a_corrupt_leaf_still_opens_answers_and_drops") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("btree_corrupt_leaf");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };
    constexpr uint32_t item_size = 64;
    constexpr uint64_t items = 400;
    constexpr uint64_t marker = 0xC3C3C3C3C3C3C3C3ull;

    {
        btree_t tree(&resource, fs, testing_directory, key_getter, 8);
        auto* buffer = static_cast<data_ptr_t>(resource.allocate(item_size));
        for (uint64_t i = 0; i < items; i++) {
            std::memset(buffer, 0, item_size);
            write_unaligned<uint64_t>(buffer, i);
            write_unaligned<uint64_t>(buffer + 8, marker);
            REQUIRE(tree.append(buffer, item_size));
        }
        resource.deallocate(buffer, item_size);
        REQUIRE(tree.flush());
    }

    path_t victim;
    for (const auto& entry : std::filesystem::directory_iterator(testing_directory)) {
        if (entry.path().filename().string().rfind("segmented_block", 0) == 0) {
            victim = entry.path();
            break;
        }
    }
    REQUIRE_FALSE(victim.empty());
    const size_t flipped_at = flip_a_bit_in(fs, victim, marker);
    INFO("poisoned " << victim.string() << " at offset " << flipped_at);
    REQUIRE(flipped_at != 0);

    size_t answered = 0;
    {
        btree_t reopened(&resource, fs, testing_directory, key_getter, 8);
        reopened.load();

        for (uint64_t i = 0; i < items; i++) {
            if (reopened.contains_index(btree_t::index_t(i))) {
                answered++;
                auto item = reopened.get_item(btree_t::index_t(i), 0);
                REQUIRE(item.data != nullptr);
                CHECK(read_unaligned<uint64_t>(item.data + 8) == marker);
            }
        }
        INFO("keys answered out of the healthy leaves, of " << items);
        CHECK(answered > 0);
        CHECK(answered < items);
        CHECK(reopened.load_failure() == load_failure_t::data_corruption);
        INFO("a tree holding a poisoned leaf must not write it");
        CHECK_FALSE(reopened.flush());
        CHECK(reopened.take_load_failure() == load_failure_t::data_corruption);
        CHECK(reopened.load_failure() == load_failure_t::none);
    }

    {
        const auto bytes = slurp(fs, victim);
        size_t surviving_markers = 0;
        for (size_t off = segment_tree_t::header_size; off + sizeof(marker) <= bytes.size(); off++) {
            surviving_markers += read_unaligned<uint64_t>(bytes.data() + off) == marker ? 1u : 0u;
        }
        INFO("markers still recognisable in the poisoned leaf file");
        CHECK(surviving_markers > 0);
    }

    CHECK(remove_directory(fs, testing_directory));
    CHECK_FALSE(directory_exists(fs, testing_directory));
}

// A leaf's block metadata holds max_segments (8191) entries; insert_segment_ and clean_load()/lazy_load() can walk past that unguarded.
TEST_CASE("core::b_plus_tree::the_block_metadata_array_is_guarded_on_both_sides") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_metadata_capacity");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };
    constexpr uint32_t item_size = DEFAULT_BLOCK_SIZE / 4 * 3;

    INFO("the insert side: the guard refuses instead of moving metadata_end_ past the region");
    {
        auto fname = testing_directory;
        fname /= "capped_leaf";
        segment_tree_t tree(&resource,
                            key_getter,
                            open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
        const scoped_max_segments_t capped(2);
        auto* buffer = static_cast<data_ptr_t>(resource.allocate(item_size));
        std::memset(buffer, 0, item_size);
        write_unaligned<uint64_t>(buffer, uint64_t{0});
        CHECK(tree.append(buffer, item_size));
        write_unaligned<uint64_t>(buffer, uint64_t{1});
        CHECK(tree.append(buffer, item_size));
        REQUIRE(tree.blocks_count() == 2);
        write_unaligned<uint64_t>(buffer, uint64_t{2});
        CHECK_FALSE(tree.append(buffer, item_size));
        resource.deallocate(buffer, item_size);

        CHECK(tree.blocks_count() == 2);
        CHECK(tree.load_failure() == load_failure_t::capacity_exceeded);
        CHECK(tree.poisoned());
        INFO("and a leaf that had to refuse must not write the half-built state it is left in");
        CHECK_FALSE(tree.flush());
    }

    INFO("the read side, at the real constant: a segment count poked into a leaf header");
    {
        auto fname = testing_directory;
        fname /= "poked_leaf";
        constexpr uint32_t small_item = 64;
        {
            segment_tree_t tree(&resource,
                                key_getter,
                                open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
            auto* buffer = static_cast<data_ptr_t>(resource.allocate(small_item));
            for (uint64_t i = 0; i < 8; i++) {
                std::memset(buffer, 0, small_item);
                write_unaligned<uint64_t>(buffer, i);
                REQUIRE(tree.append(buffer, small_item));
            }
            resource.deallocate(buffer, small_item);
            REQUIRE(tree.flush());
        }
        {
            auto handle = open_file(fs, fname, file_flags::READ | file_flags::WRITE);
            REQUIRE(handle != nullptr);
            size_t segments_count = segment_tree_t::max_segments + 1;
            REQUIRE(handle->write(static_cast<void*>(&segments_count), sizeof(segments_count), 0));
            REQUIRE(handle->sync());
        }
        for (int lazy = 0; lazy < 2; lazy++) {
            INFO("load mode (0 = clean_load, 1 = lazy_load): " << lazy);
            segment_tree_t reopened(&resource, key_getter, open_file(fs, fname, file_flags::READ | file_flags::WRITE));
            if (lazy) {
                reopened.lazy_load();
            } else {
                reopened.clean_load();
            }
            CHECK(reopened.load_failure() == load_failure_t::data_corruption);
            CHECK(reopened.blocks_count() == 0);
            CHECK(reopened.count() == 0);
            CHECK_FALSE(reopened.contains_index(segment_tree_t::index_t(uint64_t{0})));
            CHECK_FALSE(reopened.flush());
        }
    }

    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
}

// METADATA_SIZE holds two counters and one uint64 id per leaf (32766 of them); unguarded, flush()/load() can walk past that buffer.
TEST_CASE("core::b_plus_tree::the_leaf_ceiling_is_guarded_on_both_sides") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("btree_leaf_ceiling");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };
    constexpr uint32_t item_size = DEFAULT_BLOCK_SIZE / 32;
    constexpr uint64_t items = 60;

    CHECK(MAX_LEAF_NODES == (METADATA_SIZE - 2 * sizeof(size_t)) / sizeof(uint64_t));

    btree_t tree(&resource, fs, testing_directory, key_getter, 4);
    auto* buffer = static_cast<data_ptr_t>(resource.allocate(item_size));
    for (uint64_t i = 0; i < items; i++) {
        std::memset(buffer, 0, item_size);
        write_unaligned<uint64_t>(buffer, i);
        REQUIRE(tree.append(buffer, item_size));
    }
    resource.deallocate(buffer, item_size);

    INFO("under the real ceiling this tree is nowhere near it");
    dev_set_max_leaf_nodes(0);
    CHECK(max_leaf_nodes() == MAX_LEAF_NODES);
    REQUIRE(tree.flush());
    const size_t leaves_at_last_good_flush = [&] {
        auto handle = open_file(fs, testing_directory / path_t("metadata"), file_flags::READ);
        REQUIRE(handle != nullptr);
        size_t counters[2];
        REQUIRE(handle->read(static_cast<void*>(counters), sizeof(counters), 0));
        return counters[1];
    }();

    INFO("with the ceiling lowered under the tree, the guard has to fire");
    {
        const scoped_max_leaf_nodes_t capped(3);
        CHECK_FALSE(tree.flush());
        auto handle = open_file(fs, testing_directory / path_t("metadata"), file_flags::READ);
        REQUIRE(handle != nullptr);
        size_t counters[2];
        REQUIRE(handle->read(static_cast<void*>(counters), sizeof(counters), 0));
        INFO("the refused flush must leave the last-good metadata untouched");
        CHECK(counters[1] == leaves_at_last_good_flush);
    }
    REQUIRE(tree.flush());

    const size_t real_leaves = [&] {
        auto handle = open_file(fs, testing_directory / path_t("metadata"), file_flags::READ);
        size_t counters[2];
        REQUIRE(handle->read(static_cast<void*>(counters), sizeof(counters), 0));
        return counters[1];
    }();
    REQUIRE(real_leaves > 1);

    for (const size_t poked : {MAX_LEAF_NODES + 1, size_t{1} << 45}) {
        {
            auto handle = open_file(fs, testing_directory / path_t("metadata"), file_flags::READ | file_flags::WRITE);
            REQUIRE(handle != nullptr);
            size_t counters[2];
            REQUIRE(handle->read(static_cast<void*>(counters), sizeof(counters), 0));
            counters[1] = poked;
            REQUIRE(handle->write(static_cast<void*>(counters), sizeof(counters), 0));
            REQUIRE(handle->sync());
        }
        INFO("leaf count poked to " << poked);
        btree_t reopened(&resource, fs, testing_directory, key_getter, 4);
        reopened.load();
        CHECK(reopened.load_failure() == load_failure_t::data_corruption);
        CHECK(reopened.size() == 0);
    }

    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
}

// poison_segment_()'s stand-in is an empty block, but split() treats every block it walks as real: an empty block's
// prev_index/max_index compare equal, underflowing `count` to SIZE_MAX (a heap-buffer-overflow READ under -DNDEBUG).
TEST_CASE("core::b_plus_tree::split_does_not_carve_up_a_block_it_could_not_read") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_split_poisoned");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };

    constexpr uint64_t kItems = 200;
    const uint32_t item_size = DEFAULT_BLOCK_SIZE / 32;
    auto left_name = testing_directory;
    left_name /= "poisoned_left";
    auto right_name = testing_directory;
    right_name /= "poisoned_right";

    auto* buffer = static_cast<data_ptr_t>(resource.allocate(item_size));
    {
        segment_tree_t tree(&resource,
                            key_getter,
                            open_file(fs, left_name, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
        for (uint64_t i = 0; i < kItems; i++) {
            std::memset(buffer, 0, item_size);
            write_unaligned<uint64_t>(buffer, i);
            REQUIRE(tree.append(buffer, item_size));
        }
        REQUIRE(tree.blocks_count() > 1);
        REQUIRE(tree.flush());
    }

    io_faults_t faults;
    faults.refuse_block_reads = true;
    auto inner = open_file(fs, left_name, file_flags::READ | file_flags::WRITE);
    segment_tree_t tree(&resource, key_getter, std::make_unique<faulty_leaf_file_t>(std::move(inner), faults));
    tree.clean_load();
    REQUIRE(tree.poisoned());
    REQUIRE(tree.load_failure() == load_failure_t::io_error);
    const size_t blocks_before = tree.blocks_count();
    const size_t uniques_before = tree.unique_indices_count();
    REQUIRE(blocks_before > 1);

    auto other = tree.split(open_file(fs, right_name, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
    REQUIRE(other != nullptr);

    INFO("nothing may be carved out of a block whose bytes never arrived");
    CHECK(other->blocks_count() == 0);
    CHECK(tree.blocks_count() == blocks_before);
    CHECK(tree.unique_indices_count() == uniques_before);
    CHECK(other->unique_indices_count() == 0);
    CHECK(other->count() == 0);
    INFO("a leaf holding a block it could not read must not write anything");
    CHECK_FALSE(tree.flush());

    {
        segment_tree_t healthy(&resource, key_getter, open_file(fs, left_name, file_flags::READ | file_flags::WRITE));
        healthy.clean_load();
        CHECK(healthy.load_failure() == load_failure_t::none);
        size_t found = 0;
        for (uint64_t i = 0; i < kItems; i++) {
            found += healthy.contains_index(segment_tree_t::index_t(i)) ? 1u : 0u;
        }
        INFO("keys recoverable from the leaf file after the refused split");
        CHECK(found == kItems);
    }

    resource.deallocate(buffer, item_size);
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
}

TEST_CASE("core::b_plus_tree::an_unreadable_block_is_never_carried_into_another_leaf") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_stand_in_travels");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };

    constexpr uint64_t kItems = 200;
    const uint32_t item_size = DEFAULT_BLOCK_SIZE / 32;
    auto left_name = testing_directory;
    left_name /= "donor_leaf";
    auto right_name = testing_directory;
    right_name /= "receiver_leaf";

    size_t blocks_total = 0;
    auto* buffer = static_cast<data_ptr_t>(resource.allocate(item_size));
    {
        segment_tree_t tree(&resource,
                            key_getter,
                            open_file(fs, left_name, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
        for (uint64_t i = 0; i < kItems; i++) {
            std::memset(buffer, 0, item_size);
            write_unaligned<uint64_t>(buffer, i);
            REQUIRE(tree.append(buffer, item_size));
        }
        blocks_total = tree.blocks_count();
        REQUIRE(blocks_total > 2);
        REQUIRE(tree.flush());
    }

    io_faults_t faults;
    faults.refuse_block_read_number = blocks_total - 1;
    faults.refuse_that_block_forever = true;
    auto inner = open_file(fs, left_name, file_flags::READ | file_flags::WRITE);
    segment_tree_t tree(&resource, key_getter, std::make_unique<faulty_leaf_file_t>(std::move(inner), faults));
    tree.clean_load();
    REQUIRE(faults.reads_refused >= 1);
    REQUIRE(tree.poisoned());
    REQUIRE(tree.load_failure() == load_failure_t::io_error);

    auto other = tree.split(open_file(fs, right_name, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
    REQUIRE(other != nullptr);

    INFO("the split half received " << other->blocks_count() << " of the donor's " << blocks_total << " blocks");
    CHECK(other->blocks_count() == 1);
    CHECK(tree.blocks_count() == blocks_total - 1);
    for (auto block = other->begin(); block != other->end(); block++) {
        INFO("an empty block in a leaf that WILL flush is the stand-in, on its way over the rows");
        CHECK(block->count() != 0);
    }

    REQUIRE(other->flush());
    {
        segment_tree_t reopened(&resource, key_getter, open_file(fs, right_name, file_flags::READ | file_flags::WRITE));
        reopened.clean_load();
        INFO("the leaf that took blocks from a poisoned leaf reopened without a word");
        CHECK(reopened.load_failure() == load_failure_t::none);
        size_t stored = 0;
        for (auto block = reopened.begin(); block != reopened.end(); block++) {
            CHECK(block->count() != 0);
            stored += block->count();
        }
        CHECK(stored == other->count());
    }

    INFO("the donor still holds a block it could not read, so it still writes nothing");
    CHECK_FALSE(tree.flush());

    resource.deallocate(buffer, item_size);
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
}

// split_uniques() is called INSIDE insert_segment_()'s argument list — a refusal there destroys the temporary node.
TEST_CASE("core::b_plus_tree::a_refused_move_does_not_destroy_the_items_it_took_out") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_refused_move");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };
    auto collect = [](segment_tree_t& tree) {
        std::vector<uint64_t> out;
        for (auto block = tree.begin(); block != tree.end(); block++) {
            for (auto item = block->begin(); item != block->end(); item++) {
                out.push_back((*item).index.value<components::types::physical_type::UINT64>());
            }
        }
        std::sort(out.begin(), out.end());
        return out;
    };

    const uint32_t item_size = DEFAULT_BLOCK_SIZE / 128;
    auto* buffer = static_cast<data_ptr_t>(resource.allocate(item_size));
    auto fill = [&](segment_tree_t& tree, uint64_t from, uint64_t to) {
        for (uint64_t i = from; i < to; i++) {
            std::memset(buffer, 0, item_size);
            write_unaligned<uint64_t>(buffer, i);
            REQUIRE(tree.append(buffer, item_size));
        }
    };

    INFO("split()");
    {
        auto left_name = testing_directory;
        left_name /= "split_donor";
        auto right_name = testing_directory;
        right_name /= "split_receiver";
        segment_tree_t tree(&resource,
                            key_getter,
                            open_file(fs, left_name, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
        fill(tree, 0, 100);
        for (uint64_t n = 0; tree.blocks_count() < 2; n++) {
            std::memset(buffer, 0, item_size);
            write_unaligned<uint64_t>(buffer, uint64_t{1000});
            write_unaligned<uint64_t>(buffer + 8, n);
            REQUIRE(tree.append(buffer, item_size));
            REQUIRE(n < 1000);
        }
        REQUIRE(tree.blocks_count() == 2);
        const auto before = collect(tree);

        scoped_max_segments_t no_room(1);
        auto other =
            tree.split(open_file(fs, right_name, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
        REQUIRE(other != nullptr);

        std::vector<uint64_t> all = collect(tree);
        const auto moved = collect(*other);
        all.insert(all.end(), moved.begin(), moved.end());
        std::sort(all.begin(), all.end());
        INFO("items held by the pair after a refused split: " << all.size() << ", before: " << before.size());
        CHECK(all == before);
    }

    INFO("balance_with()");
    {
        auto small_name = testing_directory;
        small_name /= "balance_receiver";
        auto big_name = testing_directory;
        big_name /= "balance_donor";
        segment_tree_t small(&resource,
                             key_getter,
                             open_file(fs, small_name, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
        auto big = std::make_unique<segment_tree_t>(
            &resource,
            key_getter,
            open_file(fs, big_name, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
        fill(small, 0, 20);
        fill(*big, 100, 160);
        REQUIRE(small.blocks_count() == 1);
        REQUIRE(big->blocks_count() == 1);
        REQUIRE(small.unique_indices_count() < big->unique_indices_count());
        const auto before = collect(*big);

        scoped_max_segments_t no_room(1);
        small.balance_with(big);

        std::vector<uint64_t> all = collect(*big);
        const auto moved = collect(small);
        for (auto key : moved) {
            if (key >= 100) {
                all.push_back(key);
            }
        }
        std::sort(all.begin(), all.end());
        INFO("items held by the pair after a refused balance: " << all.size() << ", before: " << before.size());
        CHECK(all == before);
    }

    resource.deallocate(buffer, item_size);
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
}

namespace {
    struct refused_split_fixture_t {
        explicit refused_split_fixture_t(const char* name)
            : budget(&upstream, no_limit)
            , testing_directory(scratch_dir(name)) {
            if (directory_exists(fs, testing_directory)) {
                remove_directory(fs, testing_directory);
            }
            create_directory(fs, testing_directory);
        }
        ~refused_split_fixture_t() {
            if (directory_exists(fs, testing_directory)) {
                remove_directory(fs, testing_directory);
            }
        }
        refused_split_fixture_t(const refused_split_fixture_t&) = delete;
        refused_split_fixture_t& operator=(const refused_split_fixture_t&) = delete;

        static block_t::index_t key_getter(const block_t::item_data& data) {
            return block_t::index_t(read_unaligned<uint64_t>(data.data));
        }

        std::unique_ptr<file_handle_t> open(const char* file) {
            auto name = testing_directory;
            name /= file;
            return open_file(fs, name, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE);
        }

        std::unique_ptr<segment_tree_t> make_tree(const char* file) {
            return std::make_unique<segment_tree_t>(&budget, key_getter, open(file));
        }

        static void fill(segment_tree_t& tree, uint64_t from, uint64_t to) {
            std::vector<char> buffer(DEFAULT_BLOCK_SIZE / 128, 0);
            for (uint64_t i = from; i < to; i++) {
                write_unaligned<uint64_t>(buffer.data(), i);
                REQUIRE(tree.append(reinterpret_cast<data_ptr_t>(buffer.data()), static_cast<uint32_t>(buffer.size())));
            }
        }

        static std::vector<uint64_t> collect(const segment_tree_t& first, const segment_tree_t& second) {
            std::vector<uint64_t> out;
            for (const segment_tree_t* tree : {&first, &second}) {
                for (auto block = tree->begin(); block != tree->end(); block++) {
                    for (auto item = block->begin(); item != block->end(); item++) {
                        out.push_back((*item).index.value<components::types::physical_type::UINT64>());
                    }
                }
            }
            std::sort(out.begin(), out.end());
            return out;
        }

        core::pmr::otterbrix_resource upstream;
        core::pmr::budget_resource_t budget;
        local_file_system_t fs;
        path_t testing_directory;
    };
} // namespace

TEST_CASE("core::b_plus_tree::a_split_whose_block_the_budget_refuses_keeps_every_item") {
    refused_split_fixture_t fx("segment_tree_split_refused_block");
    auto tree = fx.make_tree("split_donor");
    refused_split_fixture_t::fill(*tree, 0, 100);
    REQUIRE(tree->blocks_count() == 1);
    const auto count_before = tree->count();

    INFO("room for the new leaf's header, none for the half of the block it would take");
    REQUIRE(fx.budget.set_limit(fx.budget.used() + segment_tree_t::header_size));
    auto other = tree->split(fx.open("split_receiver"));
    REQUIRE(other != nullptr);
    REQUIRE(fx.budget.set_limit(no_limit));

    CHECK(tree->count() + other->count() == count_before);
    std::vector<uint64_t> expected;
    for (uint64_t i = 0; i < 100; i++) {
        expected.push_back(i);
    }
    CHECK(refused_split_fixture_t::collect(*tree, *other) == expected);
    CHECK(tree->load_failure() == load_failure_t::out_of_memory);
}

TEST_CASE("core::b_plus_tree::a_balance_whose_block_the_budget_refuses_keeps_every_item") {
    refused_split_fixture_t fx("segment_tree_balance_refused_block");

    SECTION("the receiver holds the larger keys") {
        auto small = fx.make_tree("balance_receiver_right");
        auto big = fx.make_tree("balance_donor_left");
        refused_split_fixture_t::fill(*small, 200, 220);
        refused_split_fixture_t::fill(*big, 100, 160);
        const auto before = refused_split_fixture_t::collect(*small, *big);

        REQUIRE(fx.budget.set_limit(fx.budget.used()));
        small->balance_with(big);
        REQUIRE(fx.budget.set_limit(no_limit));

        CHECK(small->count() + big->count() == before.size());
        CHECK(refused_split_fixture_t::collect(*small, *big) == before);
        CHECK(small->load_failure() == load_failure_t::out_of_memory);
    }

    SECTION("the receiver holds the smaller keys") {
        auto small = fx.make_tree("balance_receiver_left");
        auto big = fx.make_tree("balance_donor_right");
        refused_split_fixture_t::fill(*small, 0, 20);
        refused_split_fixture_t::fill(*big, 100, 160);
        const auto before = refused_split_fixture_t::collect(*small, *big);

        REQUIRE(fx.budget.set_limit(fx.budget.used()));
        small->balance_with(big);
        REQUIRE(fx.budget.set_limit(no_limit));

        CHECK(small->count() + big->count() == before.size());
        CHECK(refused_split_fixture_t::collect(*small, *big) == before);
        CHECK(small->load_failure() == load_failure_t::out_of_memory);
    }
}

TEST_CASE("core::b_plus_tree::a_metadata_buffer_the_budget_refuses_is_a_value") {
    auto upstream = core::pmr::otterbrix_resource();
    core::pmr::budget_resource_t budget(&upstream, no_limit);
    path_t testing_directory = scratch_dir("btree_metadata_refused");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };
    constexpr uint32_t item_size = 64;
    constexpr uint64_t keys = 30;

    {
        btree_t tree(&budget, fs, testing_directory, key_getter, 12);
        std::vector<char> buffer(item_size, 0);
        for (uint64_t i = 0; i < keys; i++) {
            write_unaligned<uint64_t>(buffer.data(), i);
            REQUIRE(tree.append({reinterpret_cast<data_ptr_t>(buffer.data()), item_size}));
        }
        REQUIRE(tree.flush());
    }

    SECTION("flush of a tree without leaves") {
        btree_t tree(&budget, fs, testing_directory, key_getter, 12);
        REQUIRE(budget.set_limit(budget.used()));
        CHECK_FALSE(tree.flush());
        REQUIRE(budget.set_limit(no_limit));
        CHECK(tree.flush());
    }

    SECTION("flush of a tree with leaves; the second flush proves the tree lock was given back") {
        btree_t tree(&budget, fs, testing_directory, key_getter, 12);
        tree.load();
        REQUIRE(tree.size() == keys);
        REQUIRE(budget.set_limit(budget.used()));
        CHECK_FALSE(tree.flush());
        REQUIRE(budget.set_limit(no_limit));
        CHECK(tree.flush());
    }

    SECTION("load refused at the metadata buffer") {
        btree_t tree(&budget, fs, testing_directory, key_getter, 12);
        REQUIRE(budget.set_limit(budget.used()));
        tree.load();
        REQUIRE(budget.set_limit(no_limit));
        CHECK(tree.load_failure() == load_failure_t::out_of_memory);
        CHECK(tree.size() == 0);

        tree.reset_load_failure();
        tree.load();
        CHECK(tree.load_failure() == load_failure_t::none);
        CHECK(tree.size() == keys);
        CHECK(tree.contains_index(btree_t::index_t(keys - 1)));
    }

    SECTION("a reload refused by its estimate forgets the tree it dropped") {
        btree_t tree(&budget, fs, testing_directory, key_getter, 12);
        tree.load();
        REQUIRE(tree.size() == keys);

        INFO("the dropped tree's headers make room for the metadata buffer, not for the buffer and the headers again");
        REQUIRE(budget.set_limit(budget.used()));
        tree.load();
        CHECK(tree.load_failure() == load_failure_t::out_of_memory);
        CHECK(tree.size() == 0);
        REQUIRE(budget.set_limit(no_limit));
    }

    SECTION("load refused at the leaf array") {
        btree_t tree(&budget, fs, testing_directory, key_getter, 12);
        REQUIRE(budget.set_limit(budget.used() + METADATA_SIZE));
        tree.load();
        REQUIRE(budget.set_limit(no_limit));
        CHECK(tree.load_failure() == load_failure_t::out_of_memory);
        CHECK(tree.size() == 0);

        tree.reset_load_failure();
        tree.load();
        CHECK(tree.load_failure() == load_failure_t::none);
        CHECK(tree.size() == keys);
        CHECK(tree.contains_index(btree_t::index_t(keys - 1)));
    }

    remove_directory(fs, testing_directory);
}

TEST_CASE("core::b_plus_tree::a_tree_whose_load_was_refused") {
    auto upstream = core::pmr::otterbrix_resource();
    core::pmr::budget_resource_t budget(&upstream, no_limit);
    path_t testing_directory = scratch_dir("btree_load_refused_writes");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };
    constexpr uint32_t item_size = 64;
    constexpr uint64_t keys = 30;
    std::vector<char> buffer(item_size, 0);
    auto item_of = [&buffer](uint64_t key) {
        write_unaligned<uint64_t>(buffer.data(), key);
        return btree_t::item_data{reinterpret_cast<data_ptr_t>(buffer.data()), item_size};
    };

    {
        btree_t tree(&budget, fs, testing_directory, key_getter, 12);
        for (uint64_t i = 0; i < keys; i++) {
            REQUIRE(tree.append(item_of(i)));
        }
        REQUIRE(tree.flush());
    }

    {
        btree_t tree(&budget, fs, testing_directory, key_getter, 12);
        REQUIRE(budget.set_limit(budget.used() + METADATA_SIZE));
        tree.load();
        REQUIRE(budget.set_limit(no_limit));
        REQUIRE(tree.load_failure() == load_failure_t::out_of_memory);
        INFO("the refusal holds without the failure channel");
        tree.reset_load_failure();

        CHECK_FALSE(tree.append(item_of(keys + 1)));
        CHECK_FALSE(tree.remove(item_of(0)));
        CHECK_FALSE(tree.remove_index(btree_t::index_t(uint64_t{1})));
        CHECK_FALSE(tree.flush());

        tree.load();
        REQUIRE(tree.load_failure() == load_failure_t::none);
        CHECK(tree.append(item_of(keys + 1)));
        CHECK(tree.flush());
    }

    btree_t reopened(&budget, fs, testing_directory, key_getter, 12);
    reopened.load();
    REQUIRE(reopened.load_failure() == load_failure_t::none);
    CHECK(reopened.size() == keys + 1);
    for (uint64_t i = 0; i < keys; i++) {
        REQUIRE(reopened.contains_index(btree_t::index_t(i)));
    }

    remove_directory(fs, testing_directory);
}

TEST_CASE("core::b_plus_tree::an_append_into_a_leaf_whose_header_is_corrupt") {
    auto upstream = core::pmr::otterbrix_resource();
    core::pmr::budget_resource_t budget(&upstream, no_limit);
    path_t testing_directory = scratch_dir("btree_abandoned_leaf_append");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };
    constexpr uint32_t item_size = 64;
    std::vector<char> buffer(item_size, 0);
    auto item_of = [&buffer](uint64_t key) {
        write_unaligned<uint64_t>(buffer.data(), key);
        return btree_t::item_data{reinterpret_cast<data_ptr_t>(buffer.data()), item_size};
    };

    uint64_t keys = 0;
    SECTION("the root leaf") { keys = 7; }
    SECTION("a leaf under inner nodes") { keys = 30; }

    {
        btree_t tree(&budget, fs, testing_directory, key_getter, 12);
        for (uint64_t i = 0; i < keys; i++) {
            REQUIRE(tree.append(item_of(i)));
        }
        REQUIRE(tree.flush());
    }

    // the segments count: a header whose checksum no longer matches
    constexpr size_t flipped_at = sizeof(size_t);
    std::vector<path_t> leaves;
    for (const auto& entry : std::filesystem::directory_iterator(testing_directory)) {
        if (entry.path().filename().string().rfind("segmented_block", 0) == 0) {
            leaves.push_back(entry.path());
        }
    }
    REQUIRE_FALSE(leaves.empty());
    auto flip = [&fs](const path_t& leaf) {
        const auto bytes = slurp(fs, leaf);
        auto handle = open_file(fs, leaf, core::filesystem::file_flags::READ | core::filesystem::file_flags::WRITE);
        REQUIRE(handle != nullptr);
        char flipped = static_cast<char>(bytes[flipped_at] ^ 0x01);
        REQUIRE(handle->write(&flipped, 1, flipped_at));
        REQUIRE(handle->sync());
    };
    for (const auto& leaf : leaves) {
        flip(leaf);
    }

    {
        btree_t tree(&budget, fs, testing_directory, key_getter, 12);
        tree.load();
        REQUIRE(tree.load_failure() == load_failure_t::data_corruption);
        CHECK_FALSE(tree.append(item_of(keys + 1)));
        CHECK_FALSE(tree.append(item_of(0)));
        CHECK_FALSE(tree.flush());
    }

    for (const auto& leaf : leaves) {
        flip(leaf);
    }
    btree_t restored(&budget, fs, testing_directory, key_getter, 12);
    restored.load();
    REQUIRE(restored.load_failure() == load_failure_t::none);
    CHECK(restored.size() == keys);
    for (uint64_t i = 0; i < keys; i++) {
        REQUIRE(restored.contains_index(btree_t::index_t(i)));
    }

    remove_directory(fs, testing_directory);
}

TEST_CASE("core::b_plus_tree::a_transient_read_failure_does_not_wedge_the_leaf") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_transient_failure");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };

    constexpr uint64_t kItems = 200;
    const uint32_t item_size = DEFAULT_BLOCK_SIZE / 32;
    auto fname = testing_directory;
    fname /= "flaky_leaf";

    auto* buffer = static_cast<data_ptr_t>(resource.allocate(item_size));
    {
        segment_tree_t tree(&resource,
                            key_getter,
                            open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
        for (uint64_t i = 0; i < kItems; i++) {
            std::memset(buffer, 0, item_size);
            write_unaligned<uint64_t>(buffer, i);
            REQUIRE(tree.append(buffer, item_size));
        }
        REQUIRE(tree.blocks_count() > 1);
        REQUIRE(tree.flush());
    }

    io_faults_t faults;
    auto inner = open_file(fs, fname, file_flags::READ | file_flags::WRITE);
    segment_tree_t tree(&resource, key_getter, std::make_unique<faulty_leaf_file_t>(std::move(inner), faults));
    tree.lazy_load();
    REQUIRE(tree.load_failure() == load_failure_t::none);

    faults.refuse_block_read_number = 1;
    CHECK_FALSE(tree.contains_index(segment_tree_t::index_t(uint64_t{0})));
    CHECK(faults.reads_refused == 1);
    CHECK(tree.poisoned());
    CHECK(tree.load_failure() == load_failure_t::io_error);
    CHECK_FALSE(tree.flush());

    faults.refuse_block_read_number = 0;
    tree.reset_load_failure();
    INFO("the block has to be read again rather than answered out of the stand-in");
    CHECK(tree.contains_index(segment_tree_t::index_t(uint64_t{0})));
    CHECK(tree.load_failure() == load_failure_t::none);
    INFO("a leaf that can read every block it holds is writable again");
    CHECK_FALSE(tree.poisoned());

    std::memset(buffer, 0, item_size);
    write_unaligned<uint64_t>(buffer, kItems);
    CHECK(tree.append(buffer, item_size));
    CHECK(tree.flush());
    {
        segment_tree_t reopened(&resource, key_getter, open_file(fs, fname, file_flags::READ | file_flags::WRITE));
        reopened.clean_load();
        CHECK(reopened.load_failure() == load_failure_t::none);
        CHECK(reopened.contains_index(segment_tree_t::index_t(kItems)));
    }

    resource.deallocate(buffer, item_size);
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
}

TEST_CASE("core::b_plus_tree::the_first_item_of_a_fresh_tree_over_budget") {
    auto upstream = core::pmr::otterbrix_resource();
    path_t testing_directory = scratch_dir("btree_first_append_refused");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };

    INFO("room for the new leaf's header, not for its block; an empty tree has nothing to evict");
    core::pmr::budget_resource_t budget(&upstream, segment_tree_t::header_size + 4096);
    btree_t tree(&budget, fs, testing_directory, key_getter, 8);

    constexpr uint32_t item_size = 64;
    std::vector<char> buffer(item_size, 0);
    CHECK_FALSE(tree.append({reinterpret_cast<data_ptr_t>(buffer.data()), item_size}));
    const auto shortfall = tree.take_memory_shortfall();
    CHECK(shortfall.needed > budget.limit());
    CHECK(shortfall.used == 0);
    CHECK(shortfall.reserved == 0);
    CHECK(shortfall.limit == budget.limit());
    CHECK(tree.take_memory_shortfall().needed == 0);
    CHECK(tree.size() == 0);
    CHECK(budget.used() == 0);
    CHECK_FALSE(tree.contains_index(btree_t::index_t(uint64_t{0})));

    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
}

TEST_CASE("core::b_plus_tree::a_refused_append_does_not_count_the_key_it_did_not_store") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_refused_append_count");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };
    auto fname = testing_directory;
    fname /= "counted_leaf";

    const uint32_t item_size = DEFAULT_BLOCK_SIZE / 32;
    auto* buffer = static_cast<data_ptr_t>(resource.allocate(item_size));
    segment_tree_t tree(&resource,
                        key_getter,
                        open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
    for (uint64_t i = 0; i < 200; i += 2) {
        std::memset(buffer, 0, item_size);
        write_unaligned<uint64_t>(buffer, i);
        REQUIRE(tree.append(buffer, item_size));
    }
    REQUIRE(tree.blocks_count() > 1);
    const size_t uniques_before = tree.unique_indices_count();
    const size_t items_before = tree.count();

    scoped_max_segments_t no_room(tree.blocks_count());
    std::memset(buffer, 0, item_size);
    write_unaligned<uint64_t>(buffer, uint64_t{1});
    REQUIRE_FALSE(tree.append(buffer, item_size));

    INFO("a key the leaf refused must not be left in its unique count");
    CHECK(tree.unique_indices_count() == uniques_before);
    CHECK(tree.count() == items_before);
    CHECK_FALSE(tree.contains_index(segment_tree_t::index_t(uint64_t{1})));

    resource.deallocate(buffer, item_size);
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
}

TEST_CASE("core::b_plus_tree::b+tree") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("b+tree_test");

    INFO("initialization");
    {
        local_file_system_t fs = local_file_system_t();
        if (directory_exists(fs, testing_directory)) {
            remove_directory(fs, testing_directory);
        }
        create_directory(fs, testing_directory);
    }

    INFO("b+tree: semirandom");
    {
        local_file_system_t fs = local_file_system_t();
        auto dname = testing_directory;
        dname /= "btree_test";
        constexpr size_t test_size = 500;

        auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
            uint64_t val;
            std::memcpy(&val, data.data, sizeof(val));
            return block_t::index_t(val);
        };

        std::vector<dummy_alloc> test_data;
        test_data.reserve(test_size);
        for (uint64_t i = 0; i < test_size; i += 2) {
            dummy_alloc dummy;
            dummy.size = DEFAULT_BLOCK_SIZE / 32 * ((i % 50) + 1);
            dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
            write_unaligned<uint64_t>(dummy.buffer, i);
            test_data.push_back(dummy);
        }
        for (uint64_t i = 1; i < test_size; i += 2) {
            dummy_alloc dummy;
            dummy.size = DEFAULT_BLOCK_SIZE / 32 * ((i % 50) + 1);
            dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
            write_unaligned<uint64_t>(dummy.buffer, i);
            test_data.push_back(dummy);
        }

        btree_t tree(&resource, fs, dname, key_getter, 12);

        for (uint64_t i = 0; i < test_size; i++) {
            REQUIRE_FALSE(tree.contains_index(btree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer))));
            REQUIRE(tree.append({test_data[i].buffer, test_data[i].size}));
            REQUIRE(tree.unique_indices_count() == i + 1);
            REQUIRE(tree.contains_index(btree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer))));
            auto item = tree.get_item(btree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer)), 0);
            REQUIRE(test_data[i].size == item.size);
            REQUIRE(memcmp(test_data[i].buffer, item.data, item.size) == 0);
        }
        REQUIRE(tree.size() == test_size);

        std::pmr::vector<std::string> scan_result;
        tree.scan_ascending<std::string>(
            btree_t::index_t(uint64_t(0)),
            btree_t::index_t(uint64_t(test_size)),
            test_size * 2,
            &scan_result,
            [](void* buf, uint64_t size) { return std::string(static_cast<char*>(buf), size); });
        REQUIRE(scan_result.size() == test_size);
        for (uint64_t j = 0; j < scan_result.size(); j++) {
            auto index = key_getter(
                {static_cast<data_ptr_t>(scan_result[j].data()), static_cast<uint32_t>(scan_result[j].size())});
            auto dummy = std::find_if(test_data.begin(), test_data.end(), [&index](const dummy_alloc& dummy) {
                return read_unaligned<uint64_t>(dummy.buffer) ==
                       index.value<components::types::physical_type::UINT64>();
            });
            REQUIRE(dummy != test_data.end());
            REQUIRE(dummy->size == static_cast<uint32_t>(scan_result[j].size()));
            REQUIRE(memcmp(dummy->buffer, scan_result[j].data(), dummy->size) == 0);
        }
        scan_result.clear();
        tree.scan_decending<std::string>(
            btree_t::index_t(uint64_t(0)),
            btree_t::index_t(uint64_t(test_size)),
            test_size * 2,
            &scan_result,
            [](void* buf, uint64_t size) { return std::string(static_cast<char*>(buf), size); });
        REQUIRE(scan_result.size() == test_size);
        for (uint64_t j = 0; j < scan_result.size(); j++) {
            auto index = key_getter(
                {static_cast<data_ptr_t>(scan_result[j].data()), static_cast<uint32_t>(scan_result[j].size())});
            auto dummy = std::find_if(test_data.begin(), test_data.end(), [&index](const dummy_alloc& dummy) {
                return read_unaligned<uint64_t>(dummy.buffer) ==
                       index.value<components::types::physical_type::UINT64>();
            });
            REQUIRE(dummy != test_data.end());
            REQUIRE(dummy->size == static_cast<uint32_t>(scan_result[j].size()));
            REQUIRE(memcmp(dummy->buffer, scan_result[j].data(), dummy->size) == 0);
        }

        REQUIRE(tree.flush());

        REQUIRE(tree.size() == test_size);

        for (uint64_t i = 0; i < test_size; i++) {
            REQUIRE(tree.size() == test_size - i);
            REQUIRE(tree.unique_indices_count() == test_size - i);
            REQUIRE(tree.contains_index(btree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer))));
            REQUIRE(tree.remove_index(btree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer))));
            REQUIRE_FALSE(tree.contains_index(btree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer))));
            REQUIRE(tree.size() == test_size - i - 1);
            REQUIRE(tree.unique_indices_count() == test_size - i - 1);
        }

        tree.load();

        REQUIRE(tree.size() == test_size);
        for (uint64_t i = 0; i < test_size; i++) {
            REQUIRE(tree.size() == test_size - i);
            REQUIRE(tree.unique_indices_count() == test_size - i);
            REQUIRE(tree.contains_index(btree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer))));
            REQUIRE(tree.remove_index(btree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer))));
            REQUIRE_FALSE(tree.contains_index(btree_t::index_t(read_unaligned<uint64_t>(test_data[i].buffer))));
            REQUIRE(tree.size() == test_size - i - 1);
            REQUIRE(tree.unique_indices_count() == test_size - i - 1);
        }

        for (uint64_t i = 0; i < test_size; i++) {
            resource.deallocate(test_data[i].buffer, test_data[i].size);
        }
    }
    INFO("b+tree: big item count; random order");
    {
        size_t key_num = 100'000;
        local_file_system_t fs = local_file_system_t();
        auto dname = testing_directory;
        dname /= "btree_test1";

        auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
            uint64_t val;
            std::memcpy(&val, data.data, sizeof(val));
            return block_t::index_t(val);
        };

        btree_t tree(&resource, fs, dname, key_getter, 2048);

        std::vector<uint64_t> keys;
        for (uint64_t i = 0; i < key_num; i++) {
            keys.emplace_back(i);
        }
        std::shuffle(keys.begin(), keys.end(), std::default_random_engine{0});

        REQUIRE(tree.size() == 0);

        for (uint64_t i = 0; i < key_num; i++) {
            REQUIRE(tree.append({reinterpret_cast<data_ptr_t>(&keys[i]), sizeof(uint64_t)}));
        }
        REQUIRE(tree.size() == key_num);
        for (uint64_t i = 0; i < key_num; i++) {
            REQUIRE(tree.contains_index(btree_t::index_t(i)));
            REQUIRE(read_unaligned<uint64_t>(tree.get_item(btree_t::index_t(i), 0).data) == i);
        }
        REQUIRE(tree.size() == key_num);
        for (uint64_t i = 0; i < key_num; i++) {
            REQUIRE(tree.remove_index(btree_t::index_t(keys[i])));
        }
        REQUIRE(tree.size() == 0);
    }
    INFO("b+tree: multithread access");
    {
        constexpr size_t num_threads = 4;
        constexpr size_t key_num = 100'000;
        constexpr size_t work_per_thread = key_num / num_threads;
        local_file_system_t fs = local_file_system_t();
        auto dname = testing_directory;
        dname /= "btree_test2";

        auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
            uint64_t val;
            std::memcpy(&val, data.data, sizeof(val));
            return block_t::index_t(val);
        };
        btree_t tree(&resource, fs, dname, key_getter, 2048);

        std::array<uint64_t, key_num> keys;
        std::array<bool, key_num> results;
        for (uint64_t i = 0; i < key_num; i++) {
            keys[i] = i;
            results[i] = false;
        }
        std::shuffle(keys.begin(), keys.end(), std::default_random_engine{0});

        std::function<void(size_t)> append_func;
        append_func = [&tree, &keys, &results](size_t id) {
            size_t start = work_per_thread * id;
            size_t end = work_per_thread * (id + 1);

            for (size_t i = start; i < end; i++) {
                results[i] = tree.append({reinterpret_cast<data_ptr_t>(&keys.at(i)), sizeof(uint64_t)});
            }
        };

        std::function<void(size_t)> get_func;
        get_func = [&tree, &keys, &results](size_t id) {
            size_t start = work_per_thread * id;
            size_t end = work_per_thread * (id + 1);

            for (size_t i = start; i < end; i++) {
                auto item = tree.get_item(btree_t::index_t(keys.at(i)), 0);

                results[i] = item.data != nullptr;
                results[i] &= item.size == sizeof(uint64_t);
                results[i] &= read_unaligned<uint64_t>(item.data) == keys.at(i);
            }
        };

        std::function<void(size_t)> remove_func;
        remove_func = [&tree, &keys, &results](size_t id) {
            size_t start = work_per_thread * id;
            size_t end = work_per_thread * (id + 1);

            for (size_t i = start; i < end; i++) {
                results[i] = tree.remove_index(btree_t::index_t(keys.at(i)));
            }
        };

        std::vector<std::thread> threads;
        threads.reserve(num_threads);

        REQUIRE(tree.size() == 0);

        for (size_t i = 0; i < num_threads; i++) {
            threads.emplace_back(append_func, i);
        }
        for (size_t i = 0; i < num_threads; i++) {
            threads[i].join();
        }
        for (bool res : results) {
            REQUIRE(res);
        }

        threads.clear();
        REQUIRE(tree.size() == key_num);

        {
            std::pmr::vector<uint64_t> scan_result;
            scan_result.reserve(key_num);
            tree.scan_ascending<uint64_t>(std::numeric_limits<btree_t::index_t>::min(),
                                          std::numeric_limits<btree_t::index_t>::max(),
                                          key_num * 2,
                                          &scan_result,
                                          [](void* buffer, size_t) { return read_unaligned<uint64_t>(buffer); });
            REQUIRE(scan_result.size() == key_num);
            for (uint64_t i = 0; i < key_num; i++) {
                REQUIRE(i == scan_result[i]);
            }
        }

        for (size_t i = 0; i < num_threads; i++) {
            threads.emplace_back(get_func, i);
        }
        for (size_t i = 0; i < num_threads; i++) {
            threads[i].join();
        }
        for (bool res : results) {
            REQUIRE(res);
        }

        threads.clear();

        for (size_t i = 0; i < num_threads; i++) {
            threads.emplace_back(remove_func, i);
        }
        for (size_t i = 0; i < num_threads; i++) {
            threads[i].join();
        }
        for (bool res : results) {
            REQUIRE(res);
        }

        REQUIRE(tree.size() == 0);
    }
    INFO("btree: non unique ids");
    {
        uint32_t fake_item_size = 8192;
        size_t duplicate_count = 50;
        size_t key_num = 2000;
        local_file_system_t fs = local_file_system_t();
        auto dname = testing_directory;
        dname /= "btree_test3";

        auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
            uint64_t val;
            std::memcpy(&val, data.data, sizeof(val));
            return block_t::index_t(val);
        };

        btree_t tree(&resource, fs, dname, key_getter, 128);

        std::vector<std::pair<uint64_t, uint64_t>> test_data;
        test_data.reserve(key_num * duplicate_count);
        for (uint64_t i = 0; i < key_num; i++) {
            for (uint64_t j = 0; j < duplicate_count; j++) {
                test_data.emplace_back(i, j);
            }
        }
        std::shuffle(test_data.begin(), test_data.end(), std::default_random_engine{0});

        std::vector<size_t> duplicates(key_num, 0);
        size_t unique_added = 0;
        uint64_t* fake_buffer = static_cast<uint64_t*>(resource.allocate(fake_item_size));
        REQUIRE(tree.size() == 0);
        for (uint64_t i = 0; i < key_num * duplicate_count; i++) {
            *fake_buffer = test_data[i].first;
            *(fake_buffer + 1) = test_data[i].second;
            REQUIRE(tree.item_count(btree_t::index_t(test_data[i].first)) == duplicates[test_data[i].first]);
            REQUIRE(tree.unique_indices_count() == unique_added);
            REQUIRE(tree.append({reinterpret_cast<data_ptr_t>(fake_buffer), fake_item_size}));
            REQUIRE(tree.contains_index(btree_t::index_t(test_data[i].first)));
            REQUIRE(tree.contains(btree_t::index_t(test_data[i].first),
                                  {reinterpret_cast<data_ptr_t>(fake_buffer), fake_item_size}));
            if (duplicates[test_data[i].first] == 0) {
                unique_added++;
            }
            duplicates[test_data[i].first]++;
            REQUIRE(tree.item_count(btree_t::index_t(test_data[i].first)) == duplicates[test_data[i].first]);
            REQUIRE(tree.unique_indices_count() == unique_added);
        }
        REQUIRE(tree.size() == key_num * duplicate_count);
        for (uint64_t i = 0; i < key_num; i++) {
            REQUIRE(tree.contains_index(segment_tree_t::index_t(i)));
        }
        REQUIRE(tree.size() == key_num * duplicate_count);
        REQUIRE(tree.unique_indices_count() == key_num);
        REQUIRE(tree.flush());
        for (uint64_t i = 0; i < key_num; i++) {
            REQUIRE(tree.remove_index(segment_tree_t::index_t(i)));
            for (uint64_t j = i + 1; j < key_num; j++) {
                REQUIRE(tree.contains_index(btree_t::index_t(j)));
            }
            REQUIRE(tree.size() == (key_num - i - 1) * duplicate_count);
        }
        REQUIRE(tree.size() == 0);
        tree.load();
        REQUIRE(tree.size() == key_num * duplicate_count);
        for (uint64_t i = 0; i < key_num * duplicate_count; i++) {
            *fake_buffer = test_data[i].first;
            *(fake_buffer + 1) = test_data[i].second;
            REQUIRE(tree.remove({reinterpret_cast<data_ptr_t>(fake_buffer), fake_item_size}));
        }
        REQUIRE(tree.size() == 0);

        resource.deallocate(fake_buffer, fake_item_size);
    }

    INFO("btree: string keys");
    {
        local_file_system_t fs = local_file_system_t();
        auto dname = testing_directory;
        dname /= "btree_test4";

        constexpr size_t test_count = 1000;
        constexpr size_t test_length = 100;
        std::vector<std::string> test_data;
        test_data.reserve(test_count);
        for (size_t i = 0; i < test_count; i++) {
            test_data.emplace_back(gen_random(test_length, i + 1));
        }

        auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
            return block_t::index_t(std::string_view(data.data, data.size));
        };

        btree_t tree(&resource, fs, dname, key_getter, 64);

        for (uint64_t i = 0; i < test_count; i++) {
            REQUIRE(tree.size() == i);
            REQUIRE(tree.unique_indices_count() == i);
            REQUIRE(tree.append(
                {static_cast<data_ptr_t>(test_data[i].data()), static_cast<uint32_t>(test_data[i].size())}));
            for (uint64_t j = 0; j <= i; j++) {
                REQUIRE(tree.contains_index(key_getter(
                    {static_cast<data_ptr_t>(test_data[j].data()), static_cast<uint32_t>(test_data[j].size())})));
            }
            REQUIRE(tree.size() == i + 1);
            REQUIRE(tree.unique_indices_count() == i + 1);
        }

        REQUIRE(tree.flush());
        tree.load();

        for (uint64_t i = 0; i < test_count; i++) {
            segment_tree_t::index_t index =
                key_getter({static_cast<data_ptr_t>(test_data[i].data()), static_cast<uint32_t>(test_data[i].size())});
            REQUIRE(tree.contains_index(index));
            REQUIRE(tree.remove_index(index));
            REQUIRE_FALSE(tree.contains_index(index));
        }

        tree.load();

        for (uint64_t i = 0; i < test_count; i++) {
            segment_tree_t::index_t index =
                key_getter({static_cast<data_ptr_t>(test_data[i].data()), static_cast<uint32_t>(test_data[i].size())});
            REQUIRE(tree.contains_index(index));
            REQUIRE(tree.remove(
                {static_cast<data_ptr_t>(test_data[i].data()), static_cast<uint32_t>(test_data[i].size())}));
            REQUIRE_FALSE(tree.contains_index(index));
        }
    }

    INFO("deinitialization");
    {
        local_file_system_t fs = local_file_system_t();
        if (directory_exists(fs, testing_directory)) {
            remove_directory(fs, testing_directory);
        }
    }
}

// Regression: a scan held its first leaf while it waited for tree_mutex_, and an append held tree_mutex_ while it
// waited for that leaf, so neither moved.
TEST_CASE("core::b_plus_tree::a_scan_does_not_deadlock_an_append_into_its_first_leaf") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("btree_scan_and_append");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        uint64_t val;
        std::memcpy(&val, data.data, sizeof(val));
        return block_t::index_t(val);
    };

    constexpr uint64_t kAppended = 2000;
    constexpr uint64_t kSeeded = 1000;
    std::vector<uint64_t> keys(kAppended + kSeeded);
    for (uint64_t i = 0; i < keys.size(); i++) {
        keys[i] = i;
    }

    // Small nodes give the tree inner levels, so an append descends through node locks.
    btree_t tree(&resource, fs, testing_directory, key_getter, 32);
    for (uint64_t i = kAppended; i < keys.size(); i++) {
        REQUIRE(tree.append({reinterpret_cast<data_ptr_t>(&keys[i]), sizeof(uint64_t)}));
    }

    std::atomic<bool> appending{true};
    std::atomic<size_t> broken_scans{0};
    std::thread scanner([&] {
        while (appending) {
            std::pmr::vector<uint64_t> scanned(&resource);
            const bool walked = tree.full_scan<uint64_t>(&scanned, [](void* buffer, size_t) {
                return read_unaligned<uint64_t>(buffer);
            });
            if (!walked || scanned.size() < kSeeded || !std::is_sorted(scanned.begin(), scanned.end())) {
                broken_scans++;
            }
            std::this_thread::yield();
        }
    });

    // Each key sorts below everything stored, so each append descends into the leaf the scan starts from.
    uint64_t stored = 0;
    for (uint64_t i = kAppended; i > 0; i--) {
        if (tree.append({reinterpret_cast<data_ptr_t>(&keys[i - 1]), sizeof(uint64_t)})) {
            stored++;
        }
    }
    appending = false;
    scanner.join();

    REQUIRE(broken_scans == 0);
    REQUIRE(stored == kAppended);
    REQUIRE(tree.size() == keys.size());
}

// Regression: the leaf header had only a structural check (segment count vs capacity), so a flipped bit passed silently.
TEST_CASE("core::b_plus_tree::a_tampered_leaf_header_is_refused_not_believed") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    local_file_system_t fs = local_file_system_t();
    path_t testing_directory = scratch_dir("segment_tree_header_seal");
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };
    auto fname = testing_directory;
    fname /= "leaf_with_sealed_header";

    constexpr uint64_t item_count = 64;
    {
        segment_tree_t tree(&resource,
                            key_getter,
                            open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE));
        std::vector<uint64_t> payload(8, 0);
        for (uint64_t i = 0; i < item_count; i++) {
            payload[0] = i;
            REQUIRE(tree.append(reinterpret_cast<data_ptr_t>(payload.data()),
                                static_cast<uint32_t>(payload.size() * sizeof(uint64_t))));
        }
        REQUIRE(tree.flush());
    }

    {
        auto handle = open_file(fs, fname, file_flags::READ | file_flags::WRITE);
        REQUIRE(handle != nullptr);
        std::vector<char> zeros(sizeof(size_t) * 3, 0);
        REQUIRE(handle->write(zeros.data(), zeros.size(), 0));
        REQUIRE(handle->sync());
    }

    {
        segment_tree_t reopened(&resource, key_getter, open_file(fs, fname, file_flags::READ | file_flags::WRITE));
        reopened.lazy_load();
        INFO("a header the seal disowns must be refused on the channel, not believed empty");
        REQUIRE(reopened.load_failure() != load_failure_t::none);
        REQUIRE(reopened.count() == 0);
        REQUIRE_FALSE(reopened.flush());
    }

    remove_directory(fs, testing_directory);
}

TEST_CASE("core::b_plus_tree::reads_of_lazy_blocks_without_room") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("btree_oom_lazy_block");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };
    constexpr uint32_t item_size = 64;
    constexpr uint64_t items = 100;

    {
        btree_t tree(&resource, fs, testing_directory, key_getter, 12);
        std::vector<char> buffer(item_size, 0);
        for (uint64_t i = 0; i < items; i++) {
            write_unaligned<uint64_t>(reinterpret_cast<data_ptr_t>(buffer.data()), i);
            REQUIRE(tree.append({reinterpret_cast<data_ptr_t>(buffer.data()), item_size}));
        }
        REQUIRE(tree.flush());
    }

    btree_t tree(&resource, fs, testing_directory, key_getter, 12);
    tree.load();
    REQUIRE(tree.size() == items);
    REQUIRE(tree.load_failure() == load_failure_t::none);

    auto deserialize = [](void* buf, uint64_t) { return read_unaligned<uint64_t>(static_cast<data_ptr_t>(buf)); };

    {
        REQUIRE(resource.set_limit(resource.used()));
        std::pmr::vector<uint64_t> starved;
        REQUIRE_FALSE(tree.full_scan(&starved, deserialize));
        CHECK(starved.empty());
        INFO("the refusal must be reported, not swallowed, and must not poison the tree");
        CHECK(tree.take_memory_shortfall().needed != 0);
        CHECK(tree.load_failure() == load_failure_t::none);

        const btree_t::index_t probe(uint64_t(items / 2));
        CHECK(tree.item_count(probe) == 0);
        CHECK(tree.take_memory_shortfall().needed != 0);

        std::vector<char> old_item(item_size, 0);
        write_unaligned<uint64_t>(reinterpret_cast<data_ptr_t>(old_item.data()), items / 2);
        std::vector<char> new_item = old_item;
        new_item.back() = 1;
        CHECK_FALSE(tree.update({reinterpret_cast<data_ptr_t>(old_item.data()), item_size},
                                {reinterpret_cast<data_ptr_t>(new_item.data()), item_size}));
        CHECK(tree.take_memory_shortfall().needed != 0);
        REQUIRE(resource.set_limit(no_limit));
        CHECK(tree.item_count(probe) == 1);
    }

    {
        std::pmr::vector<uint64_t> healed;
        REQUIRE(tree.full_scan(&healed, deserialize));
        CHECK(healed.size() == items);
        CHECK(tree.load_failure() == load_failure_t::none);
    }

    {
        btree_t reloaded(&resource, fs, testing_directory, key_getter, 12);
        reloaded.load();
        REQUIRE(reloaded.size() == items);

        REQUIRE(resource.set_limit(resource.used()));
        std::pmr::vector<uint64_t> starved;
        REQUIRE_FALSE(reloaded.scan_decending<uint64_t>(btree_t::index_t(uint64_t(0)),
                                                        btree_t::index_t(uint64_t(items)),
                                                        items * 2,
                                                        &starved,
                                                        deserialize,
                                                        [](const auto&, const auto&) { return true; }));
        REQUIRE(resource.set_limit(no_limit));
        CHECK(starved.empty());
        CHECK(reloaded.take_memory_shortfall().needed != 0);
        CHECK(reloaded.load_failure() == load_failure_t::none);
    }

    remove_directory(fs, testing_directory);
}

// Regression: flush() wrote the metadata list unconditionally, naming a leaf whose flush refused; load() then emptied the whole tree.
TEST_CASE("core::b_plus_tree::a_refused_leaf_flush_does_not_poison_the_metadata") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("btree_flush_refused_leaf");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };
    constexpr uint32_t item_size = 64;

    btree_t tree(&resource, fs, testing_directory, key_getter, 12);
    std::vector<char> buffer(item_size, 0);
    auto put = [&](uint64_t i) {
        write_unaligned<uint64_t>(reinterpret_cast<data_ptr_t>(buffer.data()), i);
        REQUIRE(tree.append({reinterpret_cast<data_ptr_t>(buffer.data()), item_size}));
    };

    for (uint64_t i = 0; i < 11; i++) {
        put(i);
    }
    REQUIRE(tree.flush());

    const auto squatted = testing_directory / "segmented_block1";
    REQUIRE(std::filesystem::create_directory(squatted));

    for (uint64_t i = 11; i < 30; i++) {
        put(i);
    }
    INFO("the flush must say the new state did not become durable");
    REQUIRE_FALSE(tree.flush());

    REQUIRE(std::filesystem::remove(squatted));

    {
        btree_t reopened(&resource, fs, testing_directory, key_getter, 12);
        reopened.load();
        INFO("the last-good metadata still opens: no missing files, no wipe");
        CHECK(reopened.load_failure() == load_failure_t::none);
        CHECK(reopened.size() > 0);
        CHECK(reopened.contains_index(btree_t::index_t(uint64_t(0))));
    }

    REQUIRE(tree.flush());
    {
        btree_t reopened(&resource, fs, testing_directory, key_getter, 12);
        reopened.load();
        CHECK(reopened.load_failure() == load_failure_t::none);
        CHECK(reopened.size() == 30);
        CHECK(reopened.contains_index(btree_t::index_t(uint64_t(29))));
    }

    remove_directory(fs, testing_directory);
}

TEST_CASE("core::b_plus_tree::segment_tree_iterator_prefix_matches_postfix") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_iter_prefix");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);
    auto fname = testing_directory;
    fname /= "segtree_iter_prefix_file";
    unique_ptr<file_handle_t> handle =
        open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        uint64_t val;
        std::memcpy(&val, data.data, sizeof(val));
        return block_t::index_t(val);
    };
    segment_tree_t tree(&resource, key_getter, std::move(handle));

    std::vector<dummy_alloc> test_data;
    for (uint64_t i = 0; i < 100; i++) {
        dummy_alloc dummy;
        dummy.size = DEFAULT_BLOCK_SIZE / 32;
        dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
        write_unaligned<uint64_t>(dummy.buffer, i);
        test_data.push_back(dummy);
        REQUIRE(tree.append(dummy.buffer, dummy.size));
    }
    REQUIRE(tree.blocks_count() >= 3);

    INFO("iterator: ++it must land where it++ lands");
    {
        auto pre = tree.begin();
        auto post = tree.begin();
        ++pre;
        post++;
        REQUIRE(pre == post);
        REQUIRE((pre - tree.begin()) == 1);
    }
    INFO("iterator: --it must land where it-- lands");
    {
        auto pre = tree.begin() + 1;
        auto post = tree.begin() + 1;
        --pre;
        post--;
        REQUIRE(pre == post);
        REQUIRE(pre == tree.begin());
    }
    INFO("r_iterator: ++it must land where it++ lands");
    {
        auto pre = tree.rbegin();
        auto post = tree.rbegin();
        ++pre;
        post++;
        REQUIRE(pre == post);
        REQUIRE((pre - tree.rbegin()) == 1);
    }
    INFO("r_iterator: --it must land where it-- lands");
    {
        auto pre = tree.rbegin() + 1;
        auto post = tree.rbegin() + 1;
        --pre;
        post--;
        REQUIRE(pre == post);
        REQUIRE(pre == tree.rbegin());
    }

    for (auto& d : test_data) {
        resource.deallocate(d.buffer, d.size);
    }
    remove_directory(fs, testing_directory);
}

TEST_CASE("core::b_plus_tree::segment_tree_iterator_assignment_rebinds_the_tree") {
    auto upstream = core::pmr::otterbrix_resource();
    auto resource = core::pmr::budget_resource_t(&upstream, no_limit);
    path_t testing_directory = scratch_dir("segment_tree_iter_assign");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        uint64_t val;
        std::memcpy(&val, data.data, sizeof(val));
        return block_t::index_t(val);
    };
    auto make_tree = [&](const char* name) {
        auto fname = testing_directory;
        fname /= name;
        unique_ptr<file_handle_t> handle =
            open_file(fs, fname, file_flags::READ | file_flags::WRITE | file_flags::FILE_CREATE);
        return std::make_unique<segment_tree_t>(&resource, key_getter, std::move(handle));
    };
    auto tree_a = make_tree("segtree_assign_a");
    auto tree_b = make_tree("segtree_assign_b");

    std::vector<dummy_alloc> test_data;
    for (uint64_t i = 0; i < 8; i++) {
        dummy_alloc dummy;
        dummy.size = DEFAULT_BLOCK_SIZE / 32;
        dummy.buffer = static_cast<data_ptr_t>(resource.allocate(dummy.size));
        write_unaligned<uint64_t>(dummy.buffer, i);
        test_data.push_back(dummy);
        REQUIRE((i < 4 ? *tree_a : *tree_b).append(dummy.buffer, dummy.size));
    }

    // Regression: operator= copied metadata_ but not seg_tree_, so an assigned iterator read the OLD tree's segment table.
    auto it = tree_a->begin();
    it = tree_b->begin();
    REQUIRE(it.get() == tree_b->begin().get());
    REQUIRE(it.get() != nullptr);
    REQUIRE(it.get() != tree_a->begin().get());

    for (auto& d : test_data) {
        resource.deallocate(d.buffer, d.size);
    }
    tree_a.reset();
    tree_b.reset();
    remove_directory(fs, testing_directory);
}

TEST_CASE("core::b_plus_tree::an_append_over_a_budget_held_by_other_leaves") {
    auto upstream = core::pmr::otterbrix_resource();
    core::pmr::budget_resource_t budget(&upstream, no_limit);
    path_t testing_directory = scratch_dir("btree_append_evicts");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };
    constexpr uint32_t item_size = 4096;
    constexpr uint64_t keys = 301;

    btree_t tree(&budget, fs, testing_directory, key_getter, 12);
    std::vector<char> buffer(item_size, 0);
    for (uint64_t i = 0; i < keys; i++) {
        write_unaligned<uint64_t>(buffer.data(), i);
        REQUIRE(tree.append({reinterpret_cast<data_ptr_t>(buffer.data()), item_size}));
    }

    INFO("not flushed: every leaf's block is resident AND modified, so eviction has to write it out");
    const uint64_t held = budget.used();
    REQUIRE(budget.set_limit(held + DEFAULT_BLOCK_SIZE / 2));
    write_unaligned<uint64_t>(buffer.data(), keys);
    REQUIRE(tree.append({reinterpret_cast<data_ptr_t>(buffer.data()), item_size}));
    CHECK(budget.used() < held);
    CHECK(tree.load_failure() == load_failure_t::none);
    REQUIRE(budget.set_limit(no_limit));

    for (uint64_t i = 0; i <= keys; i++) {
        REQUIRE(tree.contains_index(btree_t::index_t(i)));
    }
    CHECK(tree.size() == keys + 1);
    CHECK(tree.load_failure() == load_failure_t::none);
    remove_directory(fs, testing_directory);
}

TEST_CASE("core::b_plus_tree::text_keys_appended_under_a_tight_budget") {
    auto upstream = core::pmr::otterbrix_resource();
    core::pmr::budget_resource_t budget(&upstream, no_limit);
    path_t testing_directory = scratch_dir("btree_text_tight_budget");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(std::string_view(data.data, data.size));
    };
    constexpr size_t test_count = 500;
    std::vector<std::string> test_data;
    test_data.reserve(test_count);
    for (size_t i = 0; i < test_count; i++) {
        test_data.emplace_back(gen_random(255, i + 1));
    }

    btree_t tree(&budget, fs, testing_directory, key_getter, 12);
    INFO("room for every leaf header, not for every leaf's block as well");
    REQUIRE(budget.set_limit(40ull * 1024 * 1024));
    for (auto& key : test_data) {
        REQUIRE(tree.append({reinterpret_cast<data_ptr_t>(key.data()), static_cast<uint32_t>(key.size())}));
    }
    CHECK(tree.load_failure() == load_failure_t::none);
    REQUIRE(budget.set_limit(no_limit));

    for (auto& key : test_data) {
        REQUIRE(tree.contains_index(btree_t::index_t(std::string_view(key))));
    }
    CHECK(tree.size() == test_count);
    CHECK(tree.load_failure() == load_failure_t::none);
    remove_directory(fs, testing_directory);
}

TEST_CASE("core::b_plus_tree::an_append_with_nothing_resident_to_evict") {
    auto upstream = core::pmr::otterbrix_resource();
    core::pmr::budget_resource_t budget(&upstream, no_limit);
    path_t testing_directory = scratch_dir("btree_append_nothing_to_evict");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };
    constexpr uint32_t item_size = 64;
    constexpr uint64_t keys = 100;
    std::vector<char> buffer(item_size, 0);
    {
        btree_t tree(&budget, fs, testing_directory, key_getter, 12);
        for (uint64_t i = 0; i < keys; i++) {
            write_unaligned<uint64_t>(buffer.data(), i);
            REQUIRE(tree.append({reinterpret_cast<data_ptr_t>(buffer.data()), item_size}));
        }
        REQUIRE(tree.flush());
    }

    btree_t tree(&budget, fs, testing_directory, key_getter, 12);
    tree.load(); // lazy: headers only, no block in memory
    REQUIRE(tree.size() == keys);

    const uint64_t held = budget.used();
    REQUIRE(budget.set_limit(held));
    write_unaligned<uint64_t>(buffer.data(), keys);
    CHECK_FALSE(tree.append({reinterpret_cast<data_ptr_t>(buffer.data()), item_size}));
    const auto shortfall = tree.take_memory_shortfall();
    CHECK(shortfall.needed > 0);
    CHECK(shortfall.used == held);
    CHECK(shortfall.limit == held);
    write_unaligned<uint64_t>(buffer.data(), 0);
    CHECK_FALSE(tree.remove({reinterpret_cast<data_ptr_t>(buffer.data()), item_size}));
    CHECK(tree.take_memory_shortfall().needed > 0);
    CHECK(tree.size() == keys);
    CHECK(budget.used() == held);

    INFO("the refusals changed nothing: with room, the same tree takes both");
    REQUIRE(budget.set_limit(no_limit));
    write_unaligned<uint64_t>(buffer.data(), keys);
    CHECK(tree.append({reinterpret_cast<data_ptr_t>(buffer.data()), item_size}));
    write_unaligned<uint64_t>(buffer.data(), 0);
    CHECK(tree.remove({reinterpret_cast<data_ptr_t>(buffer.data()), item_size}));
    CHECK(tree.size() == keys);
    CHECK(tree.take_memory_shortfall().needed == 0);
    remove_directory(fs, testing_directory);
}

TEST_CASE("core::b_plus_tree::an_append_while_another_operation_holds_the_room") {
    auto upstream = core::pmr::otterbrix_resource();
    core::pmr::budget_resource_t budget(&upstream, no_limit);
    path_t testing_directory = scratch_dir("btree_append_waits");
    local_file_system_t fs = local_file_system_t();
    if (directory_exists(fs, testing_directory)) {
        remove_directory(fs, testing_directory);
    }
    create_directory(fs, testing_directory);

    auto key_getter = [](const block_t::item_data& data) -> block_t::index_t {
        return block_t::index_t(read_unaligned<uint64_t>(data.data));
    };
    constexpr uint32_t item_size = 64;
    constexpr uint64_t keys = 100;
    std::vector<char> buffer(item_size, 0);
    {
        btree_t tree(&budget, fs, testing_directory, key_getter, 12);
        for (uint64_t i = 0; i < keys; i++) {
            write_unaligned<uint64_t>(buffer.data(), i);
            REQUIRE(tree.append({reinterpret_cast<data_ptr_t>(buffer.data()), item_size}));
        }
        REQUIRE(tree.flush());
    }
    btree_t tree(&budget, fs, testing_directory, key_getter, 12);
    tree.load(); // lazy: nothing resident, so eviction cannot make room

    INFO("the other operation holds all of the room the append needs");
    constexpr uint64_t room = 8ull * 1024 * 1024;
    REQUIRE(budget.set_limit(budget.used() + room));
    auto other = std::make_unique<core::pmr::budget_resource_t::reservation_t>(budget.try_reserve(room));
    REQUIRE(*other);

    std::atomic<bool> appended{false};
    std::thread writer([&] {
        write_unaligned<uint64_t>(buffer.data(), keys);
        appended.store(tree.append({reinterpret_cast<data_ptr_t>(buffer.data()), item_size}));
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    CHECK_FALSE(appended.load());
    other.reset();
    writer.join();
    CHECK(appended.load());
    CHECK(budget.reserved() == 0);
    REQUIRE(budget.set_limit(no_limit));
    CHECK(tree.contains_index(btree_t::index_t(keys)));
    remove_directory(fs, testing_directory);
}

TEST_CASE("core::b_plus_tree::a_key_spread_over_several_blocks_of_a_lazily_loaded_leaf") {
    refused_split_fixture_t fx("segment_tree_key_over_blocks");
    auto tree = fx.make_tree("spread");
    constexpr uint64_t spread_key = 7;
    constexpr uint64_t copies = 60;
    std::vector<char> buffer(DEFAULT_BLOCK_SIZE / 16, 0);
    auto item = [&buffer]() {
        return block_t::item_data{reinterpret_cast<data_ptr_t>(buffer.data()), static_cast<uint32_t>(buffer.size())};
    };
    for (uint64_t key : {uint64_t{6}, uint64_t{8}}) {
        write_unaligned<uint64_t>(buffer.data(), key);
        REQUIRE(tree->append(item()));
    }
    write_unaligned<uint64_t>(buffer.data(), spread_key);
    for (uint64_t copy = 0; copy < copies; copy++) {
        write_unaligned<uint64_t>(buffer.data() + sizeof(uint64_t), copy);
        REQUIRE(tree->append(item()));
    }
    REQUIRE(tree->blocks_count() > 3);
    REQUIRE(tree->flush());
    tree->lazy_load();
    REQUIRE(tree->load_failure() == load_failure_t::none);

    const segment_tree_t::index_t index(spread_key);
    CHECK(tree->item_count(index) == copies);
    std::vector<block_t::item_data> items;
    tree->get_items(items, index);
    CHECK(items.size() == copies);
    write_unaligned<uint64_t>(buffer.data() + sizeof(uint64_t), copies - 1);
    CHECK(tree->contains(index, item()));
    CHECK(tree->get_item(index, copies - 1).data != nullptr);
    CHECK(tree->load_failure() == load_failure_t::none);
}

TEST_CASE("core::b_plus_tree::a_lazily_loaded_leaf_with_no_room_for_a_block") {
    refused_split_fixture_t fx("segment_tree_no_room_to_load");
    auto tree = fx.make_tree("leaf");
    constexpr uint64_t keys = 200;
    refused_split_fixture_t::fill(*tree, 0, keys);
    REQUIRE(tree->blocks_count() > 1);
    REQUIRE(tree->flush());
    tree->lazy_load();
    REQUIRE(tree->load_failure() == load_failure_t::none);
    const auto count_before = tree->count();
    const auto unique_before = tree->unique_indices_count();

    std::vector<char> buffer(DEFAULT_BLOCK_SIZE / 128, 0);
    auto item_of = [&buffer](uint64_t key) {
        write_unaligned<uint64_t>(buffer.data(), key);
        return block_t::item_data{reinterpret_cast<data_ptr_t>(buffer.data()), static_cast<uint32_t>(buffer.size())};
    };

    REQUIRE(fx.budget.set_limit(fx.budget.used()));
    SECTION("append") {
        CHECK_FALSE(tree->append(item_of(1000)));
        CHECK_FALSE(tree->append(item_of(5)));
    }
    SECTION("remove") { CHECK_FALSE(tree->remove(item_of(5))); }
    SECTION("remove_index") { CHECK_FALSE(tree->remove_index(segment_tree_t::index_t(uint64_t{5}))); }
    SECTION("reads") {
        CHECK_FALSE(tree->contains_index(segment_tree_t::index_t(uint64_t{5})));
        CHECK(tree->item_count(segment_tree_t::index_t(uint64_t{5})) == 0);
        std::vector<block_t::item_data> items;
        tree->get_items(items, segment_tree_t::index_t(uint64_t{5}));
        CHECK(items.empty());
    }
    REQUIRE(fx.budget.set_limit(no_limit));

    CHECK(tree->load_failure() == load_failure_t::out_of_memory);
    CHECK(tree->count() == count_before);
    CHECK(tree->unique_indices_count() == unique_before);
    tree->reset_load_failure();
    for (uint64_t key = 0; key < keys; key++) {
        REQUIRE(tree->contains_index(segment_tree_t::index_t(key)));
    }
    CHECK(tree->load_failure() == load_failure_t::none);
}

TEST_CASE("core::b_plus_tree::a_merge_of_lazily_loaded_leaves_with_no_room_for_a_block") {
    refused_split_fixture_t fx("segment_tree_merge_no_room");
    auto receiver = fx.make_tree("receiver");
    std::unique_ptr<segment_tree_t> donor = fx.make_tree("donor");
    refused_split_fixture_t::fill(*receiver, 0, 20);
    refused_split_fixture_t::fill(*donor, 100, 120);
    REQUIRE(receiver->flush());
    REQUIRE(donor->flush());
    const auto before = refused_split_fixture_t::collect(*receiver, *donor);
    INFO("reloaded after collect(), whose walk brings every block in");
    receiver->lazy_load();
    donor->lazy_load();
    const auto receiver_count = receiver->count();
    const auto donor_count = donor->count();

    REQUIRE(fx.budget.set_limit(fx.budget.used()));
    CHECK_FALSE(receiver->merge(donor));
    REQUIRE(fx.budget.set_limit(no_limit));
    CHECK(receiver->count() == receiver_count);
    CHECK(donor->count() == donor_count);
    CHECK(donor->load_failure() == load_failure_t::out_of_memory);

    donor->reset_load_failure();
    REQUIRE(receiver->merge(donor));
    CHECK(receiver->count() == receiver_count + donor_count);
    CHECK(donor->count() == 0);
    std::vector<uint64_t> merged;
    for (auto block = receiver->begin(); block != receiver->end(); block++) {
        for (auto item = block->begin(); item != block->end(); item++) {
            merged.push_back((*item).index.value<components::types::physical_type::UINT64>());
        }
    }
    CHECK(merged == before);
}
