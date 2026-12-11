#pragma once

#include "segment_tree.hpp"
#include <atomic>
#include <deque>
#include <filesystem>
#include <mutex>
#include <queue>
#include <shared_mutex>
#include <string_view>

namespace core::b_plus_tree {

    // segment_tree's header supports 2^14 - 1 blocks, so a leaf node holds at most 16383 items; keep
    // MAX_NODE_CAPACITY a power of 2, and both capacities divisible by 4.
    static constexpr size_t MAX_NODE_CAPACITY = 8192u;
    static constexpr size_t DEFAULT_NODE_CAPACITY = 128u;
    static constexpr size_t METADATA_SIZE = DEFAULT_BLOCK_SIZE;
    // The metadata file is one METADATA_SIZE region holding two counters and one uint64 id per
    // leaf -- 32 766 of them (268'419'072 items at MAX_NODE_CAPACITY). Unbounded, flush() would
    // write ids past that fixed buffer and load() would size its read off an uncompared disk count.
    static constexpr size_t MAX_LEAF_NODES = (METADATA_SIZE - 2 * sizeof(size_t)) / sizeof(uint64_t);

#ifdef DEV_MODE
    // Real value is unreachable by a test (32 766 leaf files, a 256 KB header each per
    // flush); lowering it lets the same guard code be exercised for real. 0 restores MAX_LEAF_NODES.
    void dev_set_max_leaf_nodes(size_t limit) noexcept;
    [[nodiscard]] size_t max_leaf_nodes() noexcept;
#endif

    // A budget that could not hold an operation even with every evictable block offloaded.
    struct memory_shortfall_t {
        uint64_t needed = 0;
        uint64_t used = 0;
        uint64_t reserved = 0;
        uint64_t limit = 0;
    };

    class btree_t {
    public:
        using index_t = segment_tree_t::index_t;
        using item_data = segment_tree_t::item_data;

        class base_node_t {
        public:
            base_node_t(std::pmr::memory_resource* resource, size_t min_node_capacity, size_t max_node_capacity);
            virtual ~base_node_t() = default;

            virtual bool is_inner_node() const = 0;
            virtual bool is_leaf_node() const = 0;

            void lock_shared();
            void unlock_shared();
            void lock_exclusive();
            [[nodiscard]] bool try_lock_exclusive();
            void unlock_exclusive();
            virtual size_t count() const = 0;
            virtual size_t unique_entry_count() const = 0;

            virtual base_node_t* find_node(const index_t&) = 0;
            virtual void balance(base_node_t* neighbour) = 0;
            // False = NOTHING was merged and `neighbour` still holds everything it held. The
            // caller REMOVES AND DELETES the node it merged from, so a merge that only moved part
            // of it orphans the rest -- see segment_tree_t::merge().
            [[nodiscard]] virtual bool merge(base_node_t* neighbour) = 0;

            virtual index_t min_index() const = 0;
            virtual index_t max_index() const = 0;

            base_node_t* left_node_ = nullptr;
            base_node_t* right_node_ = nullptr;

        protected:
            std::pmr::memory_resource* resource_;
            std::shared_mutex node_mutex_;
            size_t min_node_capacity_;
            size_t max_node_capacity_;
        };

        class leaf_node_t : public base_node_t {
        public:
            // Lazy-mode leaf: the segment tree remembers its file path and holds no descriptor
            // at rest. The only production door; the pinned-handle ctor is the tests' fault seam.
            leaf_node_t(core::pmr::budget_resource_t* resource,
                        filesystem::local_file_system_t& fs,
                        filesystem::path_t file_path,
                        index_t (*func)(const item_data&),
                        uint64_t segment_tree_id,
                        size_t min_node_capacity,
                        size_t max_node_capacity);
            ~leaf_node_t() override = default;

            bool is_inner_node() const override { return false; }
            bool is_leaf_node() const override { return true; }

            base_node_t* find_node(const index_t&) override;
            bool append(const index_t& index, item_data item);
            bool remove(const index_t& index, item_data item);
            bool remove_index(const index_t& index);
            [[nodiscard]] update_result_t update(const index_t& index, item_data old_item, item_data new_item);
            [[nodiscard]] bool relocate(const index_t& index, item_data old_item, item_data new_item);
            [[nodiscard]] leaf_node_t* split(filesystem::path_t file_path, uint64_t segment_tree_id);
            void balance(base_node_t* neighbour) override;
            [[nodiscard]] bool merge(base_node_t* neighbour) override;

            bool contains_index(const index_t& index);
            bool contains(const index_t& index, item_data item);
            size_t item_count(const index_t& index);
            item_data get_item(const index_t& index, size_t position);
            void get_items(std::vector<item_data>& result, const index_t& index);
            [[nodiscard]] bool resident(const index_t& index) const { return segment_tree_->resident(index); }

            index_t min_index() const override;
            index_t max_index() const override;

            size_t count() const override;
            size_t unique_entry_count() const override;
            uint64_t segment_tree_id() const;
            [[nodiscard]] bool flush() const;
            void load();
            // Point this leaf's segment tree at the tree-wide refusal cell, so one read of
            // btree_t::load_failure() covers a walk that crossed any number of leaves.
            void set_failure_channel(failure_channel_t* channel) noexcept {
                segment_tree_->set_failure_channel(channel);
            }
            [[nodiscard]] bool poisoned() const noexcept { return segment_tree_->poisoned(); }
            [[nodiscard]] bool abandoned() const noexcept { return segment_tree_->abandoned(); }

            [[nodiscard]] size_t stored_bytes() const noexcept { return segment_tree_->stored_bytes(); }
            [[nodiscard]] size_t largest_block() const noexcept { return segment_tree_->largest_block(); }
            [[nodiscard]] bool view_keyed() const noexcept { return segment_tree_->view_keyed(); }
            [[nodiscard]] size_t unloaded_bytes() const { return segment_tree_->unloaded_bytes(); }
            [[nodiscard]] size_t unloaded_bytes(const index_t& index) const {
                return segment_tree_->unloaded_bytes(index);
            }
            size_t evict() { return segment_tree_->evict(); }

            segment_tree_t::iterator begin() const { return segment_tree_->begin(); }
            segment_tree_t::iterator end() const { return segment_tree_->end(); }
            segment_tree_t::iterator cbegin() const { return segment_tree_->cbegin(); }
            segment_tree_t::iterator cend() const { return segment_tree_->cend(); }
            segment_tree_t::r_iterator rbegin() const { return segment_tree_->rbegin(); }
            segment_tree_t::r_iterator rend() const { return segment_tree_->rend(); }

        private:
            leaf_node_t(std::pmr::memory_resource* resource,
                        std::unique_ptr<segment_tree_t> segment_tree,
                        uint64_t segment_tree_id,
                        size_t min_node_capacity,
                        size_t max_node_capacity);
            std::unique_ptr<segment_tree_t> segment_tree_;
            uint64_t segment_tree_id_;
        };

        class inner_node_t : public base_node_t {
        public:
            inner_node_t(std::pmr::memory_resource* resource, size_t min_node_capacity, size_t max_node_capacity);
            ~inner_node_t() override;

            bool is_inner_node() const override { return true; }
            bool is_leaf_node() const override { return false; }

            void initialize(base_node_t* node_1, base_node_t* node_2);
            [[nodiscard]] base_node_t* deinitialize();

            base_node_t* find_node(const index_t&) override;
            void insert(base_node_t* node);
            void remove(base_node_t* node);
            [[nodiscard]] inner_node_t* split();
            void balance(base_node_t* neighbour) override;
            [[nodiscard]] bool merge(base_node_t* neighbour) override;
            void build(base_node_t** nodes, size_t count);

            size_t count() const override;
            size_t unique_entry_count() const override;

            index_t min_index() const override;
            index_t max_index() const override;

        private:
            base_node_t** nodes_;
            base_node_t** nodes_end_;
        };

        btree_t(core::pmr::budget_resource_t* resource,
                filesystem::local_file_system_t& fs,
                const filesystem::path_t& storage_directory,
                index_t (*func)(const item_data&),
                size_t max_node_capacity = DEFAULT_NODE_CAPACITY);
        ~btree_t();

        //template<typename T, typename Serializer>
        //bool append(T item, Serializer serializer);
        bool append(data_ptr_t data, uint32_t size);
        bool append(item_data item);
        bool remove(data_ptr_t data, uint32_t size);
        bool remove(item_data item);
        // Replaces the record matching old_item byte for byte; a new_item with another key is refused.
        // In place when the record's block holds new_item, else moved within its leaf.
        // False changes nothing. Neither item may point into the tree.
        [[nodiscard]] bool update(item_data old_item, item_data new_item);
        //template<typename T>
        //bool remove_index(T value); // transforms value to index_t
        // TODO: return deleted count instead of bool here, in segment_tree and in block
        bool remove_index(const index_t& index);

        template<typename T, typename Deserializer>
        bool full_scan(std::pmr::vector<T>* result, Deserializer deserializer);

        template<typename T, typename Deserializer, typename Predicate>
        bool full_scan(std::pmr::vector<T>* result, Deserializer deserializer, Predicate predicate);

        template<typename T, typename Deserializer>
        bool scan_ascending(const index_t& min_index,
                            const index_t& max_index,
                            size_t limit,
                            std::pmr::vector<T>* result,
                            Deserializer deserializer);

        template<typename T, typename Deserializer, typename Predicate>
        bool scan_ascending(const index_t& min_index,
                            const index_t& max_index,
                            size_t limit,
                            std::pmr::vector<T>* result,
                            Deserializer deserializer,
                            Predicate predicate);

        template<typename T, typename Deserializer>
        bool scan_decending(const index_t& min_index,
                            const index_t& max_index,
                            size_t limit,
                            std::pmr::vector<T>* result,
                            Deserializer deserializer);

        template<typename T, typename Deserializer, typename Predicate>
        bool scan_decending(const index_t& min_index,
                            const index_t& max_index,
                            size_t limit,
                            std::pmr::vector<T>* result,
                            Deserializer deserializer,
                            Predicate prediacte);

        // unreliable for now, because physical_value does not own string buffer
        void list_indices(std::vector<index_t>& result);

        // Persist every dirty leaf and the tree metadata. Returns false if any of it failed to
        // reach the disk; the failed leaves stay dirty for the next attempt.
        [[nodiscard]] bool flush();
        // TODO: load only the leaves that are needed; this still rebuilds the whole tree.
        void load();

        bool contains_index(const index_t& index);
        bool contains(const index_t& index, item_data item);
        size_t item_count(const index_t& index);
        item_data get_item(const index_t& index, size_t position);
        void get_items(std::vector<item_data>& result, const index_t& index);
        size_t size() const;
        size_t unique_indices_count();

        // Refusal channel for the whole tree: every leaf reports into this one cell, so a scan
        // crossing a hundred leaves is one question afterwards. Sticky, first-failure-wins, not
        // cleared by the next read (only take_load_failure()/reset_load_failure()). Anything but
        // `none` means the tree served NOTHING out of the blocks it could not read -- the caller
        // must discard the answer rather than treat a short read as a real one.
        [[nodiscard]] load_failure_t load_failure() const noexcept { return failures_.peek(); }
        [[nodiscard]] load_failure_t take_load_failure() noexcept { return failures_.take(); }
        void reset_load_failure() noexcept { failures_.clear(); }

        // Why the last operation, reads included, answered false or short, or load() built less than it had to
        [[nodiscard]] memory_shortfall_t take_memory_shortfall() noexcept {
            std::lock_guard guard(shortfall_mutex_);
            return std::exchange(shortfall_, memory_shortfall_t{});
        }

    private:
        leaf_node_t* find_leaf_node_(const index_t& index);
        // Inner nodes shared, the leaf exclusive.
        leaf_node_t* find_leaf_node_exclusive_(const index_t& index);
        // Locked exclusive (*exclusive) only to load, with the room in *reservation; null when none was left
        leaf_node_t* find_leaf_node_for_read_(const index_t& index,
                                              bool* exclusive,
                                              core::pmr::budget_resource_t::reservation_t* reservation);
        static void unlock_leaf_(leaf_node_t* leaf, bool exclusive);
        void release_locks_(std::deque<base_node_t*>& modified_nodes) const;

        // Upper estimates of what an operation allocates
        [[nodiscard]] size_t append_estimate_(const leaf_node_t* leaf, const index_t& index, item_data item) const;
        [[nodiscard]] size_t leaf_split_estimate_(const leaf_node_t* leaf, const index_t& index, item_data item) const;
        [[nodiscard]] size_t remove_estimate_(const leaf_node_t* leaf, const index_t& index, bool restructures) const;

        [[nodiscard]] size_t inner_splits_(const std::deque<base_node_t*>& locked_chain) const;
        [[nodiscard]] size_t inner_node_bytes_() const noexcept;

        // Held until the operation returns
        [[nodiscard]] core::pmr::budget_resource_t::reservation_t reserve_(size_t bytes, const base_node_t* target);
        void record_shortfall_(size_t needed) noexcept;
        uint64_t get_unique_id_();

        filesystem::local_file_system_t& fs_;
        core::pmr::budget_resource_t* resource_;
        index_t (*key_func_)(const item_data&);
        // Writers hold it exclusively and readers shared, each for the whole operation: a descent reads its
        // children's bounds without their locks, and a scan walks the leaf chain under this lock alone.
        std::shared_mutex tree_mutex_;
        base_node_t* root_ = nullptr;
        std::filesystem::path storage_directory_;
        std::string_view segment_tree_name_ = "segmented_block";

        size_t min_node_capacity_;    // == max / 4
        size_t merge_share_boundary_; // == max / 2
        size_t max_node_capacity_;
        std::atomic<size_t> item_count_{0};
        std::atomic<size_t> leaf_nodes_count_{0};
        std::queue<uint64_t> missed_ids_;
        failure_channel_t failures_;
        // Set while what load() dropped is not rebuilt: writing this tree out would replace what is on disk.
        std::atomic<bool> load_refused_{false};
        // Readers write it under the shared tree lock
        std::mutex shortfall_mutex_;
        memory_shortfall_t shortfall_;
        static constexpr std::string_view metadata_file_name_ = "metadata";
    };

    template<typename T, typename Deserializer>
    bool btree_t::full_scan(std::pmr::vector<T>* result, Deserializer deserializer) {
        return full_scan(result, deserializer, [](const auto&, const auto&) { return true; });
    }

    template<typename T, typename Deserializer, typename Predicate>
    bool btree_t::full_scan(std::pmr::vector<T>* result, Deserializer deserializer, Predicate predicate) {
        tree_mutex_.lock_shared();
        auto first_leaf = find_leaf_node_(std::numeric_limits<index_t>::min());
        if (!first_leaf) {
            tree_mutex_.unlock_shared();
            return false;
        }

        first_leaf->unlock_shared();

        while (first_leaf) {
            for (auto block = first_leaf->begin(); block != first_leaf->end(); block++) {
                auto reservation = reserve_(block.unloaded_bytes(), first_leaf);
                if (!reservation) {
                    tree_mutex_.unlock_shared();
                    return false;
                }
                const auto* blk = block.get();
                if (!blk) {
                    // The allocation-refusal leg: nothing could bring this block into memory,
                    // out_of_memory is on the tree's channel (load_segment_ reported it), and
                    // the walk serves the blocks it CAN read -- the same shape a poisoned
                    // stand-in already gives the two other refusal legs.
                    continue;
                }
                for (auto it = blk->begin(); it != blk->end(); it++) {
                    T t = deserializer(reinterpret_cast<void*>(it->item.data), it->item.size);
                    if (predicate(it->index, t)) {
                        result->emplace_back(std::move(t));
                    }
                }
            }
            first_leaf = static_cast<leaf_node_t*>(first_leaf->right_node_);
        }

        tree_mutex_.unlock_shared();
        return true;
    }

    template<typename T, typename Deserializer>
    bool btree_t::scan_ascending(const index_t& min_index,
                                 const index_t& max_index,
                                 size_t limit,
                                 std::pmr::vector<T>* result,
                                 Deserializer deserializer) {
        return scan_ascending(min_index, max_index, limit, result, deserializer, [](const auto&, const auto&) {
            return true;
        });
    }

    template<typename T, typename Deserializer, typename Predicate>
    bool btree_t::scan_ascending(const index_t& min_index,
                                 const index_t& max_index,
                                 size_t limit,
                                 std::pmr::vector<T>* result,
                                 Deserializer deserializer,
                                 Predicate predicate) {
        tree_mutex_.lock_shared();
        auto first_leaf = find_leaf_node_(min_index);
        if (!first_leaf || limit == 0) {
            tree_mutex_.unlock_shared();
            return false;
        }

        first_leaf->unlock_shared();

        while (first_leaf) {
            if (first_leaf->min_index() > max_index) {
                break;
            }

            for (auto block = first_leaf->begin(); block != first_leaf->end(); block++) {
                auto reservation = reserve_(block.unloaded_bytes(), first_leaf);
                if (!reservation) {
                    tree_mutex_.unlock_shared();
                    return false;
                }
                const auto* blk = block.get();
                if (!blk) {
                    // See full_scan: the allocation-refusal leg leaves an empty slot no walk
                    // may dereference; the refusal is on the channel.
                    continue;
                }
                for (auto it = blk->begin(); it != blk->end(); it++) {
                    if (it->index > max_index) {
                        tree_mutex_.unlock_shared();
                        return true;
                    } else if (it->index < min_index) {
                        continue;
                    }
                    T t = deserializer(reinterpret_cast<void*>(it->item.data), it->item.size);
                    if (predicate(it->index, t)) {
                        result->emplace_back(std::move(t));
                        limit--;
                        if (limit == 0) {
                            tree_mutex_.unlock_shared();
                            return true;
                        }
                    }
                }
            }
            first_leaf = static_cast<leaf_node_t*>(first_leaf->right_node_);
        }

        tree_mutex_.unlock_shared();
        return true;
    }

    template<typename T, typename Deserializer>
    bool btree_t::scan_decending(const index_t& min_index,
                                 const index_t& max_index,
                                 size_t limit,
                                 std::pmr::vector<T>* result,
                                 Deserializer deserializer) {
        return scan_decending(min_index, max_index, limit, result, deserializer, [](const auto&, const auto&) {
            return true;
        });
    }

    template<typename T, typename Deserializer, typename Predicate>
    bool btree_t::scan_decending(const index_t& min_index,
                                 const index_t& max_index,
                                 size_t limit,
                                 std::pmr::vector<T>* result,
                                 Deserializer deserializer,
                                 Predicate predicate) {
        tree_mutex_.lock_shared();
        auto last_leaf = find_leaf_node_(max_index);
        if (!last_leaf || limit == 0) {
            tree_mutex_.unlock_shared();
            return false;
        }

        last_leaf->unlock_shared();

        while (last_leaf) {
            if (last_leaf->max_index() < min_index) {
                break;
            }

            for (auto block = last_leaf->rbegin(); block != last_leaf->rend(); block++) {
                auto reservation = reserve_(block.unloaded_bytes(), last_leaf);
                if (!reservation) {
                    tree_mutex_.unlock_shared();
                    return false;
                }
                const auto* blk = block.get();
                if (!blk) {
                    // See full_scan: the allocation-refusal leg leaves an empty slot no walk
                    // may dereference; the refusal is on the channel.
                    continue;
                }
                for (auto it = blk->rbegin(); it != blk->rend(); it++) {
                    if (it->index < min_index) {
                        tree_mutex_.unlock_shared();
                        return true;
                    } else if (it->index > max_index) {
                        continue;
                    }
                    T t = deserializer(reinterpret_cast<void*>(it->item.data), it->item.size);
                    if (predicate(it->index, t)) {
                        result->emplace_back(std::move(t));
                        limit--;
                        if (limit == 0) {
                            tree_mutex_.unlock_shared();
                            return true;
                        }
                    }
                }
            }
            last_leaf = static_cast<leaf_node_t*>(last_leaf->left_node_);
        }

        tree_mutex_.unlock_shared();
        return true;
    }

} // namespace core::b_plus_tree