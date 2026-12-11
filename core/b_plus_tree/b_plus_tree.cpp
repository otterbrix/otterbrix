#include "b_plus_tree.hpp"

#include <algorithm>
#include <cstring>

using file_flags = core::filesystem::file_flags;
using file_lock_type = core::filesystem::file_lock_type;

namespace core::b_plus_tree {

    namespace {
        size_t block_for_item(uint32_t item_size) {
            return align_to_block_size(item_size + block_t::header_size + block_t::metadata_size);
        }

        // A view key points into an item inside a block, so no copy of it outgrows a block's payload.
        size_t key_copy_bound(size_t block_size, bool view) { return view ? block_size - block_t::header_size : 0; }
    } // namespace

#ifdef DEV_MODE
    namespace {
        size_t g_max_leaf_nodes_override = 0;
    } // namespace

    void dev_set_max_leaf_nodes(size_t limit) noexcept { g_max_leaf_nodes_override = limit; }
    size_t max_leaf_nodes() noexcept {
        return g_max_leaf_nodes_override != 0 ? g_max_leaf_nodes_override : MAX_LEAF_NODES;
    }
#else
    namespace {
        constexpr size_t max_leaf_nodes() noexcept { return MAX_LEAF_NODES; }
    } // namespace
#endif

    btree_t::base_node_t::base_node_t(std::pmr::memory_resource* resource,
                                      size_t min_node_capacity,
                                      size_t max_node_capacity)
        : resource_(resource)
        , min_node_capacity_(min_node_capacity)
        , max_node_capacity_(max_node_capacity) {}

    void btree_t::base_node_t::lock_shared() { node_mutex_.lock_shared(); }

    void btree_t::base_node_t::unlock_shared() { node_mutex_.unlock_shared(); }

    void btree_t::base_node_t::lock_exclusive() { node_mutex_.lock(); }

    bool btree_t::base_node_t::try_lock_exclusive() { return node_mutex_.try_lock(); }

    void btree_t::base_node_t::unlock_exclusive() { node_mutex_.unlock(); }

    btree_t::inner_node_t::inner_node_t(std::pmr::memory_resource* resource,
                                        size_t min_node_capacity,
                                        size_t max_node_capacity)
        : btree_t::base_node_t(resource, min_node_capacity, max_node_capacity) {
        nodes_ =
            static_cast<btree_t::base_node_t**>(resource_->allocate(sizeof(btree_t::base_node_t*) * max_node_capacity));
        nodes_end_ = nodes_;
    }

    btree_t::inner_node_t::~inner_node_t() {
        for (auto it = nodes_; it < nodes_end_; it++) {
            delete *it;
        }
        resource_->deallocate(nodes_, sizeof(btree_t::base_node_t*) * max_node_capacity_);
    }

    void btree_t::inner_node_t::initialize(base_node_t* node_1, base_node_t* node_2) {
        assert(nodes_ == nodes_end_ && "already initialized");

        *nodes_ = node_1;
        *(nodes_ + 1) = node_2;
        nodes_end_ += 2;

        node_1->right_node_ = node_2;
        node_2->left_node_ = node_1;
    }

    btree_t::base_node_t* btree_t::inner_node_t::deinitialize() {
        assert(count() == 1 && "cannot deinitialize valid node");
        nodes_end_ = nodes_; // any pointers still stored wont be destroyed
        return *nodes_;
    }

    btree_t::base_node_t* btree_t::inner_node_t::find_node(const index_t& index) {
        assert(count() > 0 && "inner node with 0 items does not suppose to exist");
        auto it = std::lower_bound(nodes_, nodes_end_, index, [](base_node_t* n, const index_t& index) {
            return n->min_index() < index;
        });
        if (it == nodes_end_) {
            return *(--it);
        } else if (it != nodes_) {
            return ((*it)->min_index() > index) ? *(--it) : *it;
        }
        return *it;
    }

    void btree_t::inner_node_t::insert(base_node_t* node) {
        assert(count() > 1 &&
               "cannot insert key/node pair in inner block with less then 2 items inside. use initialize method");
        assert(count() < max_node_capacity_);

        const index_t& index = node->min_index();
        base_node_t** it = std::lower_bound(nodes_, nodes_end_, index, [](base_node_t* n, const index_t& index) {
            return n->min_index() < index;
        });
        auto move_count = static_cast<size_t>(nodes_end_ - it);
        auto pos = static_cast<size_t>(it - nodes_);
        std::memmove(nodes_ + pos + 1, nodes_ + pos, move_count * sizeof(base_node_t*));
        *it = node;

        // since insert into empty inner_node is not possible, inserted node will have neighbour to the left or right
        if (it != nodes_end_) {
            if ((*(it + 1))->left_node_) {
                node->left_node_ = (*(it + 1))->left_node_;
                node->left_node_->right_node_ = node;
            }
            node->right_node_ = *(it + 1);
            (*(it + 1))->left_node_ = node;
        } else {
            if ((*(it - 1))->right_node_) {
                node->right_node_ = (*(it - 1))->right_node_;
                node->right_node_->left_node_ = node;
            }
            node->left_node_ = *(it - 1);
            (*(it - 1))->right_node_ = node;
        }
        nodes_end_++;
    }

    void btree_t::inner_node_t::remove(base_node_t* node) {
        base_node_t** it = std::find_if(nodes_, nodes_end_, [&node](base_node_t* n) { return n == node; });

        assert(it != nodes_end_ && "node is not present");
        std::memmove(it, it + 1, static_cast<size_t>(nodes_end_ - it - 1) * sizeof(base_node_t*));
        nodes_end_--;
        if (node->left_node_) {
            node->left_node_->right_node_ = (node->right_node_) ? node->right_node_ : nullptr;
        }
        if (node->right_node_) {
            node->right_node_->left_node_ = (node->left_node_) ? node->left_node_ : nullptr;
        }
        node->unlock_exclusive();
        delete node;
    }

    btree_t::inner_node_t* btree_t::inner_node_t::split() {
        assert(count() > 1);
        inner_node_t* splited_node = new inner_node_t(resource_, min_node_capacity_, max_node_capacity_);
        size_t split_size = count() / 2;
        std::memcpy(splited_node->nodes_, nodes_ + count() - split_size, split_size * sizeof(base_node_t*));
        nodes_end_ -= split_size;
        splited_node->nodes_end_ += split_size;

        return splited_node;
    }

    void btree_t::inner_node_t::balance(base_node_t* neighbour) {
        assert((left_node_ == neighbour || right_node_ == neighbour) && "balance_node requires neighbouring nodes");
        assert(min_index() > neighbour->max_index() || max_index() < neighbour->min_index());
        // Caller must pass the smaller node first; handling both orders here would add 2 more cases.
        assert(count() < neighbour->count());

        inner_node_t* other = static_cast<inner_node_t*>(neighbour);

        size_t rebalance_size = (count() + other->count()) / 2 - count();
        if (min_index() > other->max_index()) {
            std::memmove(nodes_ + rebalance_size, nodes_, count() * sizeof(base_node_t*));
            std::memmove(nodes_, (other->nodes_end_ - rebalance_size), rebalance_size * sizeof(base_node_t*));
        } else {
            std::memmove(nodes_end_, other->nodes_, rebalance_size * sizeof(base_node_t*));
            std::memmove(other->nodes_,
                         other->nodes_ + rebalance_size,
                         (other->count() - rebalance_size) * sizeof(base_node_t*));
        }
        nodes_end_ += rebalance_size;
        other->nodes_end_ -= rebalance_size;
    }

    bool btree_t::inner_node_t::merge(base_node_t* neighbour) {
        assert((left_node_ == neighbour || right_node_ == neighbour) && "merge requires neighbouring nodes");
        assert(min_index() > neighbour->max_index() || max_index() < neighbour->min_index());
        assert(count() != 0 && neighbour->count() != 0);

        inner_node_t* other = static_cast<inner_node_t*>(neighbour);

        size_t delta_count = other->count();
        if (min_index() > other->max_index()) {
            std::memmove(nodes_ + delta_count, nodes_, count() * sizeof(base_node_t*));
            std::memmove(nodes_, other->nodes_, delta_count * sizeof(base_node_t*));
        } else {
            std::memmove(nodes_end_, other->nodes_, delta_count * sizeof(base_node_t*));
        }
        nodes_end_ += delta_count;
        other->nodes_end_ -= delta_count;
        // Children are pointers already in memory, so nothing here can refuse to move.
        return true;
    }

    void btree_t::inner_node_t::build(btree_t::inner_node_t::base_node_t** nodes, size_t count) {
        assert(count <= max_node_capacity_);
        std::memcpy(nodes_, nodes, count * sizeof(base_node_t*));
        nodes_end_ = nodes_ + count;
    }

    size_t btree_t::inner_node_t::count() const { return static_cast<size_t>(nodes_end_ - nodes_); }

    size_t btree_t::inner_node_t::unique_entry_count() const { return count(); }

    btree_t::index_t btree_t::inner_node_t::min_index() const {
        return (nodes_ != nodes_end_) ? (*nodes_)->min_index() : std::numeric_limits<index_t>::min();
    }

    btree_t::index_t btree_t::inner_node_t::max_index() const {
        return (nodes_ != nodes_end_) ? (*(nodes_end_ - 1))->max_index() : std::numeric_limits<index_t>::max();
    }

    btree_t::leaf_node_t::leaf_node_t(core::pmr::budget_resource_t* resource,
                                      filesystem::local_file_system_t& fs,
                                      filesystem::path_t file_path,
                                      index_t (*func)(const item_data&),
                                      uint64_t segment_tree_id,
                                      size_t min_node_capacity,
                                      size_t max_node_capacity)
        : btree_t::base_node_t(resource, min_node_capacity, max_node_capacity)
        , segment_tree_(std::make_unique<segment_tree_t>(resource, func, fs, std::move(file_path)))
        , segment_tree_id_(segment_tree_id) {}

    btree_t::leaf_node_t::leaf_node_t(std::pmr::memory_resource* resource,
                                      std::unique_ptr<segment_tree_t> segment_tree,
                                      uint64_t segment_tree_id,
                                      size_t min_node_capacity,
                                      size_t max_node_capacity)
        : btree_t::base_node_t(resource, min_node_capacity, max_node_capacity)
        , segment_tree_(std::move(segment_tree))
        , segment_tree_id_(segment_tree_id) {}

    btree_t::base_node_t* btree_t::leaf_node_t::find_node(const index_t&) { return this; }

    bool btree_t::leaf_node_t::append(const index_t& index, item_data item) {
        return segment_tree_->append(index, item);
    }
    bool btree_t::leaf_node_t::remove(const index_t& index, item_data item) {
        return segment_tree_->remove(index, item);
    }
    bool btree_t::leaf_node_t::remove_index(const index_t& index) { return segment_tree_->remove_index(index); }
    update_result_t btree_t::leaf_node_t::update(const index_t& index, item_data old_item, item_data new_item) {
        return segment_tree_->update(index, old_item, new_item);
    }
    bool btree_t::leaf_node_t::relocate(const index_t& index, item_data old_item, item_data new_item) {
        return segment_tree_->relocate(index, old_item, new_item);
    }

    btree_t::leaf_node_t* btree_t::leaf_node_t::split(filesystem::path_t file_path, uint64_t segment_tree_id) {
        auto* node = new leaf_node_t(resource_,
                                     segment_tree_->split(std::move(file_path)),
                                     segment_tree_id,
                                     min_node_capacity_,
                                     max_node_capacity_);
        // The split-off half reports where its parent reports, or it would be the one leaf nothing above could hear.
        node->set_failure_channel(segment_tree_->failure_channel());
        return node;
    }

    void btree_t::leaf_node_t::balance(base_node_t* neighbour) {
        assert((left_node_ == neighbour || right_node_ == neighbour) && "balance_node requires neighbouring nodes");
        if (unique_entry_count() > neighbour->unique_entry_count()) {
            static_cast<leaf_node_t*>(neighbour)->segment_tree_->balance_with(segment_tree_);
        } else {
            segment_tree_->balance_with(static_cast<leaf_node_t*>(neighbour)->segment_tree_);
        }
    }

    bool btree_t::leaf_node_t::merge(base_node_t* neighbour) {
        assert((left_node_ == neighbour || right_node_ == neighbour) && "merge requires neighbouring nodes");
        return segment_tree_->merge(static_cast<leaf_node_t*>(neighbour)->segment_tree_);
    }

    bool btree_t::leaf_node_t::contains_index(const index_t& index) { return segment_tree_->contains_index(index); }
    bool btree_t::leaf_node_t::contains(const index_t& index, item_data item) {
        return segment_tree_->contains(index, item);
    }
    size_t btree_t::leaf_node_t::item_count(const index_t& index) { return segment_tree_->item_count(index); }
    btree_t::item_data btree_t::leaf_node_t::get_item(const index_t& index, size_t position) {
        return segment_tree_->get_item(index, position);
    }
    void btree_t::leaf_node_t::get_items(std::vector<item_data>& result, const index_t& index) {
        segment_tree_->get_items(result, index);
    }
    btree_t::index_t btree_t::leaf_node_t::min_index() const { return segment_tree_->min_index(); }
    btree_t::index_t btree_t::leaf_node_t::max_index() const { return segment_tree_->max_index(); }
    size_t btree_t::leaf_node_t::count() const { return segment_tree_->count(); }
    size_t btree_t::leaf_node_t::unique_entry_count() const { return segment_tree_->unique_indices_count(); }
    uint64_t btree_t::leaf_node_t::segment_tree_id() const { return segment_tree_id_; }
    bool btree_t::leaf_node_t::flush() const { return segment_tree_->flush(); }
    void btree_t::leaf_node_t::load() { segment_tree_->lazy_load(); }

    btree_t::btree_t(core::pmr::budget_resource_t* resource,
                     filesystem::local_file_system_t& fs,
                     const filesystem::path_t& storage_directory,
                     index_t (*func)(const item_data&),
                     size_t max_node_capacity)
        : fs_(fs)
        , resource_(resource)
        , key_func_(func)
        , storage_directory_(storage_directory)
        , min_node_capacity_(max_node_capacity / 4)
        , merge_share_boundary_(max_node_capacity / 2)
        , max_node_capacity_(max_node_capacity) {
        assert(max_node_capacity < MAX_NODE_CAPACITY);
        create_directories(storage_directory_);
    }

    btree_t::~btree_t() {
        if (root_) {
            delete root_;
        }
    }

    bool btree_t::append(data_ptr_t data, uint32_t size) { return append(item_data{data, size}); }

    bool btree_t::append(item_data item) {
        tree_mutex_.lock(); // needed for root check
        if (load_refused_) {
            tree_mutex_.unlock();
            return false;
        }
        index_t index = key_func_(item);
        if (root_ == nullptr) {
            size_t key_copies = index.is_view() ? 2 * (index.view_bytes().size() + 1) : 0;
            auto reservation = reserve_(segment_tree_t::header_size + block_for_item(item.size) + key_copies, nullptr);
            if (!reservation) {
                tree_mutex_.unlock();
                return false;
            }
            uint64_t segment_tree_id = get_unique_id_();
            std::filesystem::path file_name = storage_directory_;
            file_name /= std::filesystem::path(std::string(segment_tree_name_) + std::to_string(segment_tree_id));
            root_ = static_cast<base_node_t*>(new leaf_node_t(resource_,
                                                              fs_,
                                                              std::move(file_name),
                                                              key_func_,
                                                              segment_tree_id,
                                                              min_node_capacity_,
                                                              max_node_capacity_));
            static_cast<leaf_node_t*>(root_)->set_failure_channel(&failures_);
            const bool stored = static_cast<leaf_node_t*>(root_)->append(index, item);
            leaf_nodes_count_++;
            if (stored) {
                item_count_++;
            }
            tree_mutex_.unlock();
            return stored;
        } else if (root_->is_leaf_node()) {
            const auto* root_leaf = static_cast<const leaf_node_t*>(root_);
            if (root_leaf->abandoned()) {
                tree_mutex_.unlock();
                return false;
            }
            assert(root_->unique_entry_count() != 0);
            size_t need = append_estimate_(root_leaf, index, item);
            if (root_->unique_entry_count() >= max_node_capacity_) {
                need += leaf_split_estimate_(root_leaf, index, item) + inner_node_bytes_(); // + the new root
            }
            auto reservation = reserve_(need, root_);
            if (!reservation) {
                tree_mutex_.unlock();
                return false;
            }
            bool result;
            if (root_->unique_entry_count() < max_node_capacity_) {
                result = static_cast<leaf_node_t*>(root_)->append(index, item);
            } else {
                uint64_t segment_tree_id = get_unique_id_();
                std::filesystem::path file_name = storage_directory_;
                file_name /= std::filesystem::path(std::string(segment_tree_name_) + std::to_string(segment_tree_id));
                leaf_node_t* splited_node =
                    static_cast<leaf_node_t*>(root_)->split(std::move(file_name), segment_tree_id);
                leaf_nodes_count_++;
                if (splited_node->min_index() < index) {
                    result = splited_node->append(index, item);
                } else {
                    result = static_cast<leaf_node_t*>(root_)->append(index, item);
                }
                inner_node_t* new_root = new inner_node_t(resource_, min_node_capacity_, max_node_capacity_);
                new_root->initialize(root_, splited_node);
                root_ = static_cast<base_node_t*>(new_root);
            }
            if (result) {
                item_count_++;
            }
            tree_mutex_.unlock();
            return result;
        }

        root_->lock_exclusive(); // before releasing tree mutex, lock root
        base_node_t* current_node = root_;
        base_node_t* parent_node = nullptr;
        std::deque<base_node_t*> modified_nodes;
        bool record_nodes = current_node->unique_entry_count() == max_node_capacity_;
        while (current_node->is_inner_node()) {
            if (current_node->unique_entry_count() < max_node_capacity_) {
                release_locks_(modified_nodes);
                record_nodes = false;
            }
            parent_node = current_node;
            current_node = current_node->find_node(index);
            current_node->lock_exclusive();

            record_nodes = record_nodes || current_node->unique_entry_count() == max_node_capacity_;
            modified_nodes.push_back(parent_node);
            if (!record_nodes) {
                release_locks_(modified_nodes);
            }
        }

        const auto* leaf = static_cast<const leaf_node_t*>(current_node);
        size_t need = append_estimate_(leaf, index, item);
        if (current_node->unique_entry_count() >= max_node_capacity_) {
            need += leaf_split_estimate_(leaf, index, item) + inner_splits_(modified_nodes) * inner_node_bytes_();
        }
        auto reservation = reserve_(need, current_node);
        if (!reservation) {
            release_locks_(modified_nodes);
            current_node->unlock_exclusive();
            tree_mutex_.unlock();
            return false;
        }

        bool result;
        if (current_node->unique_entry_count() < max_node_capacity_) {
            release_locks_(modified_nodes);
            result = static_cast<leaf_node_t*>(current_node)->append(index, item);
        } else {
            uint64_t segment_tree_id = get_unique_id_();
            std::filesystem::path file_name = storage_directory_;
            file_name /= std::filesystem::path(std::string(segment_tree_name_) + std::to_string(segment_tree_id));
            leaf_node_t* splited_node =
                static_cast<leaf_node_t*>(current_node)->split(std::move(file_name), segment_tree_id);
            leaf_nodes_count_++;

            if (splited_node->min_index() <= index) {
                result = splited_node->append(index, item);
            } else {
                result = static_cast<leaf_node_t*>(current_node)->append(index, item);
            }

            base_node_t* insert_node = static_cast<base_node_t*>(splited_node);
            inner_node_t* node = nullptr;
            // Every recorded node but the first is full, so the split cascades up to the node above.
            while (!modified_nodes.empty()) {
                node = static_cast<inner_node_t*>(modified_nodes.back());
                modified_nodes.pop_back();
                if (node->unique_entry_count() < max_node_capacity_) {
                    static_cast<inner_node_t*>(node)->insert(insert_node);
                    insert_node = nullptr;
                } else {
                    base_node_t* splited_upper_node = node->split();

                    if (splited_upper_node->min_index() < insert_node->min_index()) {
                        static_cast<inner_node_t*>(splited_upper_node)->insert(insert_node);
                    } else {
                        node->insert(insert_node);
                    }
                    insert_node = splited_upper_node;
                }
                if (!modified_nodes.empty()) {
                    node->unlock_exclusive();
                }
            }

            if (insert_node && node == root_) {
                inner_node_t* new_root = new inner_node_t(resource_, min_node_capacity_, max_node_capacity_);
                new_root->initialize(root_, insert_node);
                root_ = static_cast<base_node_t*>(new_root);
            }
            node->unlock_exclusive();
        }
        current_node->unlock_exclusive();
        tree_mutex_.unlock();
        if (result) {
            item_count_++;
        }
        return result;
    }

    bool btree_t::remove(data_ptr_t data, uint32_t size) { return remove(item_data{data, size}); }

    bool btree_t::remove(item_data item) {
        index_t index = key_func_(item);
        tree_mutex_.lock(); // needed for root check
        if (root_ == nullptr || load_refused_) {
            tree_mutex_.unlock();
            return false;
        } else if (root_->is_leaf_node()) {
            auto reservation = reserve_(remove_estimate_(static_cast<const leaf_node_t*>(root_), index, false), root_);
            if (!reservation) {
                tree_mutex_.unlock();
                return false;
            }
            bool result = static_cast<leaf_node_t*>(root_)->remove(index, item);
            if (result) {
                item_count_--;
            }
            if (root_->count() == 0) {
                missed_ids_.push(static_cast<leaf_node_t*>(root_)->segment_tree_id());
                delete root_;
                root_ = nullptr;
                leaf_nodes_count_--;
            }
            tree_mutex_.unlock();
            return result;
        }

        root_->lock_exclusive(); // before releasing tree mutex, lock root
        base_node_t* current_node = root_;
        base_node_t* parent_node = nullptr;
        std::deque<base_node_t*> modified_nodes;
        bool record_nodes = current_node->unique_entry_count() == 1;
        while (current_node->is_inner_node()) {
            if (current_node->unique_entry_count() > min_node_capacity_) {
                release_locks_(modified_nodes);
                record_nodes = false;
            }
            parent_node = current_node;
            current_node = current_node->find_node(index);
            current_node->lock_exclusive();

            record_nodes = record_nodes || (current_node->unique_entry_count() == min_node_capacity_ &&
                                            current_node != root_); // root does not obey to minimum requirements
            modified_nodes.push_back(parent_node);
            if (!record_nodes) {
                release_locks_(modified_nodes);
            }
        }

        // before the contains_index() probe: that probe loads a block, and the estimate counts it
        auto reservation = reserve_(remove_estimate_(static_cast<const leaf_node_t*>(current_node),
                                                     index,
                                                     current_node->unique_entry_count() <= min_node_capacity_),
                                    current_node);
        if (!reservation || !static_cast<leaf_node_t*>(current_node)->contains_index(index)) {
            tree_mutex_.unlock();
            release_locks_(modified_nodes);
            current_node->unlock_exclusive();
            return false;
        }

        bool result;
        if (current_node->unique_entry_count() > min_node_capacity_) {
            release_locks_(modified_nodes);
            result = static_cast<leaf_node_t*>(current_node)->remove(index, item);
            tree_mutex_.unlock();
        } else {
            // TODO: do some test to check if it is the right approach or "first share then merge" approach will be faster

            assert((current_node->left_node_ || current_node->right_node_) && "not a root node has no neighbours");

            result = static_cast<leaf_node_t*>(current_node)->remove(index, item);
            if (current_node->unique_entry_count() > min_node_capacity_) {
                release_locks_(modified_nodes);
                result = static_cast<leaf_node_t*>(current_node)->remove(index, item);
                tree_mutex_.unlock();
            }

            if (!result) {
                release_locks_(modified_nodes);
            } else if (!modified_nodes.empty()) {
                modified_nodes.pop_back(); // remove parent node, since it is already aquired
            }
            // TODO: rework recursive node removal to be more friendly with multithreading
            while (parent_node && result) {
                if (current_node->right_node_ &&
                    current_node->right_node_->unique_entry_count() <= merge_share_boundary_) {
                    current_node->right_node_->lock_exclusive();
                    const bool merged = current_node->right_node_->merge(current_node);
                    current_node->right_node_->unlock_exclusive();
                    if (!merged) {
                        // Nothing moved (see the failure channel), so leave it under-full rather
                        // than delete it and drop its rows.
                        release_locks_(modified_nodes);
                        parent_node->unlock_exclusive();
                        break;
                    }
                } else if (current_node->left_node_ && current_node->left_node_->count() <= merge_share_boundary_) {
                    current_node->left_node_->lock_exclusive();
                    const bool merged = current_node->left_node_->merge(current_node);
                    current_node->left_node_->unlock_exclusive();
                    if (!merged) {
                        release_locks_(modified_nodes);
                        parent_node->unlock_exclusive();
                        break;
                    }
                } else {
                    if (current_node->right_node_) {
                        current_node->right_node_->lock_exclusive();
                        current_node->balance(current_node->right_node_);
                        current_node->right_node_->unlock_exclusive();
                    } else {
                        current_node->left_node_->lock_exclusive();
                        current_node->balance(current_node->left_node_);
                        current_node->left_node_->unlock_exclusive();
                    }
                    // amount of nodes did not change, so there is no need to check modified_nodes
                    release_locks_(modified_nodes);
                    parent_node->unlock_exclusive();
                    break;
                }

                if (current_node->is_leaf_node()) {
                    missed_ids_.push(static_cast<leaf_node_t*>(current_node)->segment_tree_id());
                    leaf_nodes_count_--;
                }
                static_cast<inner_node_t*>(parent_node)->remove(current_node);
                current_node = nullptr;
                if (parent_node->unique_entry_count() == 1) {
                    // parent is a root node
                    base_node_t* new_root = static_cast<inner_node_t*>(parent_node)->deinitialize();
                    delete parent_node;
                    root_ = new_root;
                    break;
                }

                if (modified_nodes.empty()) {
                    parent_node->unlock_exclusive();
                    break;
                }

                current_node = parent_node;
                if (!modified_nodes.empty()) {
                    parent_node = modified_nodes.back();
                    modified_nodes.pop_back();
                } else {
                    parent_node = nullptr;
                }
            }
            tree_mutex_.unlock();
        }

        if (current_node) {
            current_node->unlock_exclusive();
        }
        if (result) {
            item_count_--;
        }
        return result;
    }

    bool btree_t::update(item_data old_item, item_data new_item) {
        index_t index = key_func_(old_item);
        // exclusive: scans read the leaf chain under the shared tree lock alone
        tree_mutex_.lock();
        if (root_ == nullptr || load_refused_) {
            tree_mutex_.unlock();
            return false;
        }
        // the key stays, so the record stays in this leaf and its count of keys does not change: no split or merge
        leaf_node_t* leaf = find_leaf_node_exclusive_(index);
        // finding the record loads the key's blocks
        auto load_reservation = reserve_(leaf->unloaded_bytes(index), leaf);
        if (!load_reservation) {
            leaf->unlock_exclusive();
            tree_mutex_.unlock();
            return false;
        }
        bool result = false;
        switch (leaf->update(index, old_item, new_item)) {
            case update_result_t::updated:
                result = true;
                break;
            case update_result_t::absent:
            case update_result_t::key_changed:
                break;
            case update_result_t::no_room: {
                // the key's blocks are in now; the estimate counts what is still out
                load_reservation = {};
                auto reservation = reserve_(append_estimate_(leaf, index, new_item), leaf);
                result = reservation && leaf->relocate(index, old_item, new_item);
                break;
            }
        }
        leaf->unlock_exclusive();
        tree_mutex_.unlock();
        return result;
    }

    bool btree_t::remove_index(const index_t& index) {
        tree_mutex_.lock(); // needed for root check
        if (root_ == nullptr || load_refused_) {
            tree_mutex_.unlock();
            return false;
        } else if (root_->is_leaf_node()) {
            auto reservation = reserve_(remove_estimate_(static_cast<const leaf_node_t*>(root_), index, false), root_);
            if (!reservation) {
                tree_mutex_.unlock();
                return false;
            }
            size_t count_delta = static_cast<leaf_node_t*>(root_)->item_count(index);
            bool result = static_cast<leaf_node_t*>(root_)->remove_index(index);
            if (result) {
                item_count_ -= count_delta;
            }
            if (root_->count() == 0) {
                missed_ids_.push(static_cast<leaf_node_t*>(root_)->segment_tree_id());
                delete root_;
                root_ = nullptr;
                leaf_nodes_count_ = 0;
            }
            tree_mutex_.unlock();
            return result;
        }

        root_->lock_exclusive(); // before releasing tree mutex, lock root
        base_node_t* current_node = root_;
        base_node_t* parent_node = nullptr;
        std::deque<base_node_t*> modified_nodes;
        bool record_nodes = current_node->unique_entry_count() == 1;
        while (current_node->is_inner_node()) {
            if (current_node->unique_entry_count() > min_node_capacity_) {
                release_locks_(modified_nodes);
                record_nodes = false;
            }
            parent_node = current_node;
            current_node = current_node->find_node(index);
            current_node->lock_exclusive();

            record_nodes = record_nodes || (current_node->unique_entry_count() == min_node_capacity_ &&
                                            current_node != root_); // root does not obey to minimum requirements
            modified_nodes.push_back(parent_node);
            if (!record_nodes) {
                release_locks_(modified_nodes);
            }
        }

        // before the contains_index() probe: that probe loads a block, and the estimate counts it
        auto reservation = reserve_(remove_estimate_(static_cast<const leaf_node_t*>(current_node),
                                                     index,
                                                     current_node->unique_entry_count() <= min_node_capacity_),
                                    current_node);
        if (!reservation || !static_cast<leaf_node_t*>(current_node)->contains_index(index)) {
            tree_mutex_.unlock();
            release_locks_(modified_nodes);
            current_node->unlock_exclusive();
            return false;
        }

        bool result;
        size_t count_delta = static_cast<leaf_node_t*>(current_node)->item_count(index);
        if (current_node->unique_entry_count() > min_node_capacity_) {
            release_locks_(modified_nodes);
            result = static_cast<leaf_node_t*>(current_node)->remove_index(index);
            tree_mutex_.unlock();
        } else {
            // TODO: do some test to check if it is the right approach or "first share then merge" approach will be faster

            assert((current_node->left_node_ || current_node->right_node_) && "not a root node has no neighbours");

            result = static_cast<leaf_node_t*>(current_node)->remove_index(index);

            if (!result) {
                release_locks_(modified_nodes);
            } else if (!modified_nodes.empty()) {
                modified_nodes.pop_back(); // remove parent node, since it is already aquired
            }
            // TODO: rework recursive node removal to be more friendly with multithreading
            while (parent_node && result) {
                if (current_node->right_node_ &&
                    current_node->right_node_->unique_entry_count() <= merge_share_boundary_) {
                    current_node->right_node_->lock_exclusive();
                    const bool merged = current_node->right_node_->merge(current_node);
                    current_node->right_node_->unlock_exclusive();
                    if (!merged) {
                        release_locks_(modified_nodes);
                        parent_node->unlock_exclusive();
                        break;
                    }
                } else if (current_node->left_node_ &&
                           current_node->left_node_->unique_entry_count() <= merge_share_boundary_) {
                    current_node->left_node_->lock_exclusive();
                    const bool merged = current_node->left_node_->merge(current_node);
                    current_node->left_node_->unlock_exclusive();
                    if (!merged) {
                        release_locks_(modified_nodes);
                        parent_node->unlock_exclusive();
                        break;
                    }
                } else {
                    if (current_node->right_node_) {
                        current_node->right_node_->lock_exclusive();
                        current_node->balance(current_node->right_node_);
                        current_node->right_node_->unlock_exclusive();
                    } else {
                        current_node->left_node_->lock_exclusive();
                        current_node->balance(current_node->left_node_);
                        current_node->left_node_->unlock_exclusive();
                    }
                    release_locks_(modified_nodes);
                    parent_node->unlock_exclusive();
                    break;
                }

                if (current_node->is_leaf_node()) {
                    missed_ids_.push(static_cast<leaf_node_t*>(current_node)->segment_tree_id());
                    leaf_nodes_count_--;
                }
                static_cast<inner_node_t*>(parent_node)->remove(current_node);
                current_node = nullptr;
                if (parent_node->unique_entry_count() == 1) {
                    base_node_t* new_root = static_cast<inner_node_t*>(parent_node)->deinitialize();
                    delete parent_node;
                    root_ = new_root;
                    break;
                }

                if (modified_nodes.empty()) {
                    parent_node->unlock_exclusive();
                    break;
                }

                current_node = parent_node;
                if (!modified_nodes.empty()) {
                    parent_node = modified_nodes.back();
                    modified_nodes.pop_back();
                } else {
                    parent_node = nullptr;
                }
            }
            tree_mutex_.unlock();
        }

        if (current_node) {
            current_node->unlock_exclusive();
        }
        if (result) {
            item_count_ -= count_delta;
        }
        return result;
    }

    void btree_t::list_indices(std::vector<index_t>& result) {
        tree_mutex_.lock_shared();
        auto first_leaf = find_leaf_node_(std::numeric_limits<index_t>::min());
        if (!first_leaf) {
            tree_mutex_.unlock_shared();
            return;
        }

        first_leaf->unlock_shared();

        result.reserve(item_count_);
        while (first_leaf) {
            for (auto block = first_leaf->begin(); block != first_leaf->end(); block++) {
                const auto* blk = block.get();
                if (!blk) {
                    continue;
                }
                for (auto it = blk->begin(); it != blk->end(); it++) {
                    result.push_back(it->index);
                }
            }
            first_leaf = static_cast<leaf_node_t*>(first_leaf->right_node_);
        }

        tree_mutex_.unlock_shared();
        result.erase(std::unique(result.begin(), result.end()), result.end());
    }

    bool btree_t::flush() {
        if (load_refused_) {
            return false;
        }
        // An emptied tree MUST still be written, or the next load() resurrects every deleted key from stale metadata.
        if (leaf_nodes_count_ == 0) {
            std::filesystem::path empty_name = storage_directory_;
            empty_name /= std::filesystem::path(metadata_file_name_);
            size_t* empty_buffer = static_cast<size_t*>(resource_->try_allocate(METADATA_SIZE));
            if (empty_buffer == nullptr) {
                return false;
            }
            std::memset(static_cast<void*>(empty_buffer), 0, METADATA_SIZE);
            *empty_buffer = item_count_;
            *(empty_buffer + 1) = leaf_nodes_count_;
            bool empty_ok = true;
            std::unique_ptr<core::filesystem::file_handle_t> empty_file =
                open_file(fs_, empty_name, file_flags::WRITE | file_flags::FILE_CREATE);
            if (empty_file == nullptr) {
                empty_ok = false;
            } else {
                if (!empty_file->write(static_cast<void*>(empty_buffer), METADATA_SIZE, 0)) {
                    empty_ok = false;
                }
                if (!empty_file->sync()) {
                    empty_ok = false;
                }
            }
            resource_->deallocate(static_cast<void*>(empty_buffer), METADATA_SIZE);
            return empty_ok;
        }

        std::filesystem::path file_name = storage_directory_;
        file_name /= std::filesystem::path(metadata_file_name_);
        tree_mutex_.lock();

        base_node_t* current_node = root_;
        while (current_node->is_inner_node()) {
            current_node = static_cast<inner_node_t*>(current_node)->find_node(std::numeric_limits<index_t>::min());
        }

        leaf_node_t* first_leaf = static_cast<leaf_node_t*>(current_node);
        leaf_node_t* node = first_leaf;

        size_t* buffer = static_cast<size_t*>(resource_->try_allocate(METADATA_SIZE));
        if (buffer == nullptr) {
            tree_mutex_.unlock();
            return false;
        }
        std::memset(static_cast<void*>(buffer), 0, METADATA_SIZE);
        *buffer = item_count_;
        uint64_t* buffer_writer = reinterpret_cast<uint64_t*>(buffer + 2);
        // Bounds the id-writing loop below so a tree that outgrew MAX_LEAF_NODES doesn't write past the allocation.
        const uint64_t* const buffer_end =
            reinterpret_cast<const uint64_t*>(buffer) + (METADATA_SIZE / sizeof(uint64_t));
        const size_t leaf_ceiling = max_leaf_nodes();

        bool ok = true;
        size_t written_ids = 0;
        while (node) {
            ok = node->flush() && ok;
            if (written_ids == leaf_ceiling || buffer_writer == buffer_end) {
                // Reports not-durable rather than silently naming only the first leaves and dropping the rest.
                // TODO: grow the metadata file past one METADATA_SIZE region and lift the ceiling.
                ok = false;
                node = static_cast<leaf_node_t*>(node->right_node_);
                continue;
            }
            *buffer_writer = node->segment_tree_id();
            buffer_writer++;
            written_ids++;
            node = static_cast<leaf_node_t*>(node->right_node_);
        }
        // written_ids, not leaf_nodes_count_: the two agree only while nothing has gone wrong.
        *(buffer + 1) = written_ids;
        if (!ok) {
            // A named-but-missing leaf makes load() empty the WHOLE tree, so keep the last-good metadata instead.
            tree_mutex_.unlock();
            resource_->deallocate(static_cast<void*>(buffer), METADATA_SIZE);
            return false;
        }
        std::unique_ptr<core::filesystem::file_handle_t> file =
            open_file(fs_, file_name, file_flags::WRITE | file_flags::FILE_CREATE);
        if (file == nullptr) {
            ok = false;
        } else {
            if (!file->write(static_cast<void*>(buffer), METADATA_SIZE, 0)) {
                ok = false;
            }
            if (!file->sync()) {
                ok = false;
            }
        }

        tree_mutex_.unlock();
        resource_->deallocate(static_cast<void*>(buffer), METADATA_SIZE);
        return ok;
    }

    void btree_t::load() {
        std::filesystem::path file_name = storage_directory_ / std::filesystem::path(metadata_file_name_);
        if (!file_exists(fs_, file_name)) {
            return;
        }

        tree_mutex_.lock();
        if (root_) {
            delete root_;
            root_ = nullptr;
        }
        item_count_ = 0;
        leaf_nodes_count_ = 0;
        load_refused_ = true; // until the stored tree is rebuilt
        std::unique_ptr<core::filesystem::file_handle_t> file = open_file(fs_, file_name, file_flags::READ);
        if (file == nullptr) {
            failures_.report(load_failure_t::io_error);
            tree_mutex_.unlock();
            return;
        }
        size_t* buffer = static_cast<size_t*>(resource_->try_allocate(METADATA_SIZE));
        if (buffer == nullptr) {
            record_shortfall_(METADATA_SIZE);
            failures_.report(load_failure_t::out_of_memory);
            tree_mutex_.unlock();
            return;
        }
        std::memset(static_cast<void*>(buffer), 0, METADATA_SIZE);
        if (!file->read(static_cast<void*>(buffer), METADATA_SIZE, 0)) {
            failures_.report(load_failure_t::io_error);
            resource_->deallocate(static_cast<void*>(buffer), METADATA_SIZE);
            tree_mutex_.unlock();
            return;
        }

        const size_t stored_items = *buffer;
        const size_t stored_leaves = *(buffer + 1);
        if (stored_leaves > MAX_LEAF_NODES) {
            // A torn counter sizes an over-large read/allocation, so refuse it instead of risking std::bad_alloc.
            failures_.report(load_failure_t::data_corruption);
            resource_->deallocate(static_cast<void*>(buffer), METADATA_SIZE);
            tree_mutex_.unlock();
            return;
        }
        if (stored_leaves == 0) {
            load_refused_ = false;
            resource_->deallocate(static_cast<void*>(buffer), METADATA_SIZE);
            tree_mutex_.unlock();
            return;
        }
        uint64_t* buffer_reader = reinterpret_cast<uint64_t*>(buffer + 2);
        size_t inner_node_pack_size = (max_node_capacity_ + min_node_capacity_) / 2;

        // held while the tree is built
        core::pmr::budget_resource_t::reservation_t reservation;
        {
            size_t inner_nodes = 0;
            for (size_t layer_count = stored_leaves; layer_count > 1;) {
                size_t upper_layer_count = 0;
                for (size_t layer_index = 0; layer_index < layer_count; upper_layer_count++) {
                    layer_index = layer_count - layer_index >= inner_node_pack_size + min_node_capacity_
                                      ? layer_index + inner_node_pack_size
                                      : layer_count;
                }
                inner_nodes += upper_layer_count;
                layer_count = upper_layer_count;
            }
            size_t need = stored_leaves * sizeof(base_node_t*) + stored_leaves * segment_tree_t::header_size +
                          inner_nodes * inner_node_bytes_();
            reservation = resource_->try_reserve(need);
            if (!reservation) {
                record_shortfall_(need);
                failures_.report(load_failure_t::out_of_memory);
                resource_->deallocate(static_cast<void*>(buffer), METADATA_SIZE);
                tree_mutex_.unlock();
                return;
            }
        }

        base_node_t** nodes_layer =
            static_cast<base_node_t**>(resource_->try_allocate(stored_leaves * sizeof(base_node_t*)));
        if (nodes_layer == nullptr) {
            record_shortfall_(stored_leaves * sizeof(base_node_t*));
            failures_.report(load_failure_t::out_of_memory);
            resource_->deallocate(static_cast<void*>(buffer), METADATA_SIZE);
            tree_mutex_.unlock();
            return;
        }
        base_node_t* left_node = nullptr;
        std::vector<uint64_t> ids_; // will be used to restore missing_ids_
        ids_.reserve(stored_leaves);
        for (size_t i = 0; i < stored_leaves; i++) {
            uint64_t segment_tree_id = *buffer_reader;
            buffer_reader++;
            ids_.push_back(segment_tree_id);
            std::filesystem::path leaf_file_name = storage_directory_;
            leaf_file_name /= std::filesystem::path(std::string(segment_tree_name_) + std::to_string(segment_tree_id));
            if (!file_exists(fs_, leaf_file_name)) {
                // Opening empty here would silently drop every OTHER leaf's rows too (a SUBSET), so report it instead.
                failures_.report(load_failure_t::io_error);
                for (size_t j = 0; j < i; j++) {
                    delete *(nodes_layer + j);
                }
                resource_->deallocate(static_cast<void*>(nodes_layer), stored_leaves * sizeof(base_node_t*));
                resource_->deallocate(static_cast<void*>(buffer), METADATA_SIZE);
                tree_mutex_.unlock();
                return;
            }
            base_node_t* node = static_cast<base_node_t*>(new leaf_node_t(resource_,
                                                                          fs_,
                                                                          std::move(leaf_file_name),
                                                                          key_func_,
                                                                          segment_tree_id,
                                                                          min_node_capacity_,
                                                                          max_node_capacity_));

            static_cast<leaf_node_t*>(node)->set_failure_channel(&failures_);
            static_cast<leaf_node_t*>(node)->load();
            *(nodes_layer + i) = node;
            if (left_node) {
                left_node->right_node_ = node;
                node->left_node_ = left_node;
            }
            left_node = node;
        }

        size_t upper_layer_index = 0;
        size_t layer_index = 0;
        size_t layer_count = stored_leaves;
        left_node = nullptr;
        while (layer_count > 1) {
            while (layer_index < layer_count) {
                inner_node_t* node = new inner_node_t(resource_, min_node_capacity_, max_node_capacity_);
                if (layer_count - layer_index >= inner_node_pack_size + min_node_capacity_) {
                    node->build(nodes_layer + layer_index, inner_node_pack_size);
                    layer_index += inner_node_pack_size;
                } else {
                    node->build(nodes_layer + layer_index, layer_count - layer_index);
                    layer_index = layer_count;
                }

                if (left_node) {
                    left_node->right_node_ = static_cast<base_node_t*>(node);
                    node->left_node_ = left_node;
                }
                left_node = static_cast<base_node_t*>(node);
                *(nodes_layer + upper_layer_index) = node;
                upper_layer_index++;
            }
            layer_count = upper_layer_index;
            upper_layer_index = 0;
            layer_index = 0;
            left_node = nullptr;
        }

        root_ = *nodes_layer;
        item_count_ = stored_items;
        leaf_nodes_count_ = stored_leaves;
        load_refused_ = false;

        tree_mutex_.unlock();
        resource_->deallocate(static_cast<void*>(buffer), METADATA_SIZE);
        resource_->deallocate(static_cast<void*>(nodes_layer), stored_leaves * sizeof(base_node_t*));
    }

    bool btree_t::contains_index(const index_t& index) {
        tree_mutex_.lock_shared();
        bool exclusive = false;
        core::pmr::budget_resource_t::reservation_t reservation;
        auto node = find_leaf_node_for_read_(index, &exclusive, &reservation);
        bool result = false;
        if (node) {
            result = node->contains_index(index);
            unlock_leaf_(node, exclusive);
        }
        tree_mutex_.unlock_shared();
        return result;
    }

    bool btree_t::contains(const index_t& index, item_data item) {
        tree_mutex_.lock_shared();
        bool exclusive = false;
        core::pmr::budget_resource_t::reservation_t reservation;
        auto node = find_leaf_node_for_read_(index, &exclusive, &reservation);
        bool result = false;
        if (node) {
            result = node->contains(index, item);
            unlock_leaf_(node, exclusive);
        }
        tree_mutex_.unlock_shared();
        return result;
    }

    size_t btree_t::item_count(const index_t& index) {
        tree_mutex_.lock_shared();
        bool exclusive = false;
        core::pmr::budget_resource_t::reservation_t reservation;
        auto node = find_leaf_node_for_read_(index, &exclusive, &reservation);
        size_t result = 0;
        if (node) {
            result = node->item_count(index);
            unlock_leaf_(node, exclusive);
        }
        tree_mutex_.unlock_shared();
        return result;
    }

    btree_t::item_data btree_t::get_item(const index_t& index, size_t position) {
        tree_mutex_.lock_shared();
        bool exclusive = false;
        core::pmr::budget_resource_t::reservation_t reservation;
        auto node = find_leaf_node_for_read_(index, &exclusive, &reservation);
        item_data result = {nullptr, 0};
        if (node) {
            result = node->get_item(index, position);
            unlock_leaf_(node, exclusive);
        }
        tree_mutex_.unlock_shared();
        return result;
    }

    void btree_t::get_items(std::vector<item_data>& result, const index_t& index) {
        tree_mutex_.lock_shared();
        bool exclusive = false;
        core::pmr::budget_resource_t::reservation_t reservation;
        auto node = find_leaf_node_for_read_(index, &exclusive, &reservation);
        if (node) {
            node->get_items(result, index);
            unlock_leaf_(node, exclusive);
        }
        tree_mutex_.unlock_shared();
    }
    size_t btree_t::size() const { return item_count_; }

    size_t btree_t::unique_indices_count() {
        tree_mutex_.lock_shared();
        auto first_leaf = find_leaf_node_(std::numeric_limits<index_t>::min());
        if (!first_leaf) {
            tree_mutex_.unlock_shared();
            return 0;
        }

        first_leaf->unlock_shared();

        size_t result = 0;
        while (first_leaf) {
            result += first_leaf->unique_entry_count();
            first_leaf = static_cast<leaf_node_t*>(first_leaf->right_node_);
        }

        tree_mutex_.unlock_shared();
        return result;
    }

    btree_t::leaf_node_t* btree_t::find_leaf_node_(const index_t& index) {
        if (root_ == nullptr) {
            return nullptr;
        }

        base_node_t* current_node = root_;
        base_node_t* parent = nullptr;

        current_node->lock_shared();

        while (current_node->is_inner_node()) {
            if (parent) {
                parent->unlock_shared();
            }
            parent = current_node;
            current_node = static_cast<inner_node_t*>(current_node)->find_node(index);
            current_node->lock_shared();
        }

        if (parent) {
            parent->unlock_shared();
        }
        return static_cast<leaf_node_t*>(current_node);
    }

    btree_t::leaf_node_t* btree_t::find_leaf_node_exclusive_(const index_t& index) {
        if (root_ == nullptr) {
            return nullptr;
        }

        base_node_t* current_node = root_;
        base_node_t* parent = nullptr;

        while (current_node->is_inner_node()) {
            current_node->lock_shared();
            if (parent) {
                parent->unlock_shared();
            }
            parent = current_node;
            current_node = static_cast<inner_node_t*>(current_node)->find_node(index);
        }

        current_node->lock_exclusive();
        if (parent) {
            parent->unlock_shared();
        }
        return static_cast<leaf_node_t*>(current_node);
    }

    btree_t::leaf_node_t* btree_t::find_leaf_node_for_read_(const index_t& index,
                                                            bool* exclusive,
                                                            core::pmr::budget_resource_t::reservation_t* reservation) {
        *exclusive = false;
        leaf_node_t* leaf = find_leaf_node_(index);
        // the shared lock keeps it so: a load or an eviction needs the leaf exclusively
        if (leaf == nullptr || leaf->resident(index)) {
            return leaf;
        }
        leaf->unlock_shared();
        // a writer may split or merge the leaf between the two locks, so it is found again
        *exclusive = true;
        leaf = find_leaf_node_exclusive_(index);
        *reservation = reserve_(leaf->unloaded_bytes(index), leaf);
        if (!*reservation) {
            leaf->unlock_exclusive();
            return nullptr;
        }
        return leaf;
    }

    void btree_t::unlock_leaf_(leaf_node_t* leaf, bool exclusive) {
        if (exclusive) {
            leaf->unlock_exclusive();
        } else {
            leaf->unlock_shared();
        }
    }

    size_t btree_t::append_estimate_(const leaf_node_t* leaf, const index_t& index, item_data item) const {
        const size_t block = std::max({size_t{DEFAULT_BLOCK_SIZE}, leaf->largest_block(), block_for_item(item.size)});
        const size_t key = key_copy_bound(block, leaf->view_keyed() || index.is_view());
        // split_append: two new blocks
        // the target and both new blocks update their min/max
        return leaf->unloaded_bytes() + 2 * block + 6 * key;
    }

    size_t btree_t::leaf_split_estimate_(const leaf_node_t* leaf, const index_t& index, item_data item) const {
        const size_t block = std::max({size_t{DEFAULT_BLOCK_SIZE}, leaf->largest_block(), block_for_item(item.size)});
        const size_t key = key_copy_bound(block, leaf->view_keyed() || index.is_view());
        // the new leaf's header
        // split_uniques of the boundary block, both halves updating min/max.
        // Blocks moved whole bring their keys, and their loads are in the leaf's unloaded_bytes().
        return segment_tree_t::header_size + block + 4 * key;
    }

    size_t btree_t::remove_estimate_(const leaf_node_t* leaf, const index_t& index, bool restructures) const {
        size_t block = std::max(size_t{DEFAULT_BLOCK_SIZE}, leaf->largest_block());
        bool view = leaf->view_keyed() || index.is_view();
        size_t need = leaf->unloaded_bytes();
        size_t key_copies = 2;
        if (restructures) {
            // merge loads this leaf (counted above); balance may load the neighbour
            size_t neighbour_bytes = 0;
            for (const base_node_t* node : {leaf->left_node_, leaf->right_node_}) {
                if (node) {
                    const auto* neighbour = static_cast<const leaf_node_t*>(node);
                    neighbour_bytes = std::max(neighbour_bytes, neighbour->stored_bytes());
                    block = std::max(block, neighbour->largest_block());
                    view = view || neighbour->view_keyed();
                }
            }
            // + the split_uniques block of a balance
            need += neighbour_bytes + block;
            key_copies += 4;
        }
        return need + key_copies * key_copy_bound(block, view);
    }

    size_t btree_t::inner_splits_(const std::deque<base_node_t*>& locked_chain) const {
        size_t splits = 0;
        for (const base_node_t* node : locked_chain) {
            if (node->unique_entry_count() >= max_node_capacity_) {
                splits++;
            }
        }
        // only the chain's top can be both full and the root
        // anything above the chain was released not full
        if (!locked_chain.empty() && locked_chain.front() == root_ &&
            root_->unique_entry_count() >= max_node_capacity_) {
            splits++;
        }
        return splits;
    }

    size_t btree_t::inner_node_bytes_() const noexcept { return sizeof(base_node_t*) * max_node_capacity_; }

    core::pmr::budget_resource_t::reservation_t btree_t::reserve_(size_t bytes, const base_node_t* target) {
        // a busy leaf is in its operation's hands: skipped now, offloaded on a pass after that operation finishes
        auto evict = [](base_node_t* node) {
            if (node->try_lock_exclusive()) {
                static_cast<leaf_node_t*>(node)->evict();
                node->unlock_exclusive();
            }
        };
        for (;;) {
            uint64_t seen = resource_->releases();
            auto reservation = resource_->try_reserve(bytes);
            if (reservation) {
                return reservation;
            }
            if (target) {
                for (base_node_t* node = target->left_node_; node; node = node->left_node_) {
                    evict(node);
                    if ((reservation = resource_->try_reserve(bytes))) {
                        return reservation;
                    }
                }
                for (base_node_t* node = target->right_node_; node; node = node->right_node_) {
                    evict(node);
                    if ((reservation = resource_->try_reserve(bytes))) {
                        return reservation;
                    }
                }
            }
            if (resource_->reserved() == 0) {
                break; // no operation in flight: nothing will finish and free anything
            }
            resource_->wait_for_release(seen); // an operation finished; its blocks can be offloaded on the next pass
        }
        record_shortfall_(bytes);
        return core::pmr::budget_resource_t::reservation_t{};
    }

    void btree_t::record_shortfall_(size_t needed) noexcept {
        std::lock_guard guard(shortfall_mutex_);
        shortfall_ = memory_shortfall_t{needed, resource_->used(), resource_->reserved(), resource_->limit()};
    }

    void btree_t::release_locks_(std::deque<base_node_t*>& modified_nodes) const {
        while (!modified_nodes.empty()) {
            modified_nodes.back()->unlock_exclusive();
            modified_nodes.pop_back();
        }
    }

    uint64_t btree_t::get_unique_id_() {
        if (missed_ids_.empty()) {
            return leaf_nodes_count_;
        } else {
            uint64_t result = missed_ids_.front();
            missed_ids_.pop();
            return result;
        }
    }

} // namespace core::b_plus_tree