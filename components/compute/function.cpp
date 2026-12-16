#include "function.hpp"

#include <core/pmr.hpp>

#include <algorithm>
#include <optional>

using namespace components::vector;
using namespace components::types;

namespace components::compute {
    arity::arity(size_t num_args, bool varargs)
        : num_args(num_args)
        , varargs(varargs) {}

    arity arity::unary() { return {1, false}; }
    arity arity::binary() { return {2, false}; }
    arity arity::ternary() { return {3, false}; }
    arity arity::fixed_num(size_t num) { return {num, false}; }
    arity arity::var_args(size_t min) { return {min, true}; }

    function_doc::function_doc(std::pmr::memory_resource* resource)
        : short_summary(resource)
        , description(resource)
        , arg_names(resource)
        , options_required(false) {}

    function_doc::function_doc(std::pmr::memory_resource* resource,
                               std::string_view short_summary,
                               std::string_view description,
                               std::initializer_list<std::string_view> arg_names,
                               bool options_required)
        : short_summary(short_summary, resource)
        , description(description, resource)
        , arg_names(arg_names.begin(), arg_names.end(), resource)
        , options_required(options_required) {}

    function_doc::function_doc(const function_doc& other, const allocator_type& allocator)
        : short_summary(other.short_summary, allocator)
        , description(other.description, allocator)
        , arg_names(other.arg_names, allocator)
        , options_required(other.options_required) {}

    function::function(std::pmr::memory_resource* resource,
                       std::string_view name,
                       arity fn_arity,
                       const function_doc& doc,
                       const function_options* default_options,
                       volatility_t volatility)
        : name_(name, resource)
        , arity_(fn_arity)
        , doc_(doc, resource)
        , default_options_(default_options)
        , volatility_(volatility) {}

    function::function(std::pmr::memory_resource* resource, const function& other)
        : name_(other.name_, resource)
        , arity_(other.arity_)
        , doc_(other.doc_, resource)
        , default_options_(other.default_options_)
        , volatility_(other.volatility_)
        , bound_arguments_(other.bound_arguments_) {}

    core::result_wrapper_t<std::reference_wrapper<const compute_kernel>>
    function::dispatch_exact(std::pmr::memory_resource* resource,
                             const std::pmr::vector<complex_logical_type>& types) const {
        if (!arity_.varargs && arity_.num_args != types.size()) {
            return core::error_t(core::error_code_t::internal_error,

                                 std::pmr::string{"Arity mismatch", resource});
        }

        auto* kernel = detail::dispatch_exact_impl(*this, types);
        if (!kernel) {
            return core::error_t(core::error_code_t::internal_error,

                                 std::pmr::string{"No matching kernel", resource});
        }

        return std::ref(*kernel);
    }

    // function_executor_impl_t owns kernel_executor_t & corresponding kernel_ctx.
    // same as with kernel_executor_impl, init() MUST be called before execute()
    class function_executor_impl_t : public function_executor {
    public:
        function_executor_impl_t(std::pmr::vector<complex_logical_type> in_types,
                                 const compute_kernel& kernel,
                                 std::unique_ptr<detail::kernel_executor_t> executor,
                                 const function& func)
            : in_types_(std::move(in_types))
            , kernel_(kernel)
            , kernel_ctx_()
            , executor_(std::move(executor))
            , func_(func)
            , state_() {}

        core::error_t init(const function_options* options, exec_context_t& exec_ctx) override {
            kernel_ctx_ = kernel_context{exec_ctx, kernel_};
            return init_kernel(options);
        }

        core::error_t check_args(std::pmr::memory_resource* resource,
                                 const std::pmr::vector<types::complex_logical_type>& types) {
            if (types.size() != in_types_.size()) {
                return core::error_t(core::error_code_t::internal_error,

                                     std::pmr::string{"Invalid argument count", resource});
            }

            for (size_t i = 0; i < types.size(); ++i) {
                if (types[i].type() != in_types_[i].type()) {
                    return core::error_t(core::error_code_t::internal_error,

                                         std::pmr::string{"Type mismatch", resource});
                }
            }

            return core::error_t::no_error();
        }

        core::error_t check_args(std::pmr::memory_resource* resource, const data_chunk_t& args) {
            return check_args(resource, args.types());
        }

        core::error_t check_args(std::pmr::memory_resource* resource, const std::vector<data_chunk_t>& args) {
            auto types = args.front().types();
            if (auto st = check_args(resource, types); st.contains_error()) {
                return st;
            }

            // all batches must have same types
            for (auto it = ++args.begin(); it != args.end(); ++it) {
                if (types != it->types()) {
                    return core::error_t(core::error_code_t::internal_error,

                                         std::pmr::string{"Type mismatch", resource});
                }
            }

            return core::error_t::no_error();
        }

        core::result_wrapper_t<datum_t> execute(const data_chunk_t& args) override {
            if (auto st = check_init(); st.contains_error()) {
                return st;
            }
            return executor_->execute(args);
        }

        core::result_wrapper_t<datum_t> execute(const std::vector<data_chunk_t>& inputs) override {
            if (auto st = check_init(); st.contains_error()) {
                return st;
            }
            return executor_->execute(inputs);
        }

        aggregate_state_layout_t state_layout() const override { return executor_->state_layout(); }

        core::error_t
        update(const data_chunk_t& args, core::span<const uint32_t> groups, aggregate_states_t states) override {
            if (auto st = check_init(); st.contains_error()) {
                return st;
            }
            if (auto st = check_args(kernel_ctx_->exec_context().resource(), args); st.contains_error()) {
                return st;
            }
            return executor_->update(args, groups, states);
        }

        core::error_t finalize(aggregate_states_t states, uint64_t first, uint64_t count, vector_t& output) override {
            if (auto st = check_init(); st.contains_error()) {
                return st;
            }
            return executor_->finalize(states, first, count, output);
        }

        static core::result_wrapper_t<function_executor_impl_t>
        get_best_function_executor(std::pmr::memory_resource* resource,
                                   std::pmr::vector<complex_logical_type> in_types,
                                   const function& func) {
            auto kernel_st = func.dispatch_exact(resource, in_types);
            if (kernel_st.has_error()) {
                return kernel_st.convert_error<function_executor_impl_t>();
            }

            auto exec_st = func.get_best_executor(resource, in_types);
            if (exec_st.has_error()) {
                return exec_st.convert_error<function_executor_impl_t>();
            }

            // dispatch_exact checks for nullptr, can safely dereference and take const&
            return function_executor_impl_t(std::move(in_types),
                                            kernel_st.value().get(),
                                            std::move(exec_st.value()),
                                            func);
        }

    private:
        core::error_t check_init() {
            if (!kernel_ctx_) {
                // NO IMPLICIT INIT: every in-tree caller inits before use, so this is
                // a caller bug, not papered over with a process-global arena.
                return core::error_t(core::error_code_t::internal_error,
                                     std::pmr::string{"function executor used before init(): "
                                                      "no execution context was ever supplied",
                                                      in_types_.get_allocator().resource()});
            }

            return core::error_t::no_error();
        }

        core::error_t init_kernel(const function_options* options) {
            if (func_.doc().options_required && !options && !func_.default_options()) {
                std::pmr::string what{"Function ", kernel_ctx_->exec_context().resource()};
                what += func_.name();
                what += " cannot be executed without options";
                return core::error_t(core::error_code_t::internal_error, std::move(what));
            }

            if (!options) {
                options = func_.default_options();
            }

            if (auto state = kernel_.init(*kernel_ctx_, {kernel_, in_types_, options}); !state.has_error()) {
                state_ = std::move(state.value());
                kernel_ctx_->set_state(state_.get());
            } else {
                return state.error();
            }

            return executor_->init(*kernel_ctx_, {kernel_, in_types_, options});
        }

        std::pmr::vector<complex_logical_type> in_types_;
        const compute_kernel& kernel_;
        std::optional<kernel_context> kernel_ctx_;
        std::unique_ptr<detail::kernel_executor_t> executor_;
        const function& func_;
        kernel_state_ptr state_;
    };

    core::result_wrapper_t<std::unique_ptr<function_executor>>
    function::make_executor(std::pmr::memory_resource* resource,
                            std::pmr::vector<complex_logical_type> in_types,
                            const function_options* options,
                            exec_context_t& ctx) const {
        auto resolved = function_executor_impl_t::get_best_function_executor(resource, std::move(in_types), *this);
        if (resolved.has_error()) {
            return resolved.convert_error<std::unique_ptr<function_executor>>();
        }
        auto owned = std::make_unique<function_executor_impl_t>(std::move(resolved.value()));
        if (auto error = owned->init(options, ctx); error.contains_error()) {
            return error;
        }
        return std::unique_ptr<function_executor>(std::move(owned));
    }

    core::result_wrapper_t<std::unique_ptr<detail::kernel_executor_t>>
    function::get_best_executor(std::pmr::memory_resource* resource,
                                const std::pmr::vector<complex_logical_type>&) const {
        detail::kernel_executor_visitor vis(resource);
        accept_visitor(vis);

        if (!vis.result) {
            return core::error_t(core::error_code_t::internal_error,

                                 std::pmr::string{"Unsupported function kind", resource});
        }

        return std::move(vis.result);
    }
    std::vector<kernel_signature_t> function::get_signatures() const { return {}; }

    core::result_wrapper_t<datum_t>
    function::execute(const data_chunk_t& args, const function_options* options, exec_context_t& ctx) const {
        auto fn_exec = function_executor_impl_t::get_best_function_executor(ctx.resource(), args.types(), *this);
        if (fn_exec.has_error()) {
            return fn_exec.convert_error<datum_t>();
        }

        if (auto st = fn_exec.value().check_args(ctx.resource(), args); st.contains_error()) {
            return st;
        }

        if (auto st = fn_exec.value().init(options, ctx); st.contains_error()) {
            return st;
        } else {
            return fn_exec.value().execute(args);
        }
    }

    core::result_wrapper_t<datum_t> function::execute(const std::vector<data_chunk_t>& args,
                                                      const function_options* options,
                                                      exec_context_t& ctx) const {
        if (args.empty()) {
            return core::error_t(core::error_code_t::internal_error,

                                 std::pmr::string{"Execution batch cannot be empty!", ctx.resource()});
        }

        auto fn_exec =
            function_executor_impl_t::get_best_function_executor(ctx.resource(), args.front().types(), *this);
        if (fn_exec.has_error()) {
            return fn_exec.convert_error<datum_t>();
        }

        if (auto st = fn_exec.value().check_args(ctx.resource(), args); st.contains_error()) {
            return st;
        }

        if (auto st = fn_exec.value().init(options, ctx); st.contains_error()) {
            return st;
        } else {
            return fn_exec.value().execute(args);
        }
    }

    const function_options* function::default_options() const { return default_options_; }

    vector_function::vector_function(std::pmr::memory_resource* resource,
                                     std::string_view name,
                                     arity fn_arity,
                                     const function_doc& doc,
                                     size_t available_kernel_slots,
                                     volatility_t volatility)
        : function_impl<vector_kernel>(resource, name, fn_arity, doc, available_kernel_slots, volatility) {}

    vector_function::vector_function(std::pmr::memory_resource* resource, const vector_function& other)
        : function_impl<vector_kernel>(resource, other) {}

    void vector_function::accept_visitor(compute::function_visitor& visitor) const { visitor.visit(*this); }

    function_ptr vector_function::get_copy(std::pmr::memory_resource* resource) const {
        return core::pmr::make_polymorphic_unique<vector_function>(resource, *this);
    }

    aggregate_function::aggregate_function(std::pmr::memory_resource* resource,
                                           std::string_view name,
                                           arity fn_arity,
                                           const function_doc& doc,
                                           size_t available_kernel_slots,
                                           bool mergeable,
                                           volatility_t volatility)
        : function_impl<aggregate_kernel>(resource, name, fn_arity, doc, available_kernel_slots, volatility)
        , mergeable_(mergeable) {}

    aggregate_function::aggregate_function(std::pmr::memory_resource* resource, const aggregate_function& other)
        : function_impl<aggregate_kernel>(resource, other)
        , mergeable_(other.mergeable_) {}

    void aggregate_function::accept_visitor(compute::function_visitor& visitor) const { visitor.visit(*this); }

    function_ptr aggregate_function::get_copy(std::pmr::memory_resource* resource) const {
        return core::pmr::make_polymorphic_unique<aggregate_function>(resource, *this);
    }

    expand_function::expand_function(std::pmr::memory_resource* resource,
                                     std::string_view name,
                                     arity fn_arity,
                                     const function_doc& doc,
                                     size_t available_kernel_slots,
                                     volatility_t volatility)
        : function_impl<expand_kernel>(resource, name, fn_arity, doc, available_kernel_slots, volatility) {}

    expand_function::expand_function(std::pmr::memory_resource* resource, const expand_function& other)
        : function_impl<expand_kernel>(resource, other) {}

    void expand_function::accept_visitor(function_visitor& visitor) const { visitor.visit(*this); }

    function_ptr expand_function::get_copy(std::pmr::memory_resource* resource) const {
        return core::pmr::make_polymorphic_unique<expand_function>(resource, *this);
    }

    function_registry_t::function_registry_t(std::pmr::memory_resource* resource)
        : resource_(resource)
        , functions_(resource_)
        , schemas_(resource_) {}

    function_registry_t::function_registry_t(const function_registry_t& other, std::pmr::memory_resource* resource)
        : resource_(resource)
        , functions_(resource_)
        , schemas_(other.schemas_.begin(), other.schemas_.end(), other.schemas_.size(), resource_)
        , current_uid_(other.current_uid_)
        , builtin_error_(core::error_on(resource_, other.builtin_error_)) {
        functions_.reserve(other.functions_.size());
        for (const auto& [uid, function] : other.functions_) {
            functions_.emplace(uid, function->get_copy(resource_));
        }
    }

    core::result_wrapper_t<function_uid> function_registry_t::add_function(function_ptr function) {
        if (builtin_error_.contains_error()) {
            // Poisoned: a broken builtin table must stay empty (see add_builtin).
            return core::error_on(resource_, builtin_error_);
        }
        if (!function) {
            return core::error_t(core::error_code_t::internal_error,
                                 std::pmr::string{"Cannot add null function", resource_});
        }

        auto uid = current_uid_++;
        functions_.insert_or_assign(uid, std::move(function));
        return uid;
    }

    core::result_wrapper_t<function_uid> function_registry_t::add_function_with_uid(function_uid uid,
                                                                                    function_ptr function) {
        if (builtin_error_.contains_error()) {
            // Poisoned: a broken builtin table must stay empty (see add_builtin).
            return core::error_on(resource_, builtin_error_);
        }
        if (!function) {
            return core::error_t(core::error_code_t::internal_error,
                                 std::pmr::string{"Cannot add null function", resource_});
        }
        functions_.insert_or_assign(uid, std::move(function));
        // Keep the auto-increment counter past any caller-stamped UID so future
        // add_function() calls won't collide with already-registered entries.
        if (uid >= current_uid_) {
            current_uid_ = uid + 1;
        }
        return uid;
    }

    function* function_registry_t::get_function(function_uid uid) const {
        auto it = functions_.find(uid);
        if (it == functions_.end()) {
            return nullptr;
        }

        return it->second.get();
    }

    bool function_registry_t::remove_function(function_uid uid) {
        schemas_.erase(uid);
        return functions_.erase(uid) > 0;
    }

    void function_registry_t::set_schema(function_uid uid, types::oid_t schema_oid) { schemas_[uid] = schema_oid; }

    types::oid_t function_registry_t::schema_of(function_uid uid) const noexcept {
        const auto it = schemas_.find(uid);
        return it == schemas_.end() ? types::oid_t{} : it->second;
    }

    bool function_registry_t::reaches(const function_scope_t& scope, function_uid uid) const noexcept {
        if (is_builtin(uid)) {
            return scope.builtins;
        }
        return scope.schema_oid != types::oid_t{} && schema_of(uid) == scope.schema_oid;
    }

    function_uid function_registry_t::find_overload(std::string_view name,
                                                    const std::pmr::vector<types::complex_logical_type>& inputs,
                                                    types::oid_t schema_oid) const {
        for (const auto& [uid, func] : functions_) {
            if (is_builtin(uid) || !func || func->name() != name || schema_of(uid) != schema_oid) {
                continue;
            }
            for (const auto& sig : func->get_signatures()) {
                if (sig.matches_inputs(inputs)) {
                    return uid;
                }
            }
        }
        return invalid_function_uid;
    }

    std::vector<std::pair<std::string, function_uid>> function_registry_t::get_functions() const {
        std::vector<std::pair<std::string, function_uid>> result;
        result.reserve(functions_.size());
        for (const auto& [uid, func] : functions_) {
            result.emplace_back(func->name(), uid);
        }
        return result;
    }

    std::pmr::vector<function_uid> function_registry_t::find_functions(std::string_view name) const {
        std::pmr::vector<function_uid> result{resource_};
        for (const auto& [uid, func] : functions_) {
            if (func->name() == name) {
                result.push_back(uid);
            }
        }
        return result;
    }

    std::pmr::memory_resource* function_registry_t::resource() const noexcept { return resource_; }

    void function_registry_t::add_builtin(function_ptr function) {
        if (builtin_error_.contains_error()) {
            return; // already poisoned; the FIRST failure is the one reported
        }
        if (!function) {
            poison_builtins_(core::error_t(core::error_code_t::internal_error,
                                           std::pmr::string{"builtin registration handed a null function", resource_}));
            return;
        }
        const auto& name = function->name();
        // A name may have several builtins (overloads of different volatility): the row is the one of this name at
        // the uid the function is about to take.
        const auto* row = std::find_if(DEFAULT_FUNCTIONS.begin(), DEFAULT_FUNCTIONS.end(), [&](const auto& entry) {
            return entry.first == name && entry.second == current_uid_;
        });
        if (row == DEFAULT_FUNCTIONS.end()) {
            std::pmr::string what{"builtin '", resource_};
            what += std::pmr::string{name, resource_};
            what += "' has no DEFAULT_FUNCTIONS row at uid ";
            what += std::pmr::string{std::to_string(current_uid_), resource_};
            what += "; the whole uid table is shifted";
            poison_builtins_(core::error_t(core::error_code_t::internal_error, std::move(what)));
            return;
        }
        auto added = add_function(std::move(function));
        if (added.has_error()) {
            poison_builtins_(core::error_on(resource_, added.error()));
            return;
        }
        if (added.value() != row->second) {
            std::pmr::string what{"builtin '", resource_};
            what += std::pmr::string{name, resource_};
            what += "' landed on uid ";
            what += std::pmr::string{std::to_string(added.value()), resource_};
            what += " instead of ";
            what += std::pmr::string{std::to_string(row->second), resource_};
            what += "; the whole uid table is shifted";
            poison_builtins_(core::error_t(core::error_code_t::internal_error, std::move(what)));
        }
    }

    const core::error_t& function_registry_t::builtin_registration_error() const noexcept { return builtin_error_; }

    void function_registry_t::poison_builtins_(core::error_t error) {
        builtin_error_ = std::move(error);
        functions_.clear();
    }

    namespace detail {
        kernel_nth_visitor::kernel_nth_visitor(size_t n)
            : function_visitor_with_result<const compute_kernel*>(nullptr)
            , nth_(n) {}

        void kernel_nth_visitor::visit(const compute::vector_function& func) { result = &func.kernels()[nth_].get(); }

        void kernel_nth_visitor::visit(const compute::aggregate_function& func) {
            result = &func.kernels()[nth_].get();
        }

        void kernel_nth_visitor::visit(const expand_function& func) { result = &func.kernels()[nth_].get(); }

        kernel_executor_visitor::kernel_executor_visitor(std::pmr::memory_resource* resource)
            : function_visitor_with_result<std::unique_ptr<detail::kernel_executor_t>>(nullptr)
            , resource_(resource) {}

        void kernel_executor_visitor::visit(const compute::vector_function&) {
            result = detail::kernel_executor_t::make_vector(resource_);
        }

        void kernel_executor_visitor::visit(const compute::aggregate_function&) {
            result = detail::kernel_executor_t::make_aggregate(resource_);
        }

        void kernel_executor_visitor::visit(const expand_function&) {}

        const compute_kernel* dispatch_exact_impl(const function& func,
                                                  const std::pmr::vector<complex_logical_type>& in_types) {
            for (size_t i = 0; i < func.num_kernels(); ++i) {
                kernel_nth_visitor vis(i);
                func.accept_visitor(vis);

                if (const compute_kernel* k = vis.result; k && k->signature().matches_inputs(in_types)) {
                    return k;
                }
            }

            return nullptr;
        }
    } // namespace detail
} // namespace components::compute
