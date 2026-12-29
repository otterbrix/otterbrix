#pragma once

#include "kernel_executor.hpp"
#include "kernel_signature.hpp"

#include <components/types/types.hpp>
#include <core/pmr.hpp>
#include <cstdint>
#include <initializer_list>
#include <memory>
#include <memory_resource>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <vector>

namespace components::compute {
    class function;
    class vector_function;
    class aggregate_function;
    class expand_function;

    using function_ptr = core::pmr::polymorphic_unique_ptr<function>;

    [[nodiscard]] inline function_ptr no_function() noexcept {
        return {nullptr, core::pmr::polymorphic_deleter_t{nullptr, 0, 0}};
    }

    struct arity {
        size_t num_args;
        bool varargs;

        static arity unary();
        static arity binary();
        static arity ternary();
        static arity fixed_num(size_t num);
        static arity var_args(size_t min = 0);

    private:
        arity(size_t num_args, bool varargs);
    };

    struct function_doc {
        using allocator_type = std::pmr::polymorphic_allocator<>;

        explicit function_doc(std::pmr::memory_resource* resource);
        function_doc(std::pmr::memory_resource* resource,
                     std::string_view short_summary,
                     std::string_view description,
                     std::initializer_list<std::string_view> arg_names,
                     bool options_required);
        function_doc(const function_doc& other, const allocator_type& allocator);
        function_doc(const function_doc&) = delete;
        function_doc(function_doc&&) = default;
        function_doc& operator=(const function_doc&) = delete;
        function_doc& operator=(function_doc&&) = delete;

        std::pmr::string short_summary;
        std::pmr::string description;
        std::pmr::vector<std::pmr::string> arg_names;
        bool options_required;
    };

    class function_options {
    public:
        virtual ~function_options() = default;
    };

    class function_executor {
    public:
        virtual ~function_executor() = default;
        virtual core::error_t init(const function_options* options, exec_context_t& exec_ctx) = 0;

        virtual core::result_wrapper_t<datum_t> execute(const vector::data_chunk_t& args) = 0;
        virtual core::result_wrapper_t<datum_t> execute(const std::vector<vector::data_chunk_t>& inputs) = 0;

        // Aggregates only: fold a chunk into one accumulator per group, then emit one value per
        // group. The caller owns the accumulators and says how big one is by asking state_layout.
        virtual aggregate_state_layout_t state_layout() const = 0;
        virtual core::error_t
        update(const vector::data_chunk_t& args, core::span<const uint32_t> groups, aggregate_states_t states) = 0;
        virtual core::error_t
        finalize(aggregate_states_t states, uint64_t first, uint64_t count, vector::vector_t& output) = 0;
    };

    class function_visitor {
    public:
        virtual ~function_visitor() = default;

        virtual void visit(const vector_function& func) = 0;
        virtual void visit(const aggregate_function& func) = 0;
        virtual void visit(const expand_function& func) = 0;
    };

    template<typename T>
    requires std::is_move_constructible_v<T> class function_visitor_with_result : public function_visitor {
    public:
        T result;

    protected:
        function_visitor_with_result(T init)
            : result(std::move(init)) {}
    };

    // PostgreSQL's provolatile.
    enum class volatility_t : uint8_t
    {
        immutable,
        stable,
        volatile_
    };

    class function {
    public:
        function(const function&) = delete;
        function& operator=(const function&) = delete;
        virtual ~function() = default;

        std::string_view name() const noexcept { return name_; }
        const arity& fn_arity() const { return arity_; }
        volatility_t volatility() const noexcept { return volatility_; }
        const function_doc& doc() const { return doc_; }
        // The trailing parameters the executor binds and no call writes (catalog lists, the place's name): a pg_proc
        // row leaves them out.
        uint64_t bound_arguments() const noexcept { return bound_arguments_; }
        void set_bound_arguments(uint64_t count) noexcept { bound_arguments_ = count; }

        virtual size_t num_kernels() const = 0;
        virtual void accept_visitor(function_visitor& visitor) const = 0;

        // `ctx` is not optional: it names the memory resource everything below allocates
        // from. See the note over exec_context_t in kernel_utils.hpp for the cost of a default.
        virtual core::result_wrapper_t<datum_t>
        execute(const vector::data_chunk_t& args, const function_options* options, exec_context_t& ctx) const;

        virtual core::result_wrapper_t<datum_t> execute(const std::vector<vector::data_chunk_t>& args,
                                                        const function_options* options,
                                                        exec_context_t& ctx) const;

        const function_options* default_options() const;

        virtual core::result_wrapper_t<std::reference_wrapper<const compute_kernel>>
        dispatch_exact(std::pmr::memory_resource* resource,
                       const std::pmr::vector<types::complex_logical_type>& types) const;

        // By reference: the by-value parameter this replaced was copy-constructed from the
        // caller's lvalue, and std::pmr::vector copy does not inherit the source's allocator
        // (select_on_container_copy_construction returns the default resource) -- a stray
        // allocation on the process-global resource, for an argument the body never reads.
        virtual core::result_wrapper_t<std::unique_ptr<detail::kernel_executor_t>>
        get_best_executor(std::pmr::memory_resource* resource,
                          const std::pmr::vector<types::complex_logical_type>& types) const;

        // Use this over execute() when kernel state must stay accessible across calls; `ctx` is
        // mandatory, as above.
        [[nodiscard]] core::result_wrapper_t<std::unique_ptr<function_executor>>
        make_executor(std::pmr::memory_resource* resource,
                      std::pmr::vector<types::complex_logical_type> in_types,
                      const function_options* options,
                      exec_context_t& ctx) const;

        [[nodiscard]] virtual std::vector<kernel_signature_t> get_signatures() const;

        // Resolved as a capability (SUM/COUNT/MIN/MAX/AVG can combine partial results via a
        // fragment-merge kernel) rather than a hardcoded name list; vector/expand functions inherit
        // the false default, only algebraically-mergeable aggregates override it.
        [[nodiscard]] virtual bool is_mergeable() const { return false; }

        [[nodiscard]] virtual function_ptr get_copy(std::pmr::memory_resource* resource) const = 0;

    protected:
        function(std::pmr::memory_resource* resource,
                 std::string_view name,
                 arity fn_arity,
                 const function_doc& doc,
                 const function_options* default_options,
                 volatility_t volatility);
        function(std::pmr::memory_resource* resource, const function& other);

        std::pmr::string name_;
        arity arity_;
        function_doc doc_;
        const function_options* default_options_;
        volatility_t volatility_;
        uint64_t bound_arguments_{0};
    };

    using function_uid = size_t;
    constexpr inline size_t invalid_function_uid = std::numeric_limits<size_t>::max();
    // A function a view body was bound to: the function this process holds, and which of its kernel signatures.
    struct function_pin_t {
        function_uid uid{invalid_function_uid};
        size_t signature{0};
    };
    // The functions a call may reach (as a relation name): a bare call the built-ins (pg_catalog) and the
    // user functions of the session's schema, a qualified one those of its schema. The executor scopes every call
    // of a statement; an unscoped call reaches the built-ins only.
    struct function_scope_t {
        bool builtins{true};
        types::oid_t schema_oid{};
    };
    namespace detail {
        template<typename KernelType>
        class function_impl : public function {
        public:
            function_impl(std::pmr::memory_resource* resource,
                          std::string_view name,
                          arity fn_arity,
                          const function_doc& doc,
                          size_t available_kernel_slots,
                          volatility_t volatility)
                : function(resource, name, fn_arity, doc, nullptr, volatility)
                , kernel_slots_(available_kernel_slots)
                , kernels_(resource) {
                kernels_.reserve(kernel_slots_);
            }

            function_impl(std::pmr::memory_resource* resource, const function_impl& other)
                : function(resource, other)
                , kernel_slots_(other.kernel_slots_)
                , kernels_(resource) {
                kernels_.reserve(kernel_slots_);
                for (const auto& kernel : other.kernels_) {
                    kernels_.emplace_back(kernel);
                }
            }

            [[nodiscard]] std::vector<std::reference_wrapper<const KernelType>> kernels() const {
                std::vector<std::reference_wrapper<const KernelType>> out;
                out.reserve(kernels_.size());
                for (auto& k : kernels_) {
                    out.emplace_back(std::ref(k));
                }

                return out;
            }

            size_t num_kernels() const override { return kernels_.size(); }

            core::error_t add_kernel(std::pmr::memory_resource* resource, KernelType kernel) {
                if (kernels_.size() >= kernel_slots_) {
                    return core::error_t(core::error_code_t::internal_error,
                                         std::pmr::string{"Cannot append kernel: all " + std::to_string(kernel_slots_) +
                                                              " slots are taken!",
                                                          resource});
                }

                size_t input_sz = kernel.signature().input_types.size();
                if (!arity_.varargs && input_sz != arity_.num_args) {
                    return core::error_t(core::error_code_t::internal_error,
                                         std::pmr::string{"Cannot append kernel: arity mismatch, function requires " +
                                                              std::to_string(arity_.num_args) +
                                                              " args, while kernel: " + std::to_string(input_sz),
                                                          resource});
                }

                kernels_.emplace_back(std::move(kernel));
                return core::error_t::no_error();
            }

            [[nodiscard]] std::vector<kernel_signature_t> get_signatures() const override;

        protected:
            size_t kernel_slots_;
            std::pmr::vector<KernelType> kernels_;
        };

        template<typename KernelType>
        [[nodiscard]] std::vector<kernel_signature_t> function_impl<KernelType>::get_signatures() const {
            std::vector<kernel_signature_t> result;
            result.reserve(kernels_.size());
            for (const auto& kernel : kernels_) {
                result.emplace_back(kernel.signature());
            }
            return result;
        }

        class kernel_nth_visitor : public function_visitor_with_result<const compute_kernel*> {
        public:
            kernel_nth_visitor(size_t n);

            void visit(const vector_function& func) override;
            void visit(const aggregate_function& func) override;
            void visit(const expand_function& func) override;

        private:
            size_t nth_;
        };

        class kernel_executor_visitor
            : public function_visitor_with_result<std::unique_ptr<detail::kernel_executor_t>> {
        public:
            // The resource the caller resolved the executor with: the built executor keeps it so
            // that a refusal raised before init() still has a real resource to word itself with.
            explicit kernel_executor_visitor(std::pmr::memory_resource* resource);

            void visit(const vector_function& func) override;
            void visit(const aggregate_function& func) override;
            void visit(const expand_function& func) override;

        private:
            std::pmr::memory_resource* resource_;
        };

        const compute_kernel* dispatch_exact_impl(const function& func,
                                                  const std::pmr::vector<types::complex_logical_type>&);
    } // namespace detail

    class vector_function : public detail::function_impl<vector_kernel> {
    public:
        vector_function(std::pmr::memory_resource* resource,
                        std::string_view name,
                        arity fn_arity,
                        const function_doc& doc,
                        size_t available_kernel_slots,
                        volatility_t volatility);
        vector_function(std::pmr::memory_resource* resource, const vector_function& other);
        void accept_visitor(function_visitor& visitor) const override;

        [[nodiscard]] function_ptr get_copy(std::pmr::memory_resource* resource) const override;
    };

    class aggregate_function : public detail::function_impl<aggregate_kernel> {
    public:
        aggregate_function(std::pmr::memory_resource* resource,
                           std::string_view name,
                           arity fn_arity,
                           const function_doc& doc,
                           size_t available_kernel_slots,
                           bool mergeable,
                           volatility_t volatility);
        aggregate_function(std::pmr::memory_resource* resource, const aggregate_function& other);
        void accept_visitor(function_visitor& visitor) const override;

        [[nodiscard]] bool is_mergeable() const override { return mergeable_; }

        [[nodiscard]] function_ptr get_copy(std::pmr::memory_resource* resource) const override;

    private:
        bool mergeable_;
    };

    class expand_function : public detail::function_impl<expand_kernel> {
    public:
        expand_function(std::pmr::memory_resource* resource,
                        std::string_view name,
                        arity fn_arity,
                        const function_doc& doc,
                        size_t available_kernel_slots,
                        volatility_t volatility);
        expand_function(std::pmr::memory_resource* resource, const expand_function& other);
        void accept_visitor(function_visitor& visitor) const override;

        [[nodiscard]] function_ptr get_copy(std::pmr::memory_resource* resource) const override;
    };

    // Owned by one actor: the dispatcher holds the engine's master, every executor its own copy.
    class function_registry_t {
    public:
        explicit function_registry_t(std::pmr::memory_resource* resource);
        // Every function copied onto `resource`, under the uid and in the schema it has here.
        function_registry_t(const function_registry_t& other, std::pmr::memory_resource* resource);

        [[nodiscard]] core::result_wrapper_t<function_uid> add_function(function_ptr function);
        // A uid no function of this registry has nor will be given by add_function: the uid
        // add_function_with_uid adds a function under later.
        [[nodiscard]] function_uid reserve_uid() noexcept { return current_uid_++; }
        // Used when the canonical UID was chosen by the executors' copies, so the dispatcher's master
        // names a function by the same uid they do.
        [[nodiscard]] core::result_wrapper_t<function_uid> add_function_with_uid(function_uid uid,
                                                                                 function_ptr function);
        // Registration order must match the function's DEFAULT_FUNCTIONS row exactly: a
        // missed/misordered add would otherwise shift the uid table and serve the wrong
        // function silently. Any mismatch poisons the whole registry instead (poison_builtins_).
        void add_builtin(function_ptr function);
        // no_error() when builtin registration succeeded (or has not run).
        [[nodiscard]] const core::error_t& builtin_registration_error() const noexcept;
        function* get_function(function_uid uid) const;
        [[nodiscard]] std::vector<std::pair<std::string, function_uid>> get_functions() const;
        [[nodiscard]] std::pmr::vector<function_uid> find_functions(std::string_view name) const;
        // The user function `name` of the schema `schema_oid` with a signature these inputs match,
        // invalid_function_uid when there is none.
        [[nodiscard]] function_uid find_overload(std::string_view name,
                                                 const std::pmr::vector<types::complex_logical_type>& inputs,
                                                 types::oid_t schema_oid) const;

        // The schema (pg_namespace oid) a user function was registered in; 0 for a built-in.
        void set_schema(function_uid uid, types::oid_t schema_oid);
        [[nodiscard]] types::oid_t schema_of(function_uid uid) const noexcept;
        // Whether `scope` reaches the function `uid`.
        [[nodiscard]] bool reaches(const function_scope_t& scope, function_uid uid) const noexcept;

        // Remove a function by uid (DROP FUNCTION / unregister_udf path). No-op if uid not present.
        bool remove_function(function_uid uid);

        std::pmr::memory_resource* resource() const noexcept;

    private:
        // Record the first builtin-registration failure and drop every function
        // so a shifted table can never be served. See add_builtin.
        void poison_builtins_(core::error_t error);

        std::pmr::memory_resource* resource_;
        std::pmr::unordered_map<function_uid, function_ptr> functions_;
        std::pmr::unordered_map<function_uid, types::oid_t> schemas_;
        function_uid current_uid_{0};
        core::error_t builtin_error_{core::error_t::no_error()};
    };

    // WARNING: array size, names order, uid and signatures has to be the same as in register_default_functions()
    // TODO: could be constexpr after C++20
    // TODO: initialize DEFAULT_FUNCTIONS with register_default_functions() call
    static const std::array<std::pair<std::string, function_uid>, 252> DEFAULT_FUNCTIONS{
        std::pair<std::string, function_uid>{"sum", 0},
        std::pair<std::string, function_uid>{"min", 1},
        std::pair<std::string, function_uid>{"max", 2},
        std::pair<std::string, function_uid>{"count", 3},
        std::pair<std::string, function_uid>{"avg", 4},
        std::pair<std::string, function_uid>{"substring", 5},
        std::pair<std::string, function_uid>{"length", 6},
        std::pair<std::string, function_uid>{"regexp_replace", 7},
        std::pair<std::string, function_uid>{"regexp_like", 8},
        std::pair<std::string, function_uid>{"upper", 9},
        std::pair<std::string, function_uid>{"lower", 10},
        std::pair<std::string, function_uid>{"generate_series", 11},
        std::pair<std::string, function_uid>{"abs", 12},
        std::pair<std::string, function_uid>{"pow", 13},
        std::pair<std::string, function_uid>{"sqrt", 14},
        std::pair<std::string, function_uid>{"cbrt", 15},
        std::pair<std::string, function_uid>{"factorial", 16},
        std::pair<std::string, function_uid>{"like_match", 17},
        std::pair<std::string, function_uid>{"current_database", 18},
        std::pair<std::string, function_uid>{"current_schema", 19},
        std::pair<std::string, function_uid>{"current_connection", 20},
        std::pair<std::string, function_uid>{"current_setting", 21},
        std::pair<std::string, function_uid>{"set_config", 22},
        std::pair<std::string, function_uid>{"boolean_test", 23},
        std::pair<std::string, function_uid>{"convert_tz", 24},
        std::pair<std::string, function_uid>{"timezone", 25},
        std::pair<std::string, function_uid>{"date_trunc", 26},
        std::pair<std::string, function_uid>{"date_part", 27},
        std::pair<std::string, function_uid>{"timezone", 28},
        std::pair<std::string, function_uid>{"format_type", 29},
        std::pair<std::string, function_uid>{"btrim", 30},
        std::pair<std::string, function_uid>{"ltrim", 31},
        std::pair<std::string, function_uid>{"rtrim", 32},
        std::pair<std::string, function_uid>{"lpad", 33},
        std::pair<std::string, function_uid>{"rpad", 34},
        std::pair<std::string, function_uid>{"repeat", 35},
        std::pair<std::string, function_uid>{"replace", 36},
        std::pair<std::string, function_uid>{"reverse", 37},
        std::pair<std::string, function_uid>{"translate", 38},
        std::pair<std::string, function_uid>{"overlay", 39},
        std::pair<std::string, function_uid>{"initcap", 40},
        std::pair<std::string, function_uid>{"substr", 41},
        std::pair<std::string, function_uid>{"left", 42},
        std::pair<std::string, function_uid>{"right", 43},
        std::pair<std::string, function_uid>{"position", 44},
        std::pair<std::string, function_uid>{"strpos", 45},
        std::pair<std::string, function_uid>{"split_part", 46},
        std::pair<std::string, function_uid>{"starts_with", 47},
        std::pair<std::string, function_uid>{"char_length", 48},
        std::pair<std::string, function_uid>{"character_length", 49},
        std::pair<std::string, function_uid>{"octet_length", 50},
        std::pair<std::string, function_uid>{"bit_length", 51},
        std::pair<std::string, function_uid>{"ascii", 52},
        std::pair<std::string, function_uid>{"chr", 53},
        std::pair<std::string, function_uid>{"unistr", 54},
        std::pair<std::string, function_uid>{"md5", 55},
        std::pair<std::string, function_uid>{"to_hex", 56},
        std::pair<std::string, function_uid>{"to_oct", 57},
        std::pair<std::string, function_uid>{"to_bin", 58},
        std::pair<std::string, function_uid>{"quote_literal", 59},
        std::pair<std::string, function_uid>{"quote_nullable", 60},
        std::pair<std::string, function_uid>{"regexp_count", 61},
        std::pair<std::string, function_uid>{"regexp_instr", 62},
        std::pair<std::string, function_uid>{"regexp_substr", 63},
        std::pair<std::string, function_uid>{"concat", 64},
        std::pair<std::string, function_uid>{"concat_ws", 65},
        std::pair<std::string, function_uid>{"format", 66},
        std::pair<std::string, function_uid>{"quote_ident", 67},
        std::pair<std::string, function_uid>{"regexp_match", 68},
        std::pair<std::string, function_uid>{"regexp_split_to_array", 69},
        std::pair<std::string, function_uid>{"string_to_array", 70},
        std::pair<std::string, function_uid>{"parse_ident", 71},
        std::pair<std::string, function_uid>{"pg_client_encoding", 72},
        std::pair<std::string, function_uid>{"regexp_matches", 73},
        std::pair<std::string, function_uid>{"regexp_split_to_table", 74},
        std::pair<std::string, function_uid>{"string_to_table", 75},
        std::pair<std::string, function_uid>{"textcat", 76},
        std::pair<std::string, function_uid>{"power", 77},
        std::pair<std::string, function_uid>{"ceil", 78},
        std::pair<std::string, function_uid>{"ceiling", 79},
        std::pair<std::string, function_uid>{"floor", 80},
        std::pair<std::string, function_uid>{"round", 81},
        std::pair<std::string, function_uid>{"trunc", 82},
        std::pair<std::string, function_uid>{"sign", 83},
        std::pair<std::string, function_uid>{"mod", 84},
        std::pair<std::string, function_uid>{"div", 85},
        std::pair<std::string, function_uid>{"exp", 86},
        std::pair<std::string, function_uid>{"ln", 87},
        std::pair<std::string, function_uid>{"log10", 88},
        std::pair<std::string, function_uid>{"log", 89},
        std::pair<std::string, function_uid>{"pi", 90},
        std::pair<std::string, function_uid>{"degrees", 91},
        std::pair<std::string, function_uid>{"radians", 92},
        std::pair<std::string, function_uid>{"gcd", 93},
        std::pair<std::string, function_uid>{"lcm", 94},
        std::pair<std::string, function_uid>{"scale", 95},
        std::pair<std::string, function_uid>{"min_scale", 96},
        std::pair<std::string, function_uid>{"width_bucket", 97},
        std::pair<std::string, function_uid>{"erf", 98},
        std::pair<std::string, function_uid>{"erfc", 99},
        std::pair<std::string, function_uid>{"gamma", 100},
        std::pair<std::string, function_uid>{"lgamma", 101},
        std::pair<std::string, function_uid>{"random", 102},
        std::pair<std::string, function_uid>{"random_normal", 103},
        std::pair<std::string, function_uid>{"sin", 104},
        std::pair<std::string, function_uid>{"cos", 105},
        std::pair<std::string, function_uid>{"tan", 106},
        std::pair<std::string, function_uid>{"cot", 107},
        std::pair<std::string, function_uid>{"asin", 108},
        std::pair<std::string, function_uid>{"acos", 109},
        std::pair<std::string, function_uid>{"atan", 110},
        std::pair<std::string, function_uid>{"atan2", 111},
        std::pair<std::string, function_uid>{"sind", 112},
        std::pair<std::string, function_uid>{"cosd", 113},
        std::pair<std::string, function_uid>{"tand", 114},
        std::pair<std::string, function_uid>{"cotd", 115},
        std::pair<std::string, function_uid>{"asind", 116},
        std::pair<std::string, function_uid>{"acosd", 117},
        std::pair<std::string, function_uid>{"atand", 118},
        std::pair<std::string, function_uid>{"atan2d", 119},
        std::pair<std::string, function_uid>{"sinh", 120},
        std::pair<std::string, function_uid>{"cosh", 121},
        std::pair<std::string, function_uid>{"tanh", 122},
        std::pair<std::string, function_uid>{"asinh", 123},
        std::pair<std::string, function_uid>{"acosh", 124},
        std::pair<std::string, function_uid>{"atanh", 125},
        std::pair<std::string, function_uid>{"any_value", 126},
        std::pair<std::string, function_uid>{"bool_and", 127},
        std::pair<std::string, function_uid>{"bool_or", 128},
        std::pair<std::string, function_uid>{"every", 129},
        std::pair<std::string, function_uid>{"bit_and", 130},
        std::pair<std::string, function_uid>{"bit_or", 131},
        std::pair<std::string, function_uid>{"bit_xor", 132},
        std::pair<std::string, function_uid>{"string_agg", 133},
        std::pair<std::string, function_uid>{"array_agg", 134},
        std::pair<std::string, function_uid>{"var_pop", 135},
        std::pair<std::string, function_uid>{"var_samp", 136},
        std::pair<std::string, function_uid>{"variance", 137},
        std::pair<std::string, function_uid>{"stddev_pop", 138},
        std::pair<std::string, function_uid>{"stddev_samp", 139},
        std::pair<std::string, function_uid>{"stddev", 140},
        std::pair<std::string, function_uid>{"covar_pop", 141},
        std::pair<std::string, function_uid>{"covar_samp", 142},
        std::pair<std::string, function_uid>{"corr", 143},
        std::pair<std::string, function_uid>{"regr_count", 144},
        std::pair<std::string, function_uid>{"regr_avgx", 145},
        std::pair<std::string, function_uid>{"regr_avgy", 146},
        std::pair<std::string, function_uid>{"regr_sxx", 147},
        std::pair<std::string, function_uid>{"regr_syy", 148},
        std::pair<std::string, function_uid>{"regr_sxy", 149},
        std::pair<std::string, function_uid>{"regr_slope", 150},
        std::pair<std::string, function_uid>{"regr_intercept", 151},
        std::pair<std::string, function_uid>{"regr_r2", 152},
        std::pair<std::string, function_uid>{"now", 153},
        std::pair<std::string, function_uid>{"transaction_timestamp", 154},
        std::pair<std::string, function_uid>{"statement_timestamp", 155},
        std::pair<std::string, function_uid>{"clock_timestamp", 156},
        std::pair<std::string, function_uid>{"timeofday", 157},
        std::pair<std::string, function_uid>{"current_date", 158},
        std::pair<std::string, function_uid>{"current_time", 159},
        std::pair<std::string, function_uid>{"current_timestamp", 160},
        std::pair<std::string, function_uid>{"localtime", 161},
        std::pair<std::string, function_uid>{"localtimestamp", 162},
        std::pair<std::string, function_uid>{"timezone", 163},
        std::pair<std::string, function_uid>{"make_date", 164},
        std::pair<std::string, function_uid>{"make_time", 165},
        std::pair<std::string, function_uid>{"make_timestamp", 166},
        std::pair<std::string, function_uid>{"make_timestamptz", 167},
        std::pair<std::string, function_uid>{"make_interval", 168},
        std::pair<std::string, function_uid>{"to_timestamp", 169},
        std::pair<std::string, function_uid>{"age", 170},
        std::pair<std::string, function_uid>{"date_add", 171},
        std::pair<std::string, function_uid>{"date_subtract", 172},
        std::pair<std::string, function_uid>{"date_bin", 173},
        std::pair<std::string, function_uid>{"isfinite", 174},
        std::pair<std::string, function_uid>{"justify_days", 175},
        std::pair<std::string, function_uid>{"justify_hours", 176},
        std::pair<std::string, function_uid>{"justify_interval", 177},
        std::pair<std::string, function_uid>{"overlaps", 178},
        std::pair<std::string, function_uid>{"to_char", 179},
        std::pair<std::string, function_uid>{"to_date", 180},
        std::pair<std::string, function_uid>{"to_timestamp", 181},
        std::pair<std::string, function_uid>{"to_number", 182},
        std::pair<std::string, function_uid>{"array_append", 183},
        std::pair<std::string, function_uid>{"array_cat", 184},
        std::pair<std::string, function_uid>{"array_dims", 185},
        std::pair<std::string, function_uid>{"array_fill", 186},
        std::pair<std::string, function_uid>{"array_length", 187},
        std::pair<std::string, function_uid>{"array_lower", 188},
        std::pair<std::string, function_uid>{"array_ndims", 189},
        std::pair<std::string, function_uid>{"array_position", 190},
        std::pair<std::string, function_uid>{"array_positions", 191},
        std::pair<std::string, function_uid>{"array_prepend", 192},
        std::pair<std::string, function_uid>{"array_remove", 193},
        std::pair<std::string, function_uid>{"array_replace", 194},
        std::pair<std::string, function_uid>{"array_reverse", 195},
        std::pair<std::string, function_uid>{"array_sample", 196},
        std::pair<std::string, function_uid>{"array_shuffle", 197},
        std::pair<std::string, function_uid>{"array_sort", 198},
        std::pair<std::string, function_uid>{"array_to_string", 199},
        std::pair<std::string, function_uid>{"array_upper", 200},
        std::pair<std::string, function_uid>{"cardinality", 201},
        std::pair<std::string, function_uid>{"trim_array", 202},
        std::pair<std::string, function_uid>{"unnest", 203},
        std::pair<std::string, function_uid>{"num_nonnulls", 204},
        std::pair<std::string, function_uid>{"num_nulls", 205},
        std::pair<std::string, function_uid>{"is_distinct_from", 206},
        std::pair<std::string, function_uid>{"enum_first", 207},
        std::pair<std::string, function_uid>{"enum_last", 208},
        std::pair<std::string, function_uid>{"enum_range", 209},
        std::pair<std::string, function_uid>{"array_construct", 210},
        std::pair<std::string, function_uid>{"current_user", 211},
        std::pair<std::string, function_uid>{"has_schema_privilege", 212},
        std::pair<std::string, function_uid>{"has_table_privilege", 213},
        std::pair<std::string, function_uid>{"has_any_column_privilege", 214},
        std::pair<std::string, function_uid>{"pg_get_expr", 215},
        std::pair<std::string, function_uid>{"regclassin", 216},
        std::pair<std::string, function_uid>{"regclassout", 217},
        std::pair<std::string, function_uid>{"regtypein", 218},
        std::pair<std::string, function_uid>{"regtypeout", 219},
        std::pair<std::string, function_uid>{"regnamespacein", 220},
        std::pair<std::string, function_uid>{"regnamespaceout", 221},
        std::pair<std::string, function_uid>{"to_regclass", 222},
        std::pair<std::string, function_uid>{"to_regtype", 223},
        std::pair<std::string, function_uid>{"to_regnamespace", 224},
        std::pair<std::string, function_uid>{"pg_typeof", 225},
        std::pair<std::string, function_uid>{"regrolein", 226},
        std::pair<std::string, function_uid>{"regroleout", 227},
        std::pair<std::string, function_uid>{"to_regrole", 228},
        std::pair<std::string, function_uid>{"regprocin", 229},
        std::pair<std::string, function_uid>{"regprocout", 230},
        std::pair<std::string, function_uid>{"to_regproc", 231},
        std::pair<std::string, function_uid>{"regprocedurein", 232},
        std::pair<std::string, function_uid>{"regprocedureout", 233},
        std::pair<std::string, function_uid>{"to_regprocedure", 234},
        std::pair<std::string, function_uid>{"pg_get_constraintdef", 235},
        std::pair<std::string, function_uid>{"pg_get_indexdef", 236},
        std::pair<std::string, function_uid>{"pg_get_viewdef", 237},
        std::pair<std::string, function_uid>{"pg_current_xact_id", 238},
        std::pair<std::string, function_uid>{"txid_current", 239},
        std::pair<std::string, function_uid>{"pg_relation_size", 240},
        std::pair<std::string, function_uid>{"pg_table_size", 241},
        std::pair<std::string, function_uid>{"pg_indexes_size", 242},
        std::pair<std::string, function_uid>{"pg_total_relation_size", 243},
        std::pair<std::string, function_uid>{"pg_size_pretty", 244},
        std::pair<std::string, function_uid>{"pg_stat_get_live_tuples", 245},
        std::pair<std::string, function_uid>{"pg_stat_get_dead_tuples", 246},
        std::pair<std::string, function_uid>{"gen_random_uuid", 247},
        std::pair<std::string, function_uid>{"uuidv4", 248},
        std::pair<std::string, function_uid>{"uuidv7", 249},
        std::pair<std::string, function_uid>{"uuid_extract_version", 250},
        std::pair<std::string, function_uid>{"uuid_extract_timestamp", 251}};

    inline bool is_builtin(function_uid uid) noexcept { return uid < DEFAULT_FUNCTIONS.size(); }

    inline constexpr function_uid like_match_uid = 17;
    inline constexpr std::string_view like_match_name = "like_match";
    // boolean_test(value, test): what x IS [NOT] TRUE / FALSE / UNKNOWN lower to (PostgreSQL 18 BooleanTest).
    inline constexpr function_uid boolean_test_uid = 23;
    inline constexpr std::string_view boolean_test_name = "boolean_test";
    // is_distinct_from(left, right): what x IS [NOT] DISTINCT FROM lowers to; never NULL.
    inline constexpr function_uid is_distinct_from_uid = 206;
    inline constexpr std::string_view is_distinct_from_name = "is_distinct_from";
    // ARRAY[...] of an element computed per row.
    inline constexpr function_uid array_construct_uid = 210;
    inline constexpr std::string_view array_construct_name = "array_construct";
    inline bool is_internal(function_uid uid) noexcept {
        return uid == like_match_uid || uid == boolean_test_uid || uid == is_distinct_from_uid ||
               uid == array_construct_uid;
    }

    // The test boolean_test applies; never NULL, whatever the value.
    enum class boolean_test_t : std::uint8_t
    {
        is_true,
        is_not_true,
        is_false,
        is_not_false,
        is_unknown,
        is_not_unknown
    };

    // Goes through add_builtin, which pins uids to DEFAULT_FUNCTIONS and poisons the registry on
    // mismatch; check builtin_registration_error() for the outcome.
    void register_default_functions(function_registry_t& registry);
    // Ordered stages of register_default_functions -- never call standalone: on a fresh
    // registry a stage's functions would land below their DEFAULT_FUNCTIONS uids and
    // add_builtin would poison the registry.
    void register_string_functions(function_registry_t& registry);
    void register_expand_functions(function_registry_t& registry);
    void register_math_functions(function_registry_t& registry);
    void register_internal_functions(function_registry_t& registry);
    void register_place_functions(function_registry_t& registry);
    void register_setting_functions(function_registry_t& registry);
    void register_boolean_test_function(function_registry_t& registry);
    void register_datetime_functions(function_registry_t& registry);
    void register_catalog_functions(function_registry_t& registry);
    void register_reg_type_functions(function_registry_t& registry);
    void register_definition_functions(function_registry_t& registry);
    void register_engine_state_functions(function_registry_t& registry);
    void register_text_functions(function_registry_t& registry);
    void register_numeric_functions(function_registry_t& registry);
    void register_aggregate_functions(function_registry_t& registry);
    void register_clock_functions(function_registry_t& registry);
    void register_formatting_functions(function_registry_t& registry);
    void register_array_functions(function_registry_t& registry);
    void register_comparison_functions(function_registry_t& registry);
    void register_enum_functions(function_registry_t& registry);
    void register_array_construct(function_registry_t& registry);
    void register_pg_compat_functions(function_registry_t& registry);
    void register_uuid_functions(function_registry_t& registry);

    // current_database() / current_schema() / current_connection(): the executor reads the session's place from
    // the catalog and binds its name (NULL when it is gone; current_connection: '' for a local place) as the one
    // argument; the function answers it.
    inline constexpr std::string_view current_database_name = "current_database";
    inline constexpr std::string_view current_schema_name = "current_schema";
    inline constexpr std::string_view current_connection_name = "current_connection";

    // current_setting(name [, missing_ok]) / set_config(name, value, is_local): the executor reads the setting as the
    // statement has it (set_config: the value it sets) and binds it as the one argument; the function answers it.
    inline constexpr std::string_view current_setting_name = "current_setting";
    inline constexpr std::string_view set_config_name = "set_config";

    // format_type(type_oid, typmod): the executor binds the types the place sees (the type_names resolve) as three
    // more arguments — their oids, their names, the element type of each array — and the function names the oid.
    inline constexpr std::string_view format_type_name = "format_type";

    // A reg* value's input and output, and to_reg*: the executor binds the relations / types / schemas the place sees
    // (the type_names resolve) as five more arguments — oids, names, schema names, search path ranks, array element
    // types — and validation lowers a cast between text and a reg* type into them.
    inline constexpr std::string_view regclassin_name = "regclassin";
    inline constexpr std::string_view regclassout_name = "regclassout";
    inline constexpr std::string_view regtypein_name = "regtypein";
    inline constexpr std::string_view regtypeout_name = "regtypeout";
    inline constexpr std::string_view regnamespacein_name = "regnamespacein";
    inline constexpr std::string_view regnamespaceout_name = "regnamespaceout";
    inline constexpr std::string_view to_regclass_name = "to_regclass";
    inline constexpr std::string_view to_regtype_name = "to_regtype";
    inline constexpr std::string_view to_regnamespace_name = "to_regnamespace";
    inline constexpr std::string_view regrolein_name = "regrolein";
    inline constexpr std::string_view regroleout_name = "regroleout";
    inline constexpr std::string_view to_regrole_name = "to_regrole";
    inline constexpr std::string_view regprocin_name = "regprocin";
    inline constexpr std::string_view regprocout_name = "regprocout";
    inline constexpr std::string_view to_regproc_name = "to_regproc";
    inline constexpr std::string_view regprocedurein_name = "regprocedurein";
    inline constexpr std::string_view regprocedureout_name = "regprocedureout";
    inline constexpr std::string_view to_regprocedure_name = "to_regprocedure";
    inline constexpr std::string_view pg_typeof_name = "pg_typeof";

    // pg_get_constraintdef(oid, pretty), pg_get_indexdef(oid, column, pretty) and pg_get_viewdef(oid, pretty): the
    // executor binds the definitions of the constraints, indexes and views the place sees (the type_names resolve) as
    // more arguments, and the function answers the oid's.
    inline constexpr std::string_view pg_get_constraintdef_name = "pg_get_constraintdef";
    inline constexpr std::string_view pg_get_indexdef_name = "pg_get_indexdef";
    inline constexpr std::string_view pg_get_viewdef_name = "pg_get_viewdef";
    inline constexpr std::string_view pg_current_xact_id_name = "pg_current_xact_id";
    inline constexpr std::string_view txid_current_name = "txid_current";
    inline constexpr std::string_view pg_relation_size_name = "pg_relation_size";
    inline constexpr std::string_view pg_table_size_name = "pg_table_size";
    inline constexpr std::string_view pg_indexes_size_name = "pg_indexes_size";
    inline constexpr std::string_view pg_total_relation_size_name = "pg_total_relation_size";
    inline constexpr std::string_view pg_size_pretty_name = "pg_size_pretty";
    inline constexpr std::string_view pg_stat_get_live_tuples_name = "pg_stat_get_live_tuples";
    inline constexpr std::string_view pg_stat_get_dead_tuples_name = "pg_stat_get_dead_tuples";

} // namespace components::compute
