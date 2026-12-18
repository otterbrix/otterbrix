#include <catch2/catch_test_macros.hpp>
#include <components/compute/function.hpp>
#include <components/vector/operations/apply_quantified.hpp>
#include <core/pmr.hpp>

#include <optional>

#if defined(__unix__) || defined(__APPLE__)
#include <csignal>
#include <sys/wait.h>
#include <unistd.h>
#endif

using namespace components::compute;
using namespace components::types;
using namespace components::vector;

constexpr int MAGIC_MULTIPLIER = 1234;
static const auto TEST_ERROR = core::error_t(core::error_code_t::internal_error, std::pmr::string{"error!"});

struct test_options : function_options {
    int multiplier;
};

struct counters : kernel_state {
    int multiplier = 0;
    int exec_called = 0;
};

static core::result_wrapper_t<kernel_state_ptr> vector_init(kernel_context&, kernel_init_args args) {
    auto* opts = static_cast<const test_options*>(args.options);
    REQUIRE(opts != nullptr);

    auto c = std::make_unique<counters>();
    c->multiplier = opts->multiplier;
    return c;
}

static core::error_t vector_exec(kernel_context& ctx, const data_chunk_t& in, vector_t& out) {
    auto* c = static_cast<counters*>(ctx.state());
    c->exec_called++;

    for (size_t i = 0; i < in.data.size(); ++i) {
        auto cnt = in.data[0].data<int>()[i] * c->multiplier;
        out.set_value(i, cnt);
    }
    return core::error_t::no_error();
}

static core::error_t vector_finalize(kernel_context& ctx, data_chunk_t&) {
    auto* c = static_cast<counters*>(ctx.state());
    REQUIRE(c->exec_called);
    REQUIRE(c->multiplier == MAGIC_MULTIPLIER);
    return core::error_t::no_error();
}

struct agg_counter {
    int value{10};
};

static aggregate_state_layout_t agg_layout(const std::pmr::vector<complex_logical_type>&) {
    return aggregate_state_of<agg_counter>();
}

static core::error_t
agg_update(kernel_context&, const data_chunk_t& in, core::span<const uint32_t> groups, aggregate_states_t states) {
    for (size_t i = 0; i < in.size(); ++i) {
        states.at<agg_counter>(groups[i]).value += in.data[0].data<int>()[i];
    }
    return core::error_t::no_error();
}

static core::error_t
agg_finalize(kernel_context&, aggregate_states_t states, uint64_t first, uint64_t count, vector_t& out) {
    for (uint64_t row = 0; row < count; ++row) {
        out.data<int>()[row] = states.at<agg_counter>(first + row).value;
    }
    return core::error_t::no_error();
}

static core::error_t vector_exec_fail(kernel_context&, const data_chunk_t&, vector_t&) { return TEST_ERROR; }

static core::error_t
agg_update_fail(kernel_context&, const data_chunk_t&, core::span<const uint32_t>, aggregate_states_t) {
    return TEST_ERROR;
}

// Drives an aggregate the way the engine does: reserve the accumulators, fold the chunks, then
// emit one value per group.
static core::result_wrapper_t<std::pmr::vector<int>> run_aggregate(std::pmr::memory_resource* resource,
                                                                   const aggregate_function& fn,
                                                                   const std::vector<data_chunk_t>& chunks,
                                                                   const std::vector<std::vector<uint32_t>>& groups,
                                                                   uint64_t group_count) {
    std::pmr::vector<complex_logical_type> in_types(resource);
    in_types.emplace_back(logical_type::INTEGER);
    exec_context_t ctx(resource);
    auto executor = fn.make_executor(resource, in_types, nullptr, ctx);
    if (executor.has_error()) {
        return executor.error();
    }
    aggregate_state_arena_t arena(resource, executor.value()->state_layout());
    arena.reserve(group_count);
    for (size_t chunk = 0; chunk < chunks.size(); chunk++) {
        if (auto error =
                executor.value()->update(chunks[chunk], {groups[chunk].data(), groups[chunk].size()}, arena.states());
            error.contains_error()) {
            return error;
        }
    }
    vector_t out(resource, logical_type::INTEGER, group_count);
    if (auto error = executor.value()->finalize(arena.states(), 0, group_count, out); error.contains_error()) {
        return error;
    }
    std::pmr::vector<int> values(resource);
    for (uint64_t group = 0; group < group_count; group++) {
        values.push_back(out.data<int>()[group]);
    }
    return values;
}

// A plain elementwise kernel: no options, no init, no finalize. The kernels above carry all
// three, so this one covers the bare vector_kernel shape a scalar function actually uses.
static core::error_t vec_double(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
    const auto* source = inputs.data[0].data<int>();
    auto* destination = output.data<int>();
    for (uint64_t row = 0; row < inputs.size(); ++row) {
        destination[row] = source[row] * 2;
    }
    return core::error_t::no_error();
}

inline function_doc function_doc_with_options(std::pmr::memory_resource* resource) {
    return function_doc{resource, "", "", {}, true};
}

TEST_CASE("components::compute::vector::single") {
    core::pmr::otterbrix_resource resource;
    exec_context_t ctx(&resource);
    test_options opts;
    opts.multiplier = MAGIC_MULTIPLIER;

    auto fn = core::pmr::make_polymorphic_unique<vector_function>(&resource,
                                                                  "vec_test",
                                                                  arity::unary(),
                                                                  function_doc_with_options(&resource),
                                                                  size_t{1},
                                                                  components::compute::volatility_t::volatile_);

    kernel_signature_t sig(function_type_t::vector,
                           {parameter_type::exact(logical_type::INTEGER)},
                           {output_type::fixed(logical_type::INTEGER)});
    vector_kernel k(std::move(sig), vector_exec, vector_init, vector_finalize);
    REQUIRE_FALSE(fn->add_kernel(&resource, std::move(k)).contains_error());

    data_chunk_t chunk(&resource, {logical_type::INTEGER});
    chunk.set_value(0, 0, 10);
    chunk.set_cardinality(1);

    auto res = fn->execute(chunk, &opts, ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data[0].data<int>()[0] == MAGIC_MULTIPLIER * 10);
}

TEST_CASE("components::compute::vector::batch") {
    core::pmr::otterbrix_resource resource;
    exec_context_t ctx(&resource);
    test_options opts;
    opts.multiplier = MAGIC_MULTIPLIER;

    auto fn = core::pmr::make_polymorphic_unique<vector_function>(&resource,
                                                                  "vec_batch",
                                                                  arity::unary(),
                                                                  function_doc_with_options(&resource),
                                                                  size_t{1},
                                                                  components::compute::volatility_t::volatile_);

    kernel_signature_t sig(function_type_t::vector,
                           {parameter_type::exact(logical_type::INTEGER)},
                           {output_type::fixed(logical_type::INTEGER)});
    vector_kernel k(std::move(sig), vector_exec, vector_init, vector_finalize);
    REQUIRE_FALSE(fn->add_kernel(&resource, std::move(k)).contains_error());

    data_chunk_t c1(&resource, {logical_type::INTEGER});
    c1.set_value(0, 0, 1);
    c1.set_cardinality(1);

    data_chunk_t c2(&resource, {logical_type::INTEGER});
    c2.set_value(0, 0, 10);
    c2.set_cardinality(1);

    std::vector<data_chunk_t> batch;
    batch.emplace_back(std::move(c1));
    batch.emplace_back(std::move(c2));

    auto res = fn->execute(batch, &opts, ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data.size() == 2);
    REQUIRE(res.value().data[0].data<int>()[0] == MAGIC_MULTIPLIER);
    REQUIRE(res.value().data[1].data<int>()[0] == MAGIC_MULTIPLIER * 10);
}

TEST_CASE("components::compute::vector::output_resolver_refusal_reaches_the_caller") {
    core::pmr::otterbrix_resource resource;
    exec_context_t ctx(&resource);
    test_options opts;
    opts.multiplier = MAGIC_MULTIPLIER;

    auto fn = core::pmr::make_polymorphic_unique<vector_function>(&resource,
                                                                  "vec_bad_output",
                                                                  arity::unary(),
                                                                  function_doc_with_options(&resource),
                                                                  size_t{1},
                                                                  components::compute::volatility_t::volatile_);

    kernel_signature_t sig(
        function_type_t::vector,
        {parameter_type::exact(logical_type::INTEGER)},
        {output_type::computed(
            [](std::pmr::memory_resource* r, const std::pmr::vector<fixed_t>&) -> core::result_wrapper_t<fixed_t> {
                return core::error_t(core::error_code_t::internal_error,
                                     std::pmr::string{"output type cannot be resolved", r});
            })});
    vector_kernel k(std::move(sig), vector_exec, vector_init, vector_finalize);
    REQUIRE_FALSE(fn->add_kernel(&resource, std::move(k)).contains_error());

    CHECK(fn->make_executor(&resource, {logical_type::INTEGER}, &opts, ctx).has_error());
}

static data_chunk_t two_ints(std::pmr::memory_resource* resource, int first, int second) {
    data_chunk_t chunk(resource, {logical_type::INTEGER}, 2);
    chunk.set_value(0, 0, first);
    chunk.set_value(0, 1, second);
    chunk.set_cardinality(2);
    return chunk;
}

static core::pmr::polymorphic_unique_ptr<aggregate_function>
counting_aggregate(std::pmr::memory_resource* resource,
                   const std::string& name,
                   aggregate_update_fn update = agg_update) {
    auto fn = core::pmr::make_polymorphic_unique<aggregate_function>(resource,
                                                                     name,
                                                                     arity::unary(),
                                                                     function_doc{resource},
                                                                     size_t{1},
                                                                     false,
                                                                     components::compute::volatility_t::volatile_);
    kernel_signature_t sig(function_type_t::aggregate,
                           {parameter_type::exact(logical_type::INTEGER)},
                           {output_type::fixed(logical_type::INTEGER)});
    aggregate_kernel k(std::move(sig), agg_layout, update, agg_finalize);
    REQUIRE_FALSE(fn->add_kernel(resource, std::move(k)).contains_error());
    return fn;
}

TEST_CASE("components::compute::aggregate::single") {
    core::pmr::otterbrix_resource resource;
    auto fn = counting_aggregate(&resource, "agg_single");

    std::vector<data_chunk_t> chunks;
    chunks.emplace_back(two_ints(&resource, 2, 3));

    auto res = run_aggregate(&resource, *fn, chunks, {{0, 0}}, 1);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value()[0] == 15);
}

TEST_CASE("components::compute::aggregate::batch") {
    core::pmr::otterbrix_resource resource;
    auto fn = counting_aggregate(&resource, "agg_batch");

    // One group fed by two chunks: the accumulator survives between them.
    std::vector<data_chunk_t> chunks;
    chunks.emplace_back(two_ints(&resource, 1, 2));
    chunks.emplace_back(two_ints(&resource, 3, 4));

    auto res = run_aggregate(&resource, *fn, chunks, {{0, 0}, {0, 0}}, 1);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value()[0] == 20);
}

TEST_CASE("components::compute::aggregate::per_group") {
    core::pmr::otterbrix_resource resource;
    auto fn = counting_aggregate(&resource, "agg_per_group");

    // Rows of one chunk scatter into different accumulators, and a group discovered in the
    // second chunk keeps accumulating into its own.
    std::vector<data_chunk_t> chunks;
    chunks.emplace_back(two_ints(&resource, 1, 2));
    chunks.emplace_back(two_ints(&resource, 3, 4));

    auto res = run_aggregate(&resource, *fn, chunks, {{0, 1}, {1, 0}}, 2);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().size() == 2);
    REQUIRE(res.value()[0] == 15);
    REQUIRE(res.value()[1] == 15);
}

#if defined(__unix__) || defined(__APPLE__)
TEST_CASE("components::compute::aggregate::a_kernel_without_its_functions_aborts") {
    kernel_signature_t sig(function_type_t::aggregate,
                           {parameter_type::exact(logical_type::INTEGER)},
                           {output_type::fixed(logical_type::INTEGER)});

    const pid_t child = ::fork();
    REQUIRE(child >= 0);
    if (child == 0) {
        ::signal(SIGABRT, SIG_DFL);
        aggregate_kernel k(std::move(sig), nullptr, nullptr, nullptr);
        ::_exit(0);
    }
    int status = 0;
    REQUIRE(::waitpid(child, &status, 0) == child);
    INFO("wait status " << status);
    REQUIRE(WIFSIGNALED(status));
    CHECK(WTERMSIG(status) == SIGABRT);
}
#endif

TEST_CASE("components::compute::vector::plain::chunk") {
    core::pmr::otterbrix_resource resource;
    exec_context_t ctx(&resource);
    auto fn = core::pmr::make_polymorphic_unique<vector_function>(&resource,
                                                                  "plain_chunk",
                                                                  arity::unary(),
                                                                  function_doc{&resource},
                                                                  size_t{1},
                                                                  components::compute::volatility_t::volatile_);

    kernel_signature_t sig(function_type_t::vector,
                           {parameter_type::exact(logical_type::INTEGER)},
                           {output_type::fixed(logical_type::INTEGER)});
    vector_kernel k(std::move(sig), vec_double);
    REQUIRE_FALSE(fn->add_kernel(&resource, std::move(k)).contains_error());

    data_chunk_t chunk(&resource, {logical_type::INTEGER}, 3);
    chunk.set_value(0, 0, 1);
    chunk.set_value(0, 1, 2);
    chunk.set_value(0, 2, 3);
    chunk.set_cardinality(3);

    auto res = fn->execute(chunk, nullptr, ctx);
    REQUIRE_FALSE(res.has_error());
    auto& out = res.value();
    REQUIRE(out.size() == 3);
    REQUIRE(out.data[0].data<int>()[0] == 2);
    REQUIRE(out.data[0].data<int>()[1] == 4);
    REQUIRE(out.data[0].data<int>()[2] == 6);
}

TEST_CASE("components::compute::vector::plain::batch") {
    core::pmr::otterbrix_resource resource;
    exec_context_t ctx(&resource);
    auto fn = core::pmr::make_polymorphic_unique<vector_function>(&resource,
                                                                  "plain_batch",
                                                                  arity::unary(),
                                                                  function_doc{&resource},
                                                                  size_t{1},
                                                                  components::compute::volatility_t::volatile_);

    kernel_signature_t sig(function_type_t::vector,
                           {parameter_type::exact(logical_type::INTEGER)},
                           {output_type::fixed(logical_type::INTEGER)});
    vector_kernel k(std::move(sig), vec_double);
    REQUIRE_FALSE(fn->add_kernel(&resource, std::move(k)).contains_error());

    data_chunk_t c1(&resource, {logical_type::INTEGER}, 2);
    c1.set_value(0, 0, 5);
    c1.set_value(0, 1, 7);
    c1.set_cardinality(2);

    // Same height on purpose: ragged input is refused, and has its own case,
    // vector::batch_refuses_chunks_of_unequal_height. This one is about the fuse itself.
    data_chunk_t c2(&resource, {logical_type::INTEGER}, 2);
    c2.set_value(0, 0, 10);
    c2.set_value(0, 1, 11);
    c2.set_cardinality(2);

    std::vector<data_chunk_t> batch;
    batch.emplace_back(std::move(c1));
    batch.emplace_back(std::move(c2));

    // One vector per input chunk, fused into the result chunk's columns, and the fused chunk
    // reports the height every input shared.
    auto res = fn->execute(batch, nullptr, ctx);
    REQUIRE_FALSE(res.has_error());
    auto& out = res.value();
    REQUIRE(out.column_count() == 2);
    REQUIRE(out.size() == 2);
    REQUIRE(out.data[0].data<int>()[0] == 10);
    REQUIRE(out.data[0].data<int>()[1] == 14);
    REQUIRE(out.data[1].data<int>()[0] == 20);
    REQUIRE(out.data[1].data<int>()[1] == 22);
}

TEST_CASE("components::compute::expand::generate_series") {
    core::pmr::otterbrix_resource resource;

    function_registry_t builtins(&resource);
    register_default_functions(builtins);
    auto* reg = &builtins;
    function_uid uid = invalid_function_uid;
    for (const auto& [n, u] : reg->get_functions()) {
        if (n == "generate_series") {
            uid = u;
        }
    }
    REQUIRE(uid != invalid_function_uid);
    auto* fn = reg->get_function(uid);
    REQUIRE(fn != nullptr);

    // Argument columns for one input row: start=1, stop=5.
    std::pmr::vector<complex_logical_type> arg_types(&resource);
    arg_types.emplace_back(logical_type::BIGINT);
    arg_types.emplace_back(logical_type::BIGINT);
    data_chunk_t args(&resource, arg_types, 1);
    args.set_value(0, 0, static_cast<int64_t>(1));
    args.set_value(1, 0, static_cast<int64_t>(5));
    args.set_cardinality(1);

    auto kres = fn->dispatch_exact(&resource, arg_types);
    REQUIRE_FALSE(kres.has_error());
    const auto* expand = dynamic_cast<const expand_kernel*>(&kres.value().get());
    REQUIRE(expand != nullptr);

    exec_context_t exec_ctx(&resource);
    kernel_context kctx(exec_ctx, *expand);
    std::pmr::vector<data_chunk_t> outputs(&resource);
    REQUIRE_FALSE(expand->execute(kctx, args, outputs).contains_error());

    size_t total = 0;
    for (const auto& chunk : outputs) {
        total += chunk.size();
    }
    REQUIRE(total == 5);
    int64_t expected = 1;
    for (const auto& chunk : outputs) {
        for (uint64_t i = 0; i < chunk.size(); ++i) {
            REQUIRE(chunk.data[0].get_value<int64_t>(i) == expected);
            ++expected;
        }
    }
}

TEST_CASE("components::compute::options_required") {
    core::pmr::otterbrix_resource resource;
    exec_context_t ctx(&resource);
    auto fn = core::pmr::make_polymorphic_unique<vector_function>(&resource,
                                                                  "opts",
                                                                  arity::unary(),
                                                                  function_doc_with_options(&resource),
                                                                  size_t{1},
                                                                  components::compute::volatility_t::volatile_);

    kernel_signature_t sig(function_type_t::vector,
                           {parameter_type::exact(logical_type::INTEGER)},
                           {output_type::fixed(logical_type::INTEGER)});
    vector_kernel k(std::move(sig), vector_exec, vector_init, vector_finalize);
    REQUIRE_FALSE(fn->add_kernel(&resource, std::move(k)).contains_error());

    data_chunk_t chunk(&resource, {logical_type::INTEGER});
    chunk.set_value(0, 0, 1);
    chunk.set_cardinality(1);

    auto res = fn->execute(chunk, nullptr, ctx);
    REQUIRE(res.has_error());
    REQUIRE(res.error().type == core::error_code_t::internal_error);
}

TEST_CASE("components::compute::errors") {
    core::pmr::otterbrix_resource resource;
    exec_context_t ctx(&resource);
    data_chunk_t chunk(&resource, {logical_type::INTEGER});

    SECTION("arity mismatch") {
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(&resource,
                                                                      "vec",
                                                                      arity::unary(),
                                                                      function_doc{&resource},
                                                                      size_t{1},
                                                                      components::compute::volatility_t::volatile_);

        kernel_signature_t sig(function_type_t::vector,
                               {parameter_type::exact(logical_type::INTEGER), parameter_type::exact(logical_type::NA)},
                               {output_type::fixed(logical_type::INTEGER)});
        vector_kernel k(std::move(sig), vector_exec, vector_init, vector_finalize);
        REQUIRE(fn->add_kernel(&resource, std::move(k)).type == core::error_code_t::internal_error);
    }

    SECTION("type mismatch") {
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(&resource,
                                                                      "bad_types",
                                                                      arity::unary(),
                                                                      function_doc{&resource},
                                                                      size_t{1},
                                                                      components::compute::volatility_t::volatile_);

        kernel_signature_t sig(function_type_t::vector,
                               {parameter_type::exact(logical_type::INTEGER)},
                               {output_type::fixed(logical_type::INTEGER)});
        vector_kernel k(std::move(sig), vector_exec, vector_init, vector_finalize);
        REQUIRE_FALSE(fn->add_kernel(&resource, std::move(k)).contains_error());

        data_chunk_t try_chunk(&resource, {logical_type::TEXT});
        try_chunk.set_value(0, 0, std::string_view{"oops"});
        try_chunk.set_cardinality(1);

        auto res = fn->execute(try_chunk, nullptr, ctx);
        REQUIRE(res.has_error());
        REQUIRE(res.error().type == core::error_code_t::internal_error);
    }

    SECTION("faulty vector exec") {
        test_options opts;
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(&resource,
                                                                      "vec",
                                                                      arity::unary(),
                                                                      function_doc{&resource},
                                                                      size_t{1},
                                                                      components::compute::volatility_t::volatile_);

        kernel_signature_t sig(function_type_t::vector,
                               {parameter_type::exact(logical_type::INTEGER)},
                               {output_type::fixed(logical_type::INTEGER)});
        vector_kernel k(std::move(sig), vector_exec_fail, vector_init, vector_finalize);
        REQUIRE_FALSE(fn->add_kernel(&resource, std::move(k)).contains_error());

        chunk.set_value(0, 0, 1);
        chunk.set_cardinality(1);
        auto status = fn->execute(chunk, &opts, ctx).error().type;
        REQUIRE(status == core::error_code_t::internal_error);
    }

    SECTION("faulty update") {
        auto fn = counting_aggregate(&resource, "agg", agg_update_fail);

        std::vector<data_chunk_t> chunks;
        chunks.emplace_back(two_ints(&resource, 1, 2));

        auto status = run_aggregate(&resource, *fn, chunks, {{0, 0}}, 1).error().type;
        REQUIRE(status == core::error_code_t::internal_error);
    }
}

// SUBSTRING / LENGTH / REGEXP_REPLACE — string kernel execution tests

namespace {
    struct string_registry_fixture {
        core::pmr::otterbrix_resource resource;
        function_registry_t registry{&resource};
        // Explicit, because function::execute has no defaulted context: without one the calls
        // below would run on the process-global default resource.
        exec_context_t ctx{&resource};

        // The full builtin set, not register_string_functions alone: the registration helpers
        // are ordered stages of register_default_functions, and calling one alone now poisons
        // the registry by shifting the uid table ("substring" must land on uid 5).
        string_registry_fixture() { register_default_functions(registry); }

        function* get(const std::string& name) const {
            for (const auto& [n, uid] : registry.get_functions()) {
                if (n == name) {
                    return registry.get_function(uid);
                }
            }
            return nullptr;
        }
    };

    // One scalar argument of a one-row argument chunk. A NULL argument is an NA-typed column —
    // the shape the engine hands a kernel when a whole input column is null, and the one that
    // carries no data buffer to read from.
    struct arg_t {
        enum class kind_t
        {
            text,
            integer,
            null
        };

        kind_t kind;
        std::string text_value;
        int64_t integer_value;

        static arg_t text(std::string_view value) { return {kind_t::text, std::string(value), 0}; }
        static arg_t integer(int64_t value) { return {kind_t::integer, {}, value}; }
        static arg_t null() { return {kind_t::null, {}, 0}; }
    };

    data_chunk_t one_row_chunk(std::pmr::memory_resource* resource, const std::vector<arg_t>& args) {
        std::pmr::vector<complex_logical_type> types(resource);
        for (const auto& arg : args) {
            switch (arg.kind) {
                case arg_t::kind_t::text:
                    types.emplace_back(logical_type::TEXT);
                    break;
                case arg_t::kind_t::integer:
                    types.emplace_back(logical_type::BIGINT);
                    break;
                case arg_t::kind_t::null:
                    types.emplace_back(logical_type::NA);
                    break;
            }
        }

        data_chunk_t chunk(resource, types, uint64_t{1});
        for (size_t column = 0; column < args.size(); ++column) {
            switch (args[column].kind) {
                case arg_t::kind_t::text:
                    chunk.data[column].set_value(0, std::string_view{args[column].text_value});
                    break;
                case arg_t::kind_t::integer:
                    chunk.data[column].set_value(0, args[column].integer_value);
                    break;
                case arg_t::kind_t::null:
                    // An NA column is null by construction and owns no data.
                    break;
            }
        }
        chunk.set_cardinality(1);
        return chunk;
    }
} // namespace

TEST_CASE("components::compute::string::substring_basic") {
    string_registry_fixture fx;
    auto* fn = fx.get("substring");
    REQUIRE(fn != nullptr);

    auto args = one_row_chunk(&fx.resource, {arg_t::text("hello world"), arg_t::integer(7), arg_t::integer(5)});

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data[0].data<std::string_view>()[0] == "world");
}

TEST_CASE("components::compute::string::substring_omit_len") {
    string_registry_fixture fx;
    auto* fn = fx.get("substring");
    REQUIRE(fn != nullptr);

    auto args = one_row_chunk(&fx.resource, {arg_t::text("abcdefgh"), arg_t::integer(3)});

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data[0].data<std::string_view>()[0] == "cdefgh");
}

TEST_CASE("components::compute::string::substring_out_of_range") {
    string_registry_fixture fx;
    auto* fn = fx.get("substring");
    REQUIRE(fn != nullptr);

    auto args = one_row_chunk(&fx.resource, {arg_t::text("abc"), arg_t::integer(99), arg_t::integer(5)});

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data[0].data<std::string_view>()[0].empty());
}

TEST_CASE("components::compute::string::substring_null") {
    string_registry_fixture fx;
    auto* fn = fx.get("substring");
    REQUIRE(fn != nullptr);

    auto args = one_row_chunk(&fx.resource, {arg_t::null(), arg_t::integer(1), arg_t::integer(2)});

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data[0].is_null(0));
}

TEST_CASE("components::compute::string::length_basic") {
    string_registry_fixture fx;
    auto* fn = fx.get("length");
    REQUIRE(fn != nullptr);

    auto args = one_row_chunk(&fx.resource, {arg_t::text("hello")});

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data[0].data<int64_t>()[0] == 5);
}

TEST_CASE("components::compute::string::length_empty") {
    string_registry_fixture fx;
    auto* fn = fx.get("length");
    REQUIRE(fn != nullptr);

    auto args = one_row_chunk(&fx.resource, {arg_t::text("")});

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data[0].data<int64_t>()[0] == 0);
}

TEST_CASE("components::compute::string::length_null") {
    string_registry_fixture fx;
    auto* fn = fx.get("length");
    REQUIRE(fn != nullptr);

    auto args = one_row_chunk(&fx.resource, {arg_t::null()});

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data[0].is_null(0));
}

// A whole column of NULLs is typed NA and owns no data buffer, while its validity mask reads
// as all-valid. The kernel has to notice that by type, or it reads a buffer that was never
// allocated.
TEST_CASE("components::compute::string::length_null_column") {
    string_registry_fixture fx;
    auto* fn = fx.get("length");
    REQUIRE(fn != nullptr);

    std::pmr::vector<complex_logical_type> types(&fx.resource);
    types.emplace_back(logical_type::NA);
    data_chunk_t args(&fx.resource, types, uint64_t{4});
    args.set_cardinality(4);

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    for (uint64_t row = 0; row < 4; ++row) {
        REQUIRE(res.value().data[0].is_null(row));
    }
}

TEST_CASE("components::compute::string::regexp_replace_basic") {
    string_registry_fixture fx;
    auto* fn = fx.get("regexp_replace");
    REQUIRE(fn != nullptr);

    auto args =
        one_row_chunk(&fx.resource,
                      {arg_t::text("hello 123 world 456"), arg_t::text("[0-9]+"), arg_t::text("#"), arg_t::text("g")});

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data[0].data<std::string_view>()[0] == "hello # world #");
}

// Expected values below are PostgreSQL 18.6 answers to the same calls.
namespace {
    std::string replaced(string_registry_fixture& fx, const std::vector<arg_t>& args) {
        auto* fn = fx.get("regexp_replace");
        REQUIRE(fn != nullptr);
        auto res = fn->execute(one_row_chunk(&fx.resource, args), nullptr, fx.ctx);
        if (res.has_error()) {
            FAIL(std::string{res.error().what});
        }
        REQUIRE_FALSE(res.value().data[0].is_null(0));
        return std::string{res.value().data[0].data<std::string_view>()[0]};
    }

    core::error_t refused(string_registry_fixture& fx, const std::vector<arg_t>& args) {
        auto* fn = fx.get("regexp_replace");
        REQUIRE(fn != nullptr);
        auto res = fn->execute(one_row_chunk(&fx.resource, args), nullptr, fx.ctx);
        REQUIRE(res.has_error());
        return res.error();
    }

    using a = arg_t;
} // namespace

TEST_CASE("components::compute::string::regexp_replace_replaces_the_first_match_by_default") {
    string_registry_fixture fx;
    REQUIRE(replaced(fx, {a::text("hello 123 world 456"), a::text("[0-9]+"), a::text("#")}) == "hello # world 456");
    REQUIRE(replaced(fx, {a::text("foobarbaz"), a::text("b.."), a::text("X")}) == "fooXbaz");
    REQUIRE(replaced(fx, {a::text("aaa"), a::text("a"), a::text("b"), a::text("")}) == "baa");
}

TEST_CASE("components::compute::string::regexp_replace_global_flag") {
    string_registry_fixture fx;
    REQUIRE(replaced(fx, {a::text("foobarbaz"), a::text("b.."), a::text("X"), a::text("g")}) == "fooXX");
    REQUIRE(replaced(fx, {a::text("banana"), a::text("ana"), a::text("X"), a::text("g")}) == "bXna");
}

TEST_CASE("components::compute::string::regexp_replace_empty_matches_advance_one_character") {
    string_registry_fixture fx;
    REQUIRE(replaced(fx, {a::text("abc"), a::text("x*"), a::text("-"), a::text("g")}) == "-a-b-c-");
    REQUIRE(replaced(fx, {a::text("abc"), a::text(""), a::text("-"), a::text("g")}) == "-a-b-c-");
    REQUIRE(replaced(fx, {a::text("baaac"), a::text("a*"), a::text("-"), a::text("g")}) == "-b--c-");
}

TEST_CASE("components::compute::string::regexp_replace_replacement_escapes") {
    string_registry_fixture fx;
    REQUIRE(replaced(fx, {a::text("foobarbaz"), a::text("b(..)"), a::text("X\\1Y"), a::text("g")}) == "fooXarYXazY");
    REQUIRE(replaced(fx, {a::text("foo"), a::text("o"), a::text("\\&\\&")}) == "fooo");
    REQUIRE(replaced(fx, {a::text("a.b"), a::text("\\."), a::text("\\\\")}) == "a\\b");
    REQUIRE(replaced(fx, {a::text("abcdefghijk"), a::text("(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)"), a::text("\\10")}) ==
            "a0k");
}

TEST_CASE("components::compute::string::regexp_replace_other_escapes_are_literal") {
    string_registry_fixture fx;
    REQUIRE(replaced(fx, {a::text("foobarbaz"), a::text("b(..)"), a::text("X$1Y")}) == "fooX$1Ybaz");
    REQUIRE(replaced(fx, {a::text("a.b"), a::text("\\."), a::text("\\q")}) == "a\\qb");
    REQUIRE(replaced(fx, {a::text("a.b"), a::text("\\."), a::text("x\\")}) == "ax\\b");
    REQUIRE(replaced(fx, {a::text("abc"), a::text("b"), a::text("\\0")}) == "a\\0c");
}

TEST_CASE("components::compute::string::regexp_replace_missing_groups_insert_nothing") {
    string_registry_fixture fx;
    REQUIRE(replaced(fx, {a::text("abc"), a::text("(b)"), a::text("[\\1\\2]")}) == "a[b]c");
    REQUIRE(replaced(fx, {a::text("abc"), a::text("(x)?b"), a::text("[\\1]")}) == "a[]c");
}

TEST_CASE("components::compute::string::regexp_replace_case_flags") {
    string_registry_fixture fx;
    REQUIRE(replaced(fx, {a::text("ABC"), a::text("b"), a::text("x")}) == "ABC");
    REQUIRE(replaced(fx, {a::text("ABC"), a::text("b"), a::text("x"), a::text("i")}) == "AxC");
    REQUIRE(replaced(fx, {a::text("ABC"), a::text("b"), a::text("x"), a::text("ic")}) == "ABC");
    REQUIRE(replaced(fx, {a::text("ABC"), a::text("b"), a::text("x"), a::text("ci")}) == "AxC");
    REQUIRE(replaced(fx, {a::text("aXbXc"), a::text("x"), a::text("-"), a::text("gi")}) == "a-b-c");
}

TEST_CASE("components::compute::string::regexp_replace_newline_flags") {
    string_registry_fixture fx;
    const auto two_lines = std::string{"a\nb"};
    auto replace = [&](std::string_view pattern, std::string_view flags) {
        return replaced(fx, {a::text(two_lines), a::text(pattern), a::text("X"), a::text(flags)});
    };
    REQUIRE(replaced(fx, {a::text(two_lines), a::text("a.b"), a::text("X")}) == "X");
    REQUIRE(replaced(fx, {a::text(two_lines), a::text("^b"), a::text("X")}) == two_lines);
    REQUIRE(replaced(fx, {a::text(two_lines), a::text("a$"), a::text("X")}) == two_lines);
    REQUIRE(replace("a.b", "n") == two_lines);
    REQUIRE(replace("a.b", "m") == two_lines);
    REQUIRE(replace("^b", "n") == "a\nX");
    REQUIRE(replace("a$", "n") == "X\nb");
    REQUIRE(replace("^b", "s") == two_lines);
    REQUIRE(replace("^b", "ns") == two_lines);
    REQUIRE(replace("a.b", "p") == two_lines);
    REQUIRE(replace("^b", "p") == two_lines);
    REQUIRE(replace("a.b", "w") == "X");
    REQUIRE(replace("^b", "w") == "a\nX");
}

TEST_CASE("components::compute::string::regexp_replace_quote_flag") {
    string_registry_fixture fx;
    REQUIRE(replaced(fx, {a::text("a.c abc"), a::text("a.c"), a::text("X"), a::text("gq")}) == "X abc");
    REQUIRE(replaced(fx, {a::text("A.C abc"), a::text("a.c"), a::text("X"), a::text("qi")}) == "X abc");
}

TEST_CASE("components::compute::string::regexp_replace_start_and_occurrence") {
    string_registry_fixture fx;
    REQUIRE(replaced(fx, {a::text("hello world"), a::text("l"), a::text("XX"), a::integer(1), a::integer(2)}) ==
            "helXXo world");
    REQUIRE(replaced(fx, {a::text("hello world"), a::text("l"), a::text("XX"), a::integer(5)}) == "hello worXXd");
    REQUIRE(replaced(fx, {a::text("hello world"), a::text("l"), a::text("XX"), a::integer(1), a::integer(0)}) ==
            "heXXXXo worXXd");
    REQUIRE(replaced(fx, {a::text("hello world"), a::text("l"), a::text("XX"), a::integer(1), a::integer(9)}) ==
            "hello world");
    REQUIRE(replaced(fx, {a::text("hello world"), a::text("l"), a::text("XX"), a::integer(4), a::integer(1)}) ==
            "helXXo world");
    REQUIRE(replaced(fx, {a::text("hello world"), a::text("l"), a::text("XX"), a::integer(20)}) == "hello world");
    REQUIRE(replaced(fx, {a::text("aaa"), a::text("a"), a::text("b"), a::integer(1), a::integer(2)}) == "aba");
    REQUIRE(replaced(fx, {a::text("abc"), a::text("x*"), a::text("-"), a::integer(2), a::integer(0)}) == "a-b-c-");
}

TEST_CASE("components::compute::string::regexp_replace_start_keeps_the_text_before_it_as_context") {
    string_registry_fixture fx;
    REQUIRE(replaced(fx, {a::text("abc"), a::text("^b"), a::text("X"), a::integer(2)}) == "abc");
    REQUIRE(replaced(fx, {a::text("abc"), a::text("^a"), a::text("X"), a::integer(1)}) == "Xbc");
}

TEST_CASE("components::compute::string::regexp_replace_start_occurrence_and_flags") {
    string_registry_fixture fx;
    REQUIRE(
        replaced(fx,
                 {a::text("Hello World"), a::text("L"), a::text("X"), a::integer(1), a::integer(0), a::text("i")}) ==
        "HeXXo WorXd");
    REQUIRE(
        replaced(fx,
                 {a::text("hello world"), a::text("l"), a::text("XX"), a::integer(1), a::integer(2), a::text("g")}) ==
        "helXXo world");
}

TEST_CASE("components::compute::string::regexp_replace_refuses_a_bad_start_or_occurrence") {
    string_registry_fixture fx;
    auto start = refused(fx, {a::text("abc"), a::text("b"), a::text("x"), a::integer(0)});
    REQUIRE(start.type == core::error_code_t::invalid_parameter);
    REQUIRE(start.what == "invalid value for parameter \"start\": 0");
    auto negative = refused(fx, {a::text("abc"), a::text("b"), a::text("x"), a::integer(-1), a::integer(1)});
    REQUIRE(negative.what == "invalid value for parameter \"start\": -1");
    auto occurrence = refused(fx, {a::text("abc"), a::text("b"), a::text("x"), a::integer(1), a::integer(-1)});
    REQUIRE(occurrence.type == core::error_code_t::invalid_parameter);
    REQUIRE(occurrence.what == "invalid value for parameter \"n\": -1");
    auto both = refused(fx, {a::text("abc"), a::text("b"), a::text("x"), a::integer(0), a::integer(-1)});
    REQUIRE(both.what == "invalid value for parameter \"start\": 0");
}

TEST_CASE("components::compute::string::regexp_replace_refuses_an_unknown_flag") {
    string_registry_fixture fx;
    auto unknown = refused(fx, {a::text("abc"), a::text("b"), a::text("x"), a::text("z")});
    REQUIRE(unknown.type == core::error_code_t::invalid_parameter);
    REQUIRE(unknown.what == "invalid regular expression option: \"z\"");
    REQUIRE(refused(fx, {a::text("abc"), a::text("b"), a::text("x"), a::text("gz")}).what ==
            "invalid regular expression option: \"z\"");
    REQUIRE(refused(fx, {a::text("abc"), a::text("b"), a::text("x"), a::text("G")}).what ==
            "invalid regular expression option: \"G\"");
    REQUIRE(refused(fx, {a::text("abc"), a::text("b"), a::text("x"), a::text("1")}).what ==
            "invalid regular expression option: \"1\"");
    REQUIRE(
        refused(fx, {a::text("abc"), a::text("b"), a::text("x"), a::integer(1), a::integer(1), a::text("z")}).what ==
        "invalid regular expression option: \"z\"");
    REQUIRE(refused(fx, {a::text("abc"), a::text("b"), a::text("x"), a::text("\xC3\xA9")}).what ==
            "invalid regular expression option: \"\xC3\xA9\"");
}

// PostgreSQL's pg_utf_mblen: a byte that cannot lead a UTF-8 sequence is one character.
TEST_CASE("components::compute::string::regexp_replace_names_an_invalid_lead_byte_alone") {
    string_registry_fixture fx;
    REQUIRE(refused(fx, {a::text("abc"), a::text("b"), a::text("x"), a::text("\xFFgg")}).what ==
            "invalid regular expression option: \"\xFF\"");
    REQUIRE(refused(fx, {a::text("abc"), a::text("b"), a::text("x"), a::text("\xF8gg")}).what ==
            "invalid regular expression option: \"\xF8\"");
    REQUIRE(refused(fx, {a::text("abc"), a::text("b"), a::text("x"), a::text("\xA9gg")}).what ==
            "invalid regular expression option: \"\xA9\"");
}

TEST_CASE("components::compute::string::regexp_replace_tight_flag_changes_nothing") {
    string_registry_fixture fx;
    REQUIRE(replaced(fx, {a::text("abc"), a::text("b"), a::text("x"), a::text("t")}) == "axc");
    REQUIRE(replaced(fx, {a::text("abab"), a::text("b"), a::text("x"), a::text("gt")}) == "axax");
    REQUIRE(replaced(fx, {a::text("a b"), a::text("a b"), a::text("x"), a::text("t")}) == "x");
}

// PostgreSQL accepts these: expanded syntax, BRE and ERE have no RE2 counterpart here.
TEST_CASE("components::compute::string::regexp_replace_refuses_the_flavour_flags") {
    string_registry_fixture fx;
    for (const auto* flag : {"x", "b", "e"}) {
        INFO(flag);
        auto error = refused(fx, {a::text("abc"), a::text("b"), a::text("x"), a::text(flag)});
        REQUIRE(error.type == core::error_code_t::invalid_parameter);
        REQUIRE(std::string{error.what} == "invalid regular expression option: \"" + std::string{flag} + "\"");
    }
}

TEST_CASE("components::compute::string::regexp_replace_refuses_a_pattern_re2_cannot_run") {
    string_registry_fixture fx;
    auto backreference = refused(fx, {a::text("abc"), a::text("(a)\\1"), a::text("x")});
    REQUIRE(backreference.what == "invalid regular expression: invalid escape sequence: \\1");
    auto lookahead = refused(fx, {a::text("abc"), a::text("(?=a)"), a::text("x")});
    REQUIRE(lookahead.what == "invalid regular expression: invalid perl operator: (?=");
    REQUIRE(refused(fx, {a::text("abc"), a::text("\\y"), a::text("x")}).what ==
            "invalid regular expression: invalid escape sequence: \\y");
}

// PostgreSQL 18 regc_lex.c lexescape has no \Q
TEST_CASE("components::compute::string::regexp_replace_refuses_a_quoted_sequence") {
    string_registry_fixture fx;
    REQUIRE(refused(fx, {a::text("a.c"), a::text("\\Q.\\E"), a::text("x")}).what ==
            "invalid regular expression: invalid escape sequence: \\Q");
}

TEST_CASE("components::compute::string::regexp_replace_refuses_a_bad_pattern_like_regexp_like") {
    string_registry_fixture fx;
    auto unbalanced = refused(fx, {a::text("abc"), a::text("("), a::text("x")});
    REQUIRE(unbalanced.what == "invalid regular expression: missing ): (");
    REQUIRE(refused(fx, {a::text("abc"), a::text("("), a::text("x"), a::text("n")}).what ==
            "invalid regular expression: missing ): (");

    auto* like = fx.get("regexp_like");
    REQUIRE(like != nullptr);
    auto matched = like->execute(one_row_chunk(&fx.resource, {a::text("abc"), a::text("(")}), nullptr, fx.ctx);
    REQUIRE(matched.has_error());
    REQUIRE(unbalanced.type == matched.error().type);
}

TEST_CASE("components::compute::string::regexp_replace_null_arguments") {
    string_registry_fixture fx;
    auto* fn = fx.get("regexp_replace");
    REQUIRE(fn != nullptr);
    for (const auto& args : std::vector<std::vector<arg_t>>{
             {a::text("a"), a::text("a"), a::null()},
             {a::text("aaa"), a::text("a"), a::text("b"), a::null()},
             {a::text("aaa"), a::text("a"), a::text("b"), a::integer(1), a::null()},
             {a::text("aaa"), a::text("a"), a::text("b"), a::integer(1), a::integer(1), a::null()}}) {
        auto res = fn->execute(one_row_chunk(&fx.resource, args), nullptr, fx.ctx);
        REQUIRE_FALSE(res.has_error());
        REQUIRE(res.value().data[0].is_null(0));
    }
}

TEST_CASE("components::compute::string::regexp_replace_counts_characters_not_bytes") {
    string_registry_fixture fx;
    REQUIRE(replaced(fx, {a::text("é"), a::text(""), a::text("-"), a::text("g")}) == "-é-");
    REQUIRE(replaced(fx, {a::text("éab"), a::text("a"), a::text("X"), a::integer(3)}) == "éab");
    REQUIRE(replaced(fx, {a::text("éab"), a::text("a"), a::text("X"), a::integer(2)}) == "éXb");
    REQUIRE(replaced(fx, {a::text("é"), a::text("."), a::text("X"), a::text("g")}) == "X");
    REQUIRE(replaced(fx, {a::text("привет"), a::text(""), a::text(" "), a::text("g")}) == " п р и в е т ");
    REQUIRE(replaced(fx, {a::text("é"), a::text(""), a::text("-"), a::integer(1), a::integer(2)}) == "é-");
    REQUIRE(replaced(fx, {a::text("xéx"), a::text("[^x]"), a::text("Y")}) == "xYx");
    REQUIRE(replaced(fx, {a::text("É"), a::text("é"), a::text("x"), a::text("i")}) == "x");
    REQUIRE(replaced(fx, {a::text("ééé"), a::text("é"), a::text("x"), a::integer(2), a::integer(2)}) == "ééx");
    REQUIRE(replaced(fx, {a::text("é"), a::text(""), a::text("-"), a::integer(2)}) == "é-");
    REQUIRE(replaced(fx, {a::text("é"), a::text(""), a::text("-"), a::integer(3)}) == "é");
    REQUIRE(replaced(fx, {a::text("é!"), a::text("\\w"), a::text("Y")}) == "Y!");
    REQUIRE(replaced(fx, {a::text("é!"), a::text("\\W"), a::text("Y")}) == "éY");
    REQUIRE(replaced(fx, {a::text("é-!"), a::text("[\\w-]"), a::text("Y"), a::text("g")}) == "YY!");
}

// A PostgreSQL text value is valid UTF-8 by construction; RE2 matches no invalid byte with '.' and refuses a pattern
// that is not UTF-8, and a lead byte steps as many bytes as it announces (pg_utf_mblen) within the string.
TEST_CASE("components::compute::string::regexp_replace_over_invalid_utf8") {
    string_registry_fixture fx;
    REQUIRE(replaced(fx, {a::text("caf\xE9"), a::text("."), a::text("X"), a::text("g")}) == "XXX\xE9");
    REQUIRE(replaced(fx,
                     {a::text("\xFF"
                              "a"),
                      a::text(""),
                      a::text("-"),
                      a::text("g")}) == "-\xFF-a-");
    REQUIRE(replaced(fx,
                     {a::text("\xE9"
                              "a"),
                      a::text(""),
                      a::text("-"),
                      a::text("g")}) == "-\xE9"
                                        "a-");
    auto pattern = refused(fx, {a::text("a"), a::text("\xE9"), a::text("x")});
    REQUIRE(pattern.type == core::error_code_t::invalid_regular_expression);
    REQUIRE(pattern.what == "invalid regular expression: invalid UTF-8");
}

namespace {
    bool regexp_matched(string_registry_fixture& fx, const std::vector<arg_t>& args) {
        auto* fn = fx.get("regexp_like");
        REQUIRE(fn != nullptr);
        auto res = fn->execute(one_row_chunk(&fx.resource, args), nullptr, fx.ctx);
        if (res.has_error()) {
            FAIL(std::string{res.error().what});
        }
        REQUIRE_FALSE(res.value().data[0].is_null(0));
        return res.value().data[0].data<bool>()[0];
    }

    core::error_t regexp_refused(string_registry_fixture& fx, const std::vector<arg_t>& args) {
        auto* fn = fx.get("regexp_like");
        REQUIRE(fn != nullptr);
        auto res = fn->execute(one_row_chunk(&fx.resource, args), nullptr, fx.ctx);
        REQUIRE(res.has_error());
        return res.error();
    }
} // namespace

// Expected values are PostgreSQL 18 answers (regexp.c parse_re_flags, regexp_like).
TEST_CASE("components::compute::string::regexp_like_flags_follow_postgresql") {
    string_registry_fixture fx;
    const auto two_lines = std::string{"a\nb"};
    REQUIRE(regexp_matched(fx, {a::text(two_lines), a::text("a.b")}));
    REQUIRE_FALSE(regexp_matched(fx, {a::text(two_lines), a::text("a.b"), a::text("n")}));
    REQUIRE_FALSE(regexp_matched(fx, {a::text(two_lines), a::text("a.b"), a::text("m")}));
    REQUIRE_FALSE(regexp_matched(fx, {a::text(two_lines), a::text("^b")}));
    REQUIRE(regexp_matched(fx, {a::text(two_lines), a::text("^b"), a::text("n")}));
    REQUIRE(regexp_matched(fx, {a::text(two_lines), a::text("^b"), a::text("w")}));
    REQUIRE_FALSE(regexp_matched(fx, {a::text(two_lines), a::text("^b"), a::text("p")}));
    REQUIRE(regexp_matched(fx, {a::text("ABC"), a::text("b"), a::text("i")}));
    REQUIRE_FALSE(regexp_matched(fx, {a::text("ABC"), a::text("b"), a::text("ic")}));
    REQUIRE(regexp_matched(fx, {a::text("a.c"), a::text("a.c"), a::text("q")}));
    REQUIRE_FALSE(regexp_matched(fx, {a::text("abc"), a::text("a.c"), a::text("q")}));
    REQUIRE(regexp_matched(fx, {a::text("abc"), a::text("b"), a::text("t")}));
    REQUIRE(regexp_matched(fx, {a::text("é"), a::text("^.$")}));
    REQUIRE(regexp_matched(fx, {a::text("É"), a::text("^é$"), a::text("i")}));
    REQUIRE(regexp_matched(fx, {a::text("é"), a::text("^\\w$")}));
    REQUIRE_FALSE(regexp_matched(fx, {a::text("é"), a::text("^\\W$")}));
}

// PostgreSQL 18 regc_lex.c lexescape: \b is a backspace and \B a backslash, not word boundaries
TEST_CASE("components::compute::string::regexp_backspace_and_backslash_escapes_follow_postgresql") {
    string_registry_fixture fx;
    REQUIRE(replaced(fx, {a::text("a b"), a::text("\\b"), a::text("X"), a::text("g")}) == "a b");
    REQUIRE(replaced(fx, {a::text("a\bb"), a::text("\\b"), a::text("X")}) == "aXb");
    REQUIRE(replaced(fx, {a::text("a\\b"), a::text("\\B"), a::text("X")}) == "aXb");
    REQUIRE(replaced(fx, {a::text("a\bb"), a::text("[\\b]"), a::text("X")}) == "aXb");
    REQUIRE(replaced(fx, {a::text("a\\b"), a::text("[\\B]"), a::text("X")}) == "aXb");
    REQUIRE(replaced(fx, {a::text("a\\b"), a::text("\\\\b"), a::text("X")}) == "aX");
    REQUIRE_FALSE(regexp_matched(fx, {a::text("a b"), a::text("\\b")}));
    REQUIRE(regexp_matched(fx, {a::text("a\bb"), a::text("^a\\bb$")}));
    REQUIRE(regexp_matched(fx, {a::text("a\\b"), a::text("^a\\Bb$")}));
    REQUIRE(refused(fx, {a::text("abc"), a::text("[a-\\b]"), a::text("x")}).what ==
            "invalid regular expression: invalid character class range: a-\\b");
}

TEST_CASE("components::compute::string::regexp_like_refuses_what_postgresql_refuses") {
    string_registry_fixture fx;
    auto glob = regexp_refused(fx, {a::text("abc"), a::text("a_c"), a::text("l")});
    REQUIRE(glob.type == core::error_code_t::invalid_parameter);
    REQUIRE(glob.what == "invalid regular expression option: \"l\"");
    auto global = regexp_refused(fx, {a::text("abc"), a::text("b"), a::text("g")});
    REQUIRE(global.type == core::error_code_t::invalid_parameter);
    REQUIRE(global.what == "regexp_like() does not support the \"global\" option");
    REQUIRE(regexp_refused(fx, {a::text("abc"), a::text("b"), a::text("iz")}).what ==
            "invalid regular expression option: \"z\"");
    REQUIRE(regexp_refused(fx, {a::text("abc"), a::text("b"), a::text("x")}).what ==
            "invalid regular expression option: \"x\"");
}

namespace {
    // A NULL subject is the NA-typed column; otherwise one row of (subject, pattern, mode)
    data_chunk_t like_mode_chunk(std::pmr::memory_resource* resource,
                                 std::optional<std::string_view> subject,
                                 std::string_view pattern,
                                 components::vector::operations::match_flags_t flags) {
        std::pmr::vector<complex_logical_type> types(resource);
        types.emplace_back(subject.has_value() ? logical_type::TEXT : logical_type::NA);
        types.emplace_back(logical_type::TEXT);
        types.emplace_back(logical_type::UTINYINT);
        data_chunk_t chunk(resource, types, uint64_t{1});
        if (subject.has_value()) {
            chunk.data[0].set_value(0, *subject);
        }
        chunk.data[1].set_value(0, pattern);
        chunk.data[2].set_value(0, components::vector::operations::match_mode_of(flags));
        chunk.set_cardinality(1);
        return chunk;
    }

    bool like_matched(string_registry_fixture& fx, const data_chunk_t& args) {
        auto* fn = fx.get("like_match");
        REQUIRE(fn != nullptr);
        auto res = fn->execute(args, nullptr, fx.ctx);
        REQUIRE_FALSE(res.has_error());
        REQUIRE_FALSE(res.value().data[0].is_null(0));
        return res.value().data[0].data<bool>()[0];
    }
} // namespace

// PostgreSQL's 'n' is newline-sensitive matching and 'l' no flag at all: neither negates nor reads a LIKE glob.
TEST_CASE("components::compute::string::regexp_like_flag_letters_do_not_negate_or_glob") {
    string_registry_fixture fx;
    REQUIRE_FALSE(regexp_matched(fx, {a::text("abc"), a::text("x"), a::text("n")}));
    REQUIRE(regexp_refused(fx, {a::text("abc"), a::text("a_c"), a::text("l")}).what ==
            "invalid regular expression option: \"l\"");
    REQUIRE(regexp_matched(fx, {a::text("ABC"), a::text("b"), a::text("i")}));
}

// LIKE's mode is an internal argument: regexp_like takes PostgreSQL's flags only.
TEST_CASE("components::compute::string::regexp_like_takes_no_match_mode") {
    using components::vector::operations::match_flags_t;
    string_registry_fixture fx;
    auto* fn = fx.get("regexp_like");
    REQUIRE(fn != nullptr);
    auto res = fn->execute(like_mode_chunk(&fx.resource, "abc", "a_c", match_flags_t{.glob = true}), nullptr, fx.ctx);
    REQUIRE(res.has_error());
}

// A mode without glob is `~`: PostgreSQL's regular expression, '.' taking a newline and a character.
TEST_CASE("components::compute::string::regexp_like_match_mode_of_regex") {
    using components::vector::operations::match_flags_t;
    string_registry_fixture fx;
    REQUIRE(like_matched(fx, like_mode_chunk(&fx.resource, "a\nc", "^a.c$", match_flags_t{})));
    REQUIRE(like_matched(fx, like_mode_chunk(&fx.resource, "\xC3\xA9", "^.$", match_flags_t{})));
    REQUIRE(
        like_matched(fx,
                     like_mode_chunk(&fx.resource, "\xC3\x89", "\xC3\xA9", match_flags_t{.case_insensitive = true})));
    REQUIRE_FALSE(like_matched(fx, like_mode_chunk(&fx.resource, "a\nc", "^a.c$", match_flags_t{.negate = true})));
}

TEST_CASE("components::compute::string::regexp_like_match_mode_of_like") {
    using components::vector::operations::match_flags_t;
    string_registry_fixture fx;
    REQUIRE(like_matched(fx, like_mode_chunk(&fx.resource, "abc", "a_c", match_flags_t{.glob = true})));
    REQUIRE_FALSE(like_matched(fx, like_mode_chunk(&fx.resource, "ABC", "a_c", match_flags_t{.glob = true})));
    REQUIRE(like_matched(
        fx,
        like_mode_chunk(&fx.resource, "ABC", "a_c", match_flags_t{.glob = true, .case_insensitive = true})));
    REQUIRE_FALSE(
        like_matched(fx, like_mode_chunk(&fx.resource, "abc", "a_c", match_flags_t{.glob = true, .negate = true})));
    REQUIRE(like_matched(fx, like_mode_chunk(&fx.resource, "abd", "a_c", match_flags_t{.glob = true, .negate = true})));
    REQUIRE(like_matched(fx, like_mode_chunk(&fx.resource, "abc", "^a.c$", match_flags_t{})));
    REQUIRE(like_matched(fx, like_mode_chunk(&fx.resource, "caf\xE9", "caf_", match_flags_t{.glob = true})));
    REQUIRE_FALSE(like_matched(fx, like_mode_chunk(&fx.resource, "\xC3\xA9", "_", match_flags_t{.glob = true})));
    REQUIRE(like_matched(fx, like_mode_chunk(&fx.resource, "a\nb", "a_b", match_flags_t{.glob = true})));
    REQUIRE(like_matched(fx, like_mode_chunk(&fx.resource, "a\nb", "%", match_flags_t{.glob = true})));

    auto* fn = fx.get("like_match");
    REQUIRE(fn != nullptr);
    auto unknown =
        fn->execute(like_mode_chunk(&fx.resource, std::nullopt, "a_c", match_flags_t{.glob = true, .negate = true}),
                    nullptr,
                    fx.ctx);
    REQUIRE_FALSE(unknown.has_error());
    REQUIRE(unknown.value().data[0].is_null(0));
}

TEST_CASE("components::compute::string::regexp_replace_no_match") {
    string_registry_fixture fx;
    auto* fn = fx.get("regexp_replace");
    REQUIRE(fn != nullptr);

    auto args = one_row_chunk(&fx.resource, {arg_t::text("abcdef"), arg_t::text("[0-9]+"), arg_t::text("#")});

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data[0].data<std::string_view>()[0] == "abcdef");
}

TEST_CASE("components::compute::string::regexp_replace_null") {
    string_registry_fixture fx;
    auto* fn = fx.get("regexp_replace");
    REQUIRE(fn != nullptr);

    auto args = one_row_chunk(&fx.resource, {arg_t::null(), arg_t::text("x"), arg_t::text("y")});

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data[0].is_null(0));
}

// The graph builds one executor per function node and drives every chunk through it, so an
// executor must not carry a produced vector between calls — the second chunk would come back
// holding the first chunk's output.
TEST_CASE("components::compute::string::one_executor_over_several_chunks") {
    string_registry_fixture fx;
    auto* fn = fx.get("length");
    REQUIRE(fn != nullptr);

    std::pmr::vector<complex_logical_type> in_types(&fx.resource);
    in_types.emplace_back(logical_type::TEXT);
    auto executor = fn->make_executor(&fx.resource, in_types, nullptr, fx.ctx);
    REQUIRE_FALSE(executor.has_error());

    auto chunk_of = [&](std::string_view first, std::string_view second) {
        data_chunk_t chunk(&fx.resource, in_types, uint64_t{2});
        chunk.data[0].set_value(0, first);
        chunk.data[0].set_value(1, second);
        chunk.set_cardinality(2);
        return chunk;
    };

    auto first = executor.value()->execute(chunk_of("a", "bb"));
    REQUIRE_FALSE(first.has_error());
    REQUIRE(first.value().data[0].data<int64_t>()[0] == 1);
    REQUIRE(first.value().data[0].data<int64_t>()[1] == 2);

    auto second = executor.value()->execute(chunk_of("cccc", "ddddd"));
    REQUIRE_FALSE(second.has_error());
    REQUIRE(second.value().data[0].data<int64_t>()[0] == 4);
    REQUIRE(second.value().data[0].data<int64_t>()[1] == 5);
}

// Several rows in one call: the whole point of a vector kernel, and the case the row path
// could not express.
TEST_CASE("components::compute::string::length_over_a_chunk") {
    string_registry_fixture fx;
    auto* fn = fx.get("length");
    REQUIRE(fn != nullptr);

    std::pmr::vector<complex_logical_type> types(&fx.resource);
    types.emplace_back(logical_type::TEXT);
    data_chunk_t args(&fx.resource, types, uint64_t{3});
    args.data[0].set_value(0, std::string_view{"a"});
    args.data[0].set_value(1, std::string_view{"bb"});
    args.data[0].set_value(2, std::string_view{"ccc"});
    args.set_cardinality(3);

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data[0].data<int64_t>()[0] == 1);
    REQUIRE(res.value().data[0].data<int64_t>()[1] == 2);
    REQUIRE(res.value().data[0].data<int64_t>()[2] == 3);
}

TEST_CASE("components::compute::string::upper_basic") {
    string_registry_fixture fx;
    auto* fn = fx.get("upper");
    REQUIRE(fn != nullptr);

    auto args = one_row_chunk(&fx.resource, {arg_t::text("Hello World")});

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data[0].data<std::string_view>()[0] == "HELLO WORLD");
}

TEST_CASE("components::compute::string::lower_basic") {
    string_registry_fixture fx;
    auto* fn = fx.get("lower");
    REQUIRE(fn != nullptr);

    auto args = one_row_chunk(&fx.resource, {arg_t::text("Hello World")});

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data[0].data<std::string_view>()[0] == "hello world");
}

// Digits, punctuation and bytes >= 0x80 carry no case under the "C" locale these tests run in, so
// they pass through unchanged. This pins the byte-wise mapping, NOT case folding for other
// languages — that is not supported in either direction.
TEST_CASE("components::compute::string::case_fold_leaves_non_ascii_alone") {
    string_registry_fixture fx;
    auto* upper = fx.get("upper");
    auto* lower = fx.get("lower");
    REQUIRE(upper != nullptr);
    REQUIRE(lower != nullptr);

    const std::string_view mixed{"a1-\xD0\xB4\xD0\xB0 Z"};
    auto upper_res = upper->execute(one_row_chunk(&fx.resource, {arg_t::text(mixed)}), nullptr, fx.ctx);
    REQUIRE_FALSE(upper_res.has_error());
    REQUIRE(upper_res.value().data[0].data<std::string_view>()[0] == "A1-\xD0\xB4\xD0\xB0 Z");

    auto lower_res = lower->execute(one_row_chunk(&fx.resource, {arg_t::text(mixed)}), nullptr, fx.ctx);
    REQUIRE_FALSE(lower_res.has_error());
    REQUIRE(lower_res.value().data[0].data<std::string_view>()[0] == "a1-\xD0\xB4\xD0\xB0 z");
}

// Every row reserves its own span of the output's string heap, so rows of different lengths must
// not overlap or truncate each other. Empty and null rows sit in the middle deliberately.
TEST_CASE("components::compute::string::upper_over_a_chunk") {
    string_registry_fixture fx;
    auto* fn = fx.get("upper");
    REQUIRE(fn != nullptr);

    std::pmr::vector<complex_logical_type> types(&fx.resource);
    types.emplace_back(logical_type::TEXT);
    data_chunk_t args(&fx.resource, types, uint64_t{5});
    args.data[0].set_value(0, std::string_view{"a"});
    args.data[0].set_value(1, std::string_view{"bbbbbbbbbbbbbbbb"});
    args.data[0].set_value(2, std::string_view{""});
    args.data[0].set_null(3, true);
    args.data[0].set_value(4, std::string_view{"cCdD"});
    args.set_cardinality(5);

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    const auto* out = res.value().data[0].data<std::string_view>();
    REQUIRE(out[0] == "A");
    REQUIRE(out[1] == "BBBBBBBBBBBBBBBB");
    REQUIRE(out[2].empty());
    REQUIRE(res.value().data[0].is_null(3));
    REQUIRE(out[4] == "CCDD");
}

// The argument is not mutated in place: folding writes to the output's own heap.
TEST_CASE("components::compute::string::case_fold_does_not_touch_the_input") {
    string_registry_fixture fx;
    auto* fn = fx.get("upper");
    REQUIRE(fn != nullptr);

    auto args = one_row_chunk(&fx.resource, {arg_t::text("abc")});

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data[0].data<std::string_view>()[0] == "ABC");
    REQUIRE(args.data[0].data<std::string_view>()[0] == "abc");
}

TEST_CASE("components::compute::string::upper_null") {
    string_registry_fixture fx;
    auto* fn = fx.get("upper");
    REQUIRE(fn != nullptr);

    std::pmr::vector<complex_logical_type> types(&fx.resource);
    types.emplace_back(logical_type::TEXT);
    data_chunk_t args(&fx.resource, types, uint64_t{1});
    args.data[0].set_null(0, true);
    args.set_cardinality(1);

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data[0].is_null(0));
}

// One null row among valid ones: the validity mask carries it, the valid rows still compute.
TEST_CASE("components::compute::string::length_null_row_within_chunk") {
    string_registry_fixture fx;
    auto* fn = fx.get("length");
    REQUIRE(fn != nullptr);

    std::pmr::vector<complex_logical_type> types(&fx.resource);
    types.emplace_back(logical_type::TEXT);
    data_chunk_t args(&fx.resource, types, uint64_t{3});
    args.data[0].set_value(0, std::string_view{"ab"});
    args.data[0].set_null(1, true);
    args.data[0].set_value(2, std::string_view{"cdef"});
    args.set_cardinality(3);

    auto res = fn->execute(args, nullptr, fx.ctx);
    REQUIRE_FALSE(res.has_error());
    REQUIRE(res.value().data[0].data<int64_t>()[0] == 2);
    REQUIRE(res.value().data[0].is_null(1));
    REQUIRE(res.value().data[0].data<int64_t>()[2] == 4);
}

static core::pmr::polymorphic_unique_ptr<vector_function>
multiplying_vector_function(std::pmr::memory_resource* resource, const std::string& name) {
    auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                  name,
                                                                  arity::unary(),
                                                                  function_doc_with_options(resource),
                                                                  size_t{1},
                                                                  components::compute::volatility_t::volatile_);
    kernel_signature_t sig(function_type_t::vector,
                           {parameter_type::exact(logical_type::INTEGER)},
                           {output_type::fixed(logical_type::INTEGER)});
    vector_kernel k(std::move(sig), vector_exec, vector_init, vector_finalize);
    REQUIRE_FALSE(fn->add_kernel(resource, std::move(k)).contains_error());
    return fn;
}

static data_chunk_t one_int(std::pmr::memory_resource* resource, int value) {
    data_chunk_t chunk(resource, {logical_type::INTEGER});
    chunk.set_value(0, 0, value);
    chunk.set_cardinality(1);
    return chunk;
}

// The batch overload fuses the per-chunk outputs into one chunk and must stamp a row count on
// it: without one the fused chunk carries the values and reports zero rows to size().
TEST_CASE("components::compute::vector::batch_reports_the_rows_it_carries") {
    core::pmr::otterbrix_resource resource;
    exec_context_t ctx(&resource);
    test_options opts;
    opts.multiplier = MAGIC_MULTIPLIER;

    auto fn = multiplying_vector_function(&resource, "vec_batch_rows");

    std::vector<data_chunk_t> batch;
    batch.emplace_back(one_int(&resource, 1));
    batch.emplace_back(one_int(&resource, 10));

    auto res = fn->execute(batch, &opts, ctx);
    REQUIRE_FALSE(res.has_error());
    const auto& out = res.value();
    REQUIRE(out.data.size() == 2);
    REQUIRE(out.size() == 1);
}

// Fused outputs share one row count, so chunks of unequal height have no honest count and the
// call must refuse rather than mislabel one.
TEST_CASE("components::compute::vector::batch_refuses_chunks_of_unequal_height") {
    core::pmr::otterbrix_resource resource;
    exec_context_t ctx(&resource);
    test_options opts;
    opts.multiplier = MAGIC_MULTIPLIER;

    auto fn = multiplying_vector_function(&resource, "vec_batch_ragged");

    std::vector<data_chunk_t> batch;
    batch.emplace_back(one_int(&resource, 1));
    batch.emplace_back(two_ints(&resource, 2, 3));

    auto res = fn->execute(batch, &opts, ctx);
    REQUIRE(res.has_error());
    REQUIRE(res.error().type == core::error_code_t::internal_error);
}

// A reused executor (one per function node, driven chunk after chunk) must not carry a produced
// vector between calls, or the second chunk comes back holding the first's remains. Both results
// are kept alive here so a regression fails on the wrong value, not on freed bytes.
TEST_CASE("components::compute::vector::a_reused_executor_answers_the_current_chunk") {
    core::pmr::otterbrix_resource resource;
    exec_context_t ctx(&resource);
    test_options opts;
    opts.multiplier = MAGIC_MULTIPLIER;

    auto fn = multiplying_vector_function(&resource, "vec_reused");

    std::pmr::vector<complex_logical_type> in_types(&resource);
    in_types.emplace_back(logical_type::INTEGER);
    auto executor = fn->make_executor(&resource, in_types, &opts, ctx);
    REQUIRE_FALSE(executor.has_error());

    auto first_chunk = one_int(&resource, 3);
    auto first = executor.value()->execute(first_chunk);
    REQUIRE_FALSE(first.has_error());
    REQUIRE(first.value().data[0].data<int>()[0] == MAGIC_MULTIPLIER * 3);

    auto second_chunk = one_int(&resource, 7);
    auto second = executor.value()->execute(second_chunk);
    REQUIRE_FALSE(second.has_error());
    const auto& out = second.value();
    REQUIRE(out.size() == 1);
    REQUIRE(out.data[0].data<int>()[0] == MAGIC_MULTIPLIER * 7);
}
