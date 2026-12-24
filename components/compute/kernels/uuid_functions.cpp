#include "../function.hpp"
#include "../kernel_utils.hpp"

#include <components/types/uuid.hpp>
#include <core/date/date_types.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <initializer_list>
#include <string>
#include <string_view>

#include <sys/random.h>
#include <unistd.h>

using namespace components::compute;
using namespace components::types;
using namespace components::vector;

namespace {

    constexpr int64_t micros_per_milli = 1'000;
    constexpr int64_t nanos_per_milli = 1'000'000;
    // A version 7 value counts time in ticks of 1/4096 ms: 48 bits of milliseconds, then 12 of the fraction.
    constexpr int64_t ticks_per_milli = 4096;
    constexpr int64_t milli_limit = int64_t{1} << 48;
    // 1582-10-15, the epoch version 1 counts 100 ns steps from, to 2000-01-01.
    constexpr int64_t gregorian_to_pg_epoch_micros = int64_t{152'384} * 86'400 * 1'000'000;
    constexpr int64_t unix_to_pg_epoch_micros = int64_t{10'957} * 86'400 * 1'000'000;

    // The operating system's generator: an id must not be predictable from the ids before it.
    class random_source_t {
    public:
        explicit random_source_t(uint64_t rows) noexcept
            : left_(rows) {}

        core::error_t next(std::pmr::memory_resource* resource, uint128_t* value) {
            if (at_ == filled_) {
                filled_ = static_cast<size_t>(std::min<uint64_t>(left_, buffer_.size()));
                at_ = 0;
                if (::getentropy(buffer_.data(), filled_ * sizeof(uint128_t)) != 0) {
                    return core::error_t{core::error_code_t::internal_error,
                                         std::pmr::string{"could not generate random values", resource}};
                }
                left_ -= filled_;
            }
            *value = buffer_[at_++];
            return core::error_t::no_error();
        }

    private:
        // getentropy gives at most 256 bytes a call.
        std::array<uint128_t, 16> buffer_{};
        size_t at_{0};
        size_t filled_{0};
        uint64_t left_;
    };

    // The tick of now, later than every tick given before, whichever executor asked.
    int64_t next_tick() noexcept {
        static std::atomic<int64_t> last{0};
        const int64_t nanos =
            std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch())
                .count();
        const int64_t now =
            nanos / nanos_per_milli * ticks_per_milli + nanos % nanos_per_milli * ticks_per_milli / nanos_per_milli;
        int64_t previous = last.load(std::memory_order_relaxed);
        int64_t tick = 0;
        do {
            tick = std::max(now, previous + 1);
        } while (!last.compare_exchange_weak(previous, tick, std::memory_order_relaxed));
        return tick;
    }

    uint128_t uuid_at(int64_t tick, uint128_t random) noexcept {
        return make_uuid_v7(static_cast<uint64_t>(tick / ticks_per_milli),
                            static_cast<uint16_t>(tick % ticks_per_milli),
                            absl::Uint128Low64(random));
    }

    core::error_t vector_uuid_v4(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        random_source_t source{inputs.size()};
        auto* destination = output.data<uint128_t>();
        for (uint64_t row = 0; row < inputs.size(); row++) {
            uint128_t random = 0;
            RETURN_IF_ERROR(source.next(ctx.exec_context().resource(), &random));
            destination[row] = make_uuid_v4(random);
        }
        return core::error_t::no_error();
    }

    core::error_t vector_uuid_v7(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        random_source_t source{inputs.size()};
        auto* destination = output.data<uint128_t>();
        for (uint64_t row = 0; row < inputs.size(); row++) {
            uint128_t random = 0;
            RETURN_IF_ERROR(source.next(ctx.exec_context().resource(), &random));
            destination[row] = uuid_at(next_tick(), random);
        }
        return core::error_t::no_error();
    }

    core::error_t shifted_out_of_range(std::pmr::memory_resource* resource) {
        return core::error_t{core::error_code_t::numeric_value_out_of_range,
                             std::pmr::string{"timestamp out of range for UUID version 7", resource}};
    }

    // uuidv7(shift): the time is moved by the interval, in the session's zone as timestamptz + interval is.
    core::error_t vector_uuid_v7_shifted(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* settings = ctx.exec_context().settings();
        if (settings == nullptr) {
            return core::error_t{core::error_code_t::internal_error,
                                 std::pmr::string{"uuidv7(interval) ran without the statement's settings", resource}};
        }
        random_source_t source{inputs.size()};
        auto* destination = output.data<uint128_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            uint128_t random = 0;
            RETURN_IF_ERROR(source.next(resource, &random));
            const int64_t tick = next_tick();
            const int64_t unix_micros =
                tick / ticks_per_milli * micros_per_milli + tick % ticks_per_milli * micros_per_milli / ticks_per_milli;
            core::date::timestamptz_t moved{};
            if (!shift_instant(
                    core::date::timestamptz_t{core::date::microseconds{unix_micros - unix_to_pg_epoch_micros}},
                    inputs.data[0].get_value<core::date::interval_t>(row),
                    settings->timezone_offset,
                    &moved)) {
                return shifted_out_of_range(resource);
            }
            const int64_t moved_micros = moved.value.count();
            if (moved_micros < -unix_to_pg_epoch_micros ||
                moved_micros >= milli_limit * micros_per_milli - unix_to_pg_epoch_micros) {
                return shifted_out_of_range(resource);
            }
            // The shift alone is converted, so ticks within one microsecond stay apart.
            const int64_t shift = moved_micros + unix_to_pg_epoch_micros - unix_micros;
            const int64_t moved_tick = tick + shift / micros_per_milli * ticks_per_milli +
                                       shift % micros_per_milli * ticks_per_milli / micros_per_milli;
            if (moved_tick < 0 || moved_tick >= milli_limit * ticks_per_milli) {
                return shifted_out_of_range(resource);
            }
            destination[row] = uuid_at(moved_tick, random);
            return core::error_t::no_error();
        });
    }

    core::error_t vector_extract_version(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto* source = inputs.data[0].data<uint128_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            if (!is_rfc_uuid(source[row])) {
                output.set_null(row, true);
                return;
            }
            output.set_value(row, static_cast<int16_t>(uuid_version(source[row])));
        });
    }

    core::error_t vector_extract_timestamp(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto* source = inputs.data[0].data<uint128_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto version = is_rfc_uuid(source[row]) ? uuid_version(source[row]) : uint8_t{0};
            const uint64_t high = absl::Uint128High64(source[row]);
            int64_t micros = 0;
            if (version == 7) {
                micros = static_cast<int64_t>(high >> 16) * micros_per_milli - unix_to_pg_epoch_micros;
            } else if (version == 1) {
                // time_low (32 bits), time_mid (16), version, time_high (12)
                const uint64_t steps =
                    (high >> 32) | ((high >> 16 & uint64_t{0xFFFF}) << 32) | ((high & uint64_t{0x0FFF}) << 48);
                micros = static_cast<int64_t>(steps / 10) - gregorian_to_pg_epoch_micros;
            } else {
                output.set_null(row, true);
                return;
            }
            output.set_value(row, core::date::timestamptz_t{core::date::microseconds{micros}});
        });
    }

    void add_uuid_kernel(std::pmr::memory_resource* resource,
                         vector_function& fn,
                         std::initializer_list<parameter_type> inputs,
                         logical_type result,
                         vector_exec_fn exec) {
        kernel_signature_t signature(function_type_t::vector,
                                     std::pmr::vector<parameter_type>(inputs, resource),
                                     std::pmr::vector<output_type>({output_type::fixed(result)}, resource));
        [[maybe_unused]] const auto added = fn.add_kernel(resource, vector_kernel{std::move(signature), exec});
        assert(!added.contains_error() && "uuid kernel must fit the declared slots and arity");
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_uuid_func(std::pmr::memory_resource* resource,
                                                                      std::string_view name,
                                                                      const arity& counts,
                                                                      size_t kernels,
                                                                      std::string_view short_doc,
                                                                      std::string_view syntax,
                                                                      std::initializer_list<std::string_view> arguments,
                                                                      volatility_t volatility) {
        function_doc doc{resource, short_doc, syntax, arguments, false};
        return core::pmr::make_polymorphic_unique<vector_function>(resource, name, counts, doc, kernels, volatility);
    }

} // namespace

namespace components::compute {

    // WARNING: uids must mirror the DEFAULT_FUNCTIONS entries gen_random_uuid (247) .. uuid_extract_timestamp (251);
    // this stage runs last, after register_engine_state_functions.
    void register_uuid_functions(function_registry_t& r) {
        auto* resource = r.resource();
        for (const std::string_view name : {"gen_random_uuid", "uuidv4"}) {
            auto fn = make_uuid_func(resource,
                                     name,
                                     arity::fixed_num(0),
                                     1,
                                     "A random UUID",
                                     std::string{name} + "() -> uuid of version 4",
                                     {},
                                     volatility_t::volatile_);
            add_uuid_kernel(resource, *fn, {}, logical_type::UUID, vector_uuid_v4);
            r.add_builtin(std::move(fn));
        }
        {
            auto fn = make_uuid_func(resource,
                                     "uuidv7",
                                     arity::var_args(0),
                                     2,
                                     "A UUID that sorts by the time it was made",
                                     "uuidv7([shift interval]) -> uuid of version 7, its time moved by shift",
                                     {},
                                     volatility_t::volatile_);
            add_uuid_kernel(resource, *fn, {}, logical_type::UUID, vector_uuid_v7);
            add_uuid_kernel(resource,
                            *fn,
                            {parameter_type::exact(logical_type::INTERVAL)},
                            logical_type::UUID,
                            vector_uuid_v7_shifted);
            r.add_builtin(std::move(fn));
        }
        {
            auto fn = make_uuid_func(resource,
                                     "uuid_extract_version",
                                     arity::unary(),
                                     1,
                                     "The version of a UUID",
                                     "uuid_extract_version(uuid) -> smallint; NULL for a variant RFC 9562 does not "
                                     "describe",
                                     {"uuid"},
                                     volatility_t::immutable);
            add_uuid_kernel(resource,
                            *fn,
                            {parameter_type::exact(logical_type::UUID)},
                            logical_type::SMALLINT,
                            vector_extract_version);
            r.add_builtin(std::move(fn));
        }
        {
            auto fn = make_uuid_func(resource,
                                     "uuid_extract_timestamp",
                                     arity::unary(),
                                     1,
                                     "The time a UUID was made",
                                     "uuid_extract_timestamp(uuid) -> timestamptz; NULL for a version other than 1 "
                                     "and 7",
                                     {"uuid"},
                                     volatility_t::immutable);
            add_uuid_kernel(resource,
                            *fn,
                            {parameter_type::exact(logical_type::UUID)},
                            logical_type::TIMESTAMP_TZ,
                            vector_extract_timestamp);
            r.add_builtin(std::move(fn));
        }
    }

} // namespace components::compute
