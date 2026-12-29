#pragma once
#include "core/date/date_types.hpp"
#include "oid.hpp"
#include "types.hpp"
#include <core/arithmetic_op.hpp>
#include <core/result_wrapper.hpp>

#include <absl/numeric/int128.h>
#include <array>
#include <chrono>
#include <memory>
#include <memory_resource>
#include <string>
#include <vector>

namespace components::types {

    using int128_t = absl::int128;
    using uint128_t = absl::uint128;

    class logical_type_extension;

    struct enum_entry_t {
        std::string label;
        int32_t value;
    };

    enum class compare_t
    {
        less = -1,
        equals = 0,
        more = 1
    };

    // order change may break physical_value comparators
    enum class physical_type : uint8_t
    {
        BOOL = 1,
        UINT8 = 2,
        INT8 = 3,
        UINT16 = 4,
        INT16 = 5,
        UINT32 = 6,
        INT32 = 7,
        UINT64 = 8,
        INT64 = 9,
        UINT128 = 10,
        INT128 = 11,
        // HALF_FLOAT = 12,
        FLOAT = 13,
        DOUBLE = 14,
        TEXT = 15,
        // BINARY = 16,                // Variable-length bytes (no guarantee of UTF8-ness)
        // FIXED_SIZE_BINARY = 17,     // Fixed-size binary. Each value occupies the same number of bytes
        LIST = 25,
        STRUCT = 26,
        UNION = 27,

        // Dictionary-encoded type, also called "categorical" or "factor"
        // in other programming languages. Holds the dictionary value
        // type but not the dictionary itself, which is part of the
        // ArrayData struct
        // DICTIONARY = 28,

        // EXTENSION = 29,             // Custom data type, implemented by user
        ARRAY = 30, // Fixed-size list, unlike LIST
        // DURATION = 31,              // Measure of elapsed time in either seconds, ms, us or ns.
        // LARGE_STRING = 32,          // Like TEXT, but with 64-bit offsets
        // LARGE_BINARY = 33,          // Like BINARY, but with 64-bit offsets
        // LARGE_LIST = 34,            // Like LIST, but with 64-bit offsets

        NA = 127,
        UNKNOWN = 128,
        BIT = 192,
        INVALID = 255
    };

    enum class logical_type : uint8_t
    {
        NA = 0,
        ANY = 1,
        USER = 2, // e.g., ENUMs before the binder
        BOOLEAN = 10,
        TINYINT = 11,
        SMALLINT = 12,
        INTEGER = 13,
        BIGINT = 14,
        HUGEINT = 15,
        DATE = 16,
        TIME = 17,
        TIME_TZ = 18,
        TIMESTAMP = 19,
        TIMESTAMP_TZ = 20,
        INTERVAL = 21,
        DECIMAL = 22,
        FLOAT = 23,
        DOUBLE = 24,
        BLOB = 25,
        UTINYINT = 27,
        USMALLINT = 28,
        UINTEGER = 29,
        UBIGINT = 30,
        UHUGEINT = 31,
        OID = 32, // PostgreSQL's object identifier: uint32 storage, comparisons only, no arithmetic
        BIT = 34,
        TEXT = 35,
        INTEGER_LITERAL = 36, // Used for constant integers
        STRING_LITERAL = 37,  // Untyped quoted text
        // PostgreSQL's object identifier aliases: an oid that reads and prints as the name of a relation / a type /
        // a schema. uint32 storage like OID; their text is the catalog's, so no cast converts it.
        REGCLASS = 38,
        REGTYPE = 39,
        REGNAMESPACE = 40,
        REGROLE = 41,
        REGPROC = 42,
        REGPROCEDURE = 43,

        POINTER = 51,
        VALIDITY = 53,
        UUID = 54,

        STRUCT = 100,
        LIST = 101,
        MAP = 102,
        TABLE = 103,
        ENUM = 104,
        FUNCTION = 105,
        LAMBDA = 106,
        UNION = 107,
        VARIANT = 108,
        ARRAY = 109,

        UNKNOWN = 127, // Used for parameter expressions
        INVALID = 255
    };

    [[maybe_unused]] static constexpr std::array<physical_type, 16> DEFAULT_PHYSICAL_TYPES{physical_type::BOOL,
                                                                                           physical_type::UINT8,
                                                                                           physical_type::INT8,
                                                                                           physical_type::UINT16,
                                                                                           physical_type::INT16,
                                                                                           physical_type::UINT32,
                                                                                           physical_type::INT32,
                                                                                           physical_type::UINT64,
                                                                                           physical_type::INT64,
                                                                                           physical_type::UINT128,
                                                                                           physical_type::INT128,
                                                                                           physical_type::FLOAT,
                                                                                           physical_type::DOUBLE,
                                                                                           physical_type::TEXT,
                                                                                           physical_type::LIST,
                                                                                           physical_type::ARRAY};

    [[maybe_unused]] static constexpr std::array<logical_type, 20> DEFAULT_LOGICAL_TYPES{
        logical_type::BOOLEAN,   logical_type::UTINYINT, logical_type::TINYINT, logical_type::USMALLINT,
        logical_type::SMALLINT,  logical_type::UINTEGER, logical_type::INTEGER, logical_type::UBIGINT,
        logical_type::BIGINT,    logical_type::UHUGEINT, logical_type::HUGEINT, logical_type::FLOAT,
        logical_type::DOUBLE,    logical_type::TEXT,     logical_type::DATE,    logical_type::TIME,
        logical_type::TIMESTAMP, logical_type::DECIMAL,  logical_type::LIST,    logical_type::ARRAY};

    constexpr logical_type to_logical(physical_type type) {
        switch (type) {
            case physical_type::BOOL:
                return logical_type::BOOLEAN;
            case physical_type::UINT8:
                return logical_type::UTINYINT;
            case physical_type::INT8:
                return logical_type::TINYINT;
            case physical_type::UINT16:
                return logical_type::USMALLINT;
            case physical_type::INT16:
                return logical_type::SMALLINT;
            case physical_type::UINT32:
                return logical_type::UINTEGER;
            case physical_type::INT32:
                return logical_type::INTEGER;
            case physical_type::UINT64:
                return logical_type::UBIGINT;
            case physical_type::INT64:
                return logical_type::BIGINT;
            case physical_type::UINT128:
                return logical_type::UHUGEINT;
            case physical_type::INT128:
                return logical_type::HUGEINT;
            case physical_type::FLOAT:
                return logical_type::FLOAT;
            case physical_type::DOUBLE:
                return logical_type::DOUBLE;
            case physical_type::TEXT:
                return logical_type::TEXT;
            case physical_type::NA:
                return logical_type::NA;
            case physical_type::UNKNOWN:
                return logical_type::UNKNOWN;
            default:
                return logical_type::UNKNOWN;
        }
    }

    constexpr bool is_numeric(logical_type type) {
        switch (type) {
            case logical_type::BOOLEAN:
            case logical_type::UTINYINT:
            case logical_type::TINYINT:
            case logical_type::USMALLINT:
            case logical_type::SMALLINT:
            case logical_type::UINTEGER:
            case logical_type::INTEGER:
            case logical_type::UBIGINT:
            case logical_type::BIGINT:
            case logical_type::UHUGEINT:
            case logical_type::HUGEINT:
            case logical_type::FLOAT:
            case logical_type::DOUBLE:
                return true;
            default:
                return false;
        }
    }

    // BOOLEAN has a numeric physical representation, but SQL arithmetic does not
    // accept it as a number. Keep is_numeric() broad for existing comparison and
    // storage code while giving arithmetic type resolution a SQL-level predicate.
    constexpr bool is_arithmetic_numeric(logical_type type) {
        return type != logical_type::BOOLEAN && is_numeric(type);
    }

    constexpr bool is_string(logical_type type) {
        switch (type) {
            case logical_type::TEXT:
            case logical_type::STRING_LITERAL:
            case logical_type::BLOB:
                return true;
            default:
                return false;
        }
    }

    constexpr bool is_signed(logical_type type) {
        switch (type) {
            case logical_type::TINYINT:
            case logical_type::SMALLINT:
            case logical_type::INTEGER:
            case logical_type::BIGINT:
            case logical_type::HUGEINT:
            case logical_type::FLOAT:
            case logical_type::DOUBLE:
                return true;
            default:
                return false;
        }
    }

    constexpr bool is_unsigned(logical_type type) {
        switch (type) {
            case logical_type::BOOLEAN:
            case logical_type::UTINYINT:
            case logical_type::USMALLINT:
            case logical_type::UINTEGER:
            case logical_type::UBIGINT:
            case logical_type::UHUGEINT:
                return true;
            default:
                return false;
        }
    }

    constexpr bool is_integer(logical_type type) {
        switch (type) {
            case logical_type::TINYINT:
            case logical_type::SMALLINT:
            case logical_type::INTEGER:
            case logical_type::BIGINT:
            case logical_type::HUGEINT:
            case logical_type::UTINYINT:
            case logical_type::USMALLINT:
            case logical_type::UINTEGER:
            case logical_type::UBIGINT:
            case logical_type::UHUGEINT:
                return true;
            default:
                return false;
        }
    }

    constexpr bool is_reg_type(logical_type type) {
        return type == logical_type::REGCLASS || type == logical_type::REGTYPE || type == logical_type::REGNAMESPACE ||
               type == logical_type::REGROLE || type == logical_type::REGPROC || type == logical_type::REGPROCEDURE;
    }

    constexpr bool is_duration(logical_type type) {
        switch (type) {
            case logical_type::DATE:
            case logical_type::TIME:
            case logical_type::TIME_TZ:
            case logical_type::TIMESTAMP:
            case logical_type::TIMESTAMP_TZ:
            case logical_type::INTERVAL:
                return true;
            default:
                return false;
        }
    }

    template<typename T>
    constexpr logical_type to_logical_type() {
        if constexpr (std::is_same<T, std::nullptr_t>::value) {
            return logical_type::NA;
        } else if constexpr (std::is_pointer<T>::value) {
            return logical_type::POINTER;
        } else if constexpr (std::is_same<T, core::date::date_t>::value) {
            return logical_type::DATE;
        } else if constexpr (std::is_same<T, core::date::time_t>::value) {
            return logical_type::TIME;
        } else if constexpr (std::is_same<T, core::date::timetz_t>::value) {
            return logical_type::TIME_TZ;
        } else if constexpr (std::is_same<T, core::date::timestamp_t>::value) {
            return logical_type::TIMESTAMP;
        } else if constexpr (std::is_same<T, core::date::timestamptz_t>::value) {
            return logical_type::TIMESTAMP_TZ;
        } else if constexpr (std::is_same<T, core::date::interval_t>::value) {
            return logical_type::INTERVAL;
        } else if constexpr (std::is_same<T, bool>::value) {
            return logical_type::BOOLEAN;
        } else if constexpr (std::is_same<T, oid_t>::value) {
            return logical_type::OID;
        } else if constexpr (std::is_same<T, int128_t>::value) {
            return logical_type::HUGEINT;
        } else if constexpr (std::is_same<T, uint128_t>::value) {
            return logical_type::UHUGEINT;
        } else if constexpr (std::is_integral<T>::value) {
            if constexpr (std::is_signed<T>::value) {
                if constexpr (sizeof(T) == 1) {
                    return logical_type::TINYINT;
                } else if constexpr (sizeof(T) == 2) {
                    return logical_type::SMALLINT;
                } else if constexpr (sizeof(T) == 4) {
                    return logical_type::INTEGER;
                } else if constexpr (sizeof(T) == 8) {
                    return logical_type::BIGINT;
                }
            } else {
                if constexpr (sizeof(T) == 1) {
                    return logical_type::UTINYINT;
                } else if constexpr (sizeof(T) == 2) {
                    return logical_type::USMALLINT;
                } else if constexpr (sizeof(T) == 4) {
                    return logical_type::UINTEGER;
                } else if constexpr (sizeof(T) == 8) {
                    return logical_type::UBIGINT;
                }
            }
        } else if constexpr (std::is_same<T, float>::value) {
            return logical_type::FLOAT;
        } else if constexpr (std::is_same<T, double>::value) {
            return logical_type::DOUBLE;
        } else if constexpr (std::is_same<T, std::string>::value || std::is_same<T, std::pmr::string>::value ||
                             std::is_same<T, std::string_view>::value) {
            return logical_type::TEXT;
        } else {
            return logical_type::INVALID;
        }
    }

    physical_type to_physical_type(logical_type type);

    // The only (width, scale) pairs decode_type_spec will accept on replay (checkpoint/WAL);
    // enforced here, at construction, so an out-of-window DECIMAL can never be written.
    // Upper bound is int128, the widest scaled-integer storage available.
    inline constexpr uint8_t DECIMAL_MAX_WIDTH = 38;

    constexpr bool is_valid_decimal_spec(uint8_t width, uint8_t scale) noexcept {
        return width >= 1 && width <= DECIMAL_MAX_WIDTH && scale <= width;
    }

    // Returns physical_type::INVALID for a width outside the window; never throws.
    physical_type decimal_storage_for_width(uint8_t width) noexcept;

    // Decimal digit width of an integer logical_type; returns 0 for non-integer types.
    constexpr uint8_t integer_decimal_width(logical_type type) noexcept {
        switch (type) {
            case logical_type::TINYINT:
            case logical_type::UTINYINT:
                return 3;
            case logical_type::SMALLINT:
            case logical_type::USMALLINT:
                return 5;
            case logical_type::INTEGER:
            case logical_type::UINTEGER:
                return 10;
            case logical_type::BIGINT:
                return 19;
            case logical_type::UBIGINT:
                return 20;
            case logical_type::HUGEINT:
            case logical_type::UHUGEINT:
                return DECIMAL_MAX_WIDTH;
            default:
                return 0;
        }
    }

    constexpr logical_type promote_type(logical_type type1, logical_type type2) {
        using namespace std::chrono;
        if (type1 == type2) {
            return type1;
        }
        if (!(is_numeric(type1) && is_numeric(type2)) && !(is_duration(type1) && is_duration(type2))) {
            return logical_type::NA;
        }

        constexpr uint8_t signage_difference =
            static_cast<uint8_t>(logical_type::UTINYINT) - static_cast<uint8_t>(logical_type::TINYINT);

        // TODO: duration promotion

        // Relies on every signed/unsigned pair sharing the same enum offset (signage_difference)
        if (is_signed(type1) == is_signed(type2) || is_unsigned(type1) == is_unsigned(type2)) {
            return static_cast<logical_type>(std::max(static_cast<uint8_t>(type1), static_cast<uint8_t>(type2)));
        } else if (is_signed(type1)) {
            return static_cast<logical_type>(
                std::max<uint8_t>(static_cast<uint8_t>(type1),
                                  static_cast<uint8_t>(static_cast<uint8_t>(type2) - signage_difference)));
        } else {
            return static_cast<logical_type>(
                std::max<uint8_t>(static_cast<uint8_t>(static_cast<uint8_t>(type1) - signage_difference),
                                  static_cast<uint8_t>(type2)));
        }
    }

    // promote_type turns the unsigned side of a mixed pair into its signed sibling of the same width, which loses
    // the upper half of its range unless the other side is wider.
    constexpr bool promotion_narrows_unsigned(logical_type type1, logical_type type2) {
        if (!is_arithmetic_numeric(type1) || !is_arithmetic_numeric(type2) ||
            is_unsigned(type1) == is_unsigned(type2)) {
            return false;
        }
        const auto unsigned_type = is_unsigned(type1) ? type1 : type2;
        return promote_type(type1, type2) == promote_type(unsigned_type, logical_type::TINYINT);
    }

    // Returns logical_type::NA for unsupported combinations.
    constexpr logical_type arithmetic_result_type(logical_type lhs, logical_type rhs, vector::arithmetic_op op) {
        if (is_arithmetic_numeric(lhs) && is_arithmetic_numeric(rhs)) {
            return promote_type(lhs, rhs);
        }
        auto is_temporal = [](logical_type t) constexpr {
            return t == logical_type::DATE || t == logical_type::TIME || t == logical_type::TIME_TZ ||
                   t == logical_type::TIMESTAMP || t == logical_type::TIMESTAMP_TZ;
        };
        if (op == vector::arithmetic_op::add || op == vector::arithmetic_op::subtract) {
            if (is_temporal(lhs) && rhs == logical_type::INTERVAL) {
                return lhs;
            }
            if (op == vector::arithmetic_op::add && lhs == logical_type::INTERVAL && is_temporal(rhs)) {
                return rhs;
            }
            if (lhs == logical_type::INTERVAL && rhs == logical_type::INTERVAL) {
                return logical_type::INTERVAL;
            }
            if (op == vector::arithmetic_op::subtract && is_temporal(lhs) && is_temporal(rhs)) {
                return logical_type::INTERVAL;
            }
        }
        if (op == vector::arithmetic_op::multiply || op == vector::arithmetic_op::divide) {
            if (lhs == logical_type::INTERVAL && is_arithmetic_numeric(rhs)) {
                return logical_type::INTERVAL;
            }
            if (op == vector::arithmetic_op::multiply && is_arithmetic_numeric(lhs) && rhs == logical_type::INTERVAL) {
                return logical_type::INTERVAL;
            }
        }
        return logical_type::NA;
    }

    class complex_logical_type {
    public:
        complex_logical_type(logical_type type = logical_type::NA, std::string alias = "");
        complex_logical_type(logical_type type,
                             std::unique_ptr<logical_type_extension> extension,
                             std::string alias = "");
        complex_logical_type(const complex_logical_type& other);
        complex_logical_type(complex_logical_type&& other) noexcept = default;
        complex_logical_type& operator=(const complex_logical_type& other);
        complex_logical_type& operator=(complex_logical_type&& other) = default;
        ~complex_logical_type() = default;

        bool operator==(const complex_logical_type& rhs) const;
        bool operator!=(const complex_logical_type& rhs) const;

        logical_type type() const noexcept { return type_; }
        size_t size() const noexcept;
        size_t align() const noexcept;
        physical_type to_physical_type() const;
        void set_alias(const std::string& alias);
        bool has_alias() const;
        const std::string& alias() const;
        const std::string& type_name() const;
        const std::string& child_name(uint64_t index) const;
        bool is_unnamed() const;
        bool is_nested() const;

        const complex_logical_type& child_type() const;
        std::pmr::vector<complex_logical_type>& child_types();
        const std::pmr::vector<complex_logical_type>& child_types() const;
        logical_type_extension* extension() const;

        template<typename Extension>
        requires std::is_base_of_v<logical_type_extension, Extension> [[nodiscard]] const Extension*
        extension_as() const noexcept {
            return static_cast<const Extension*>(extension());
        }

        bool is_convertable_to(const complex_logical_type& other) const;

        template<typename T>
        static bool contains(const complex_logical_type& type, T&& predicate);

        static bool contains(const complex_logical_type& type, logical_type type_id) {
            return contains(type, [&](const complex_logical_type& t) { return t.type() == type_id; });
        }

        static bool type_is_constant_size(logical_type type);

        // Out-of-window (width, scale) is an error, not an assert -- an assert
        // vanishes under NDEBUG and lets a bad DECIMAL reach the checkpoint unreadably.
        // `resource` backs only the refusal message; a well-formed DECIMAL allocates nothing.
        [[nodiscard]] static core::result_wrapper_t<complex_logical_type>
        create_decimal(std::pmr::memory_resource* resource, uint8_t width, uint8_t scale, std::string alias = "");
        static complex_logical_type
        create_enum(std::string name, std::vector<enum_entry_t> entries, std::string alias = "");
        static complex_logical_type create_list(const complex_logical_type& internal_type, std::string alias = "");
        static complex_logical_type
        create_array(const complex_logical_type& internal_type, size_t array_size, std::string alias = "");
        static complex_logical_type create_map(std::pmr::memory_resource* resource,
                                               const complex_logical_type& key_type,
                                               const complex_logical_type& value_type,
                                               std::string alias = "");
        static complex_logical_type
        create_struct(std::string name, const std::pmr::vector<complex_logical_type>& fields, std::string alias = "");
        static complex_logical_type create_union(std::pmr::vector<complex_logical_type> fields, std::string alias = "");
        static complex_logical_type create_variant(std::pmr::memory_resource* resource, std::string alias = "");
        static complex_logical_type create_unknown(std::string type_name, std::string alias = "");

    private:
        logical_type type_ = logical_type::NA;
        std::unique_ptr<logical_type_extension> extension_ = nullptr; // for complex types
    };

    struct list_entry_t {
        list_entry_t() = default;
        list_entry_t(uint64_t offset, uint64_t length)
            : offset(offset)
            , length(length) {}
        constexpr bool operator!=(const list_entry_t& other) const { return !(*this == other); }
        constexpr bool operator==(const list_entry_t& other) const {
            return offset == other.offset && length == other.length;
        }

        uint64_t offset;
        uint64_t length;
    };

    struct field_description {
        field_description() = default;

        field_description(uint64_t field_id, bool required = true, std::string doc = "")
            : field_id(field_id)
            , required(required)
            , doc(std::move(doc)) {}

        uint64_t field_id;
        bool required;
        std::string doc;
    };

    class logical_type_extension {
    public:
        // duplicates from logical_type, but declared separately for clarity
        enum class extension_type : uint8_t
        {
            GENERIC = 0,
            ARRAY = 1,
            MAP = 2,
            LIST = 3,
            STRUCT = 4,
            DECIMAL = 5,
            ENUM = 6,
            FUNCTION = 8,
            UNKNOWN = 9
        };

        logical_type_extension() = default;
        explicit logical_type_extension(extension_type t, std::string alias = "");
        virtual ~logical_type_extension() = default;

        extension_type type() const noexcept { return type_; }
        const std::string& alias() const noexcept { return alias_; }
        void set_alias(const std::string& alias);

    protected:
        extension_type type_ = extension_type::GENERIC;
        std::string alias_;
    };

    class array_logical_type_extension : public logical_type_extension {
    public:
        explicit array_logical_type_extension(const complex_logical_type& type, uint64_t size);

        const complex_logical_type& internal_type() const noexcept { return items_type_; }
        size_t size() const noexcept { return size_; }

        bool operator==(const array_logical_type_extension& rhs) const;

    private:
        complex_logical_type items_type_;
        uint64_t size_;
    };

    class map_logical_type_extension : public logical_type_extension {
    public:
        map_logical_type_extension(std::pmr::memory_resource* resource,
                                   const complex_logical_type& key,
                                   const complex_logical_type& value);
        map_logical_type_extension(std::pmr::memory_resource* resource,
                                   uint64_t key_id,
                                   const types::complex_logical_type& key,
                                   uint64_t value_id,
                                   const types::complex_logical_type& value,
                                   bool value_required);

        const complex_logical_type& key() const noexcept { return key_; }
        const complex_logical_type& value() const noexcept { return value_; }
        uint64_t key_id() const { return key_id_; }
        uint64_t value_id() const { return value_id_; }
        bool value_required() const { return value_required_; }

        // A MAP is physically a LIST of struct<"key", "value">; node() is that element struct type,
        // used to build the child vector (mirrors list_logical_type_extension::node()).
        const complex_logical_type& node() const noexcept { return entries_; }

        bool operator==(const map_logical_type_extension& rhs) const;

    private:
        complex_logical_type key_;
        complex_logical_type value_;
        uint64_t key_id_;
        uint64_t value_id_;
        bool value_required_;
        complex_logical_type entries_;
    };

    class list_logical_type_extension : public logical_type_extension {
    public:
        explicit list_logical_type_extension(complex_logical_type type);
        list_logical_type_extension(uint64_t field_id, complex_logical_type type, bool required);

        const complex_logical_type& node() const noexcept { return items_type_; }
        uint64_t field_id() const noexcept { return field_id_; }
        bool required() const noexcept { return required_; }

        bool operator==(const list_logical_type_extension& rhs) const;

    private:
        complex_logical_type items_type_;
        uint64_t field_id_;
        bool required_;
    };

    class struct_logical_type_extension : public logical_type_extension {
    public:
        explicit struct_logical_type_extension(std::string name, const std::pmr::vector<complex_logical_type>& fields);

        // fields must be aliased
        struct_logical_type_extension(std::string name,
                                      const std::pmr::vector<types::complex_logical_type>& columns,
                                      std::pmr::vector<field_description> descriptions);

        const std::string& type_name() const { return type_name_; }
        std::pmr::vector<complex_logical_type>& child_types() { return fields_; }
        const std::pmr::vector<complex_logical_type>& child_types() const { return fields_; }
        const std::pmr::vector<field_description>& descriptions() const { return descriptions_; }

        bool operator==(const struct_logical_type_extension& rhs) const;

    private:
        std::string type_name_;
        std::pmr::vector<complex_logical_type> fields_;
        std::pmr::vector<field_description> descriptions_;
    };

    class decimal_logical_type_extension : public logical_type_extension {
    public:
        explicit decimal_logical_type_extension(uint8_t width, uint8_t scale);

        uint8_t width() const noexcept { return width_; }
        uint8_t scale() const noexcept { return scale_; }
        physical_type stored_as() const noexcept { return stored_as_; }

        bool operator==(const decimal_logical_type_extension& rhs) const;

    private:
        physical_type stored_as_;
        uint8_t width_;
        uint8_t scale_;
    };

    struct decimal_special {
        static int128_t positive_infinity(physical_type stored_as) noexcept;
        static int128_t negative_infinity(physical_type stored_as) noexcept;
        static int128_t not_a_number(physical_type stored_as) noexcept;
        static bool is_special(physical_type stored_as, int128_t raw) noexcept;
    };

    class enum_logical_type_extension : public logical_type_extension {
    public:
        explicit enum_logical_type_extension(std::string name, std::vector<enum_entry_t> entries);

        const std::string& type_name() const { return type_name_; }
        const std::vector<enum_entry_t>& entries() const noexcept { return entries_; }

        bool operator==(const enum_logical_type_extension& rhs) const;

    private:
        std::string type_name_;
        std::vector<enum_entry_t> entries_;
    };

    class function_logical_type_extension : public logical_type_extension {
    public:
        explicit function_logical_type_extension(complex_logical_type return_type,
                                                 std::pmr::vector<complex_logical_type> arguments);

        const complex_logical_type& return_type() const noexcept { return return_type_; }
        const std::pmr::vector<complex_logical_type>& argument_types() const noexcept { return argument_types_; }

        bool operator==(const function_logical_type_extension& rhs) const;

    private:
        complex_logical_type return_type_;
        std::pmr::vector<complex_logical_type> argument_types_;
    };

    class unknown_logical_type_extension : public logical_type_extension {
    public:
        explicit unknown_logical_type_extension(std::string type_name,
                                                std::string database = {},
                                                std::string schema = {});

        const std::string& type_name() const;
        // The database and schema the type was written with; empty when it was not.
        const std::string& type_database() const;
        const std::string& type_schema() const;

        bool operator==(const unknown_logical_type_extension& rhs) const;

    private:
        std::string type_name_;
        std::string database_;
        std::string schema_;
    };

    template<typename T>
    bool complex_logical_type::contains(const complex_logical_type& type, T&& predicate) {
        if (predicate(type)) {
            return true;
        }
        switch (type.type_) {
            case logical_type::STRUCT:
            case logical_type::UNION: {
                for (const auto& child : type.child_types()) {
                    if (contains(child, predicate)) {
                        return true;
                    }
                }
                return false;
            }
            case logical_type::LIST:
                return contains(type.child_type(), predicate);
            case logical_type::ARRAY:
                return contains(type.child_type(), predicate);
            case logical_type::MAP:
                return contains(static_cast<map_logical_type_extension*>(type.extension_.get())->key(), predicate) ||
                       contains(static_cast<map_logical_type_extension*>(type.extension_.get())->value(), predicate);
            default:
                return false;
        }
    }

    bool operator==(const logical_type_extension& lhs, const logical_type_extension& rhs);

    // Exact common DECIMAL(max_int + max_scale, max_scale); returns nullopt if width > DECIMAL_MAX_WIDTH.
    inline std::optional<complex_logical_type> common_decimal_type(std::pmr::memory_resource* resource,
                                                                   const complex_logical_type& left,
                                                                   const complex_logical_type& right) {
        const auto* left_dec = left.extension_as<decimal_logical_type_extension>();
        const auto* right_dec = right.extension_as<decimal_logical_type_extension>();
        const uint32_t scale = std::max<uint32_t>(left_dec->scale(), right_dec->scale());
        const uint32_t int_digits =
            std::max<uint32_t>(left_dec->width() - left_dec->scale(), right_dec->width() - right_dec->scale());
        const uint32_t width = int_digits + scale;
        if (width > DECIMAL_MAX_WIDTH) {
            return std::nullopt;
        }
        auto deduced =
            complex_logical_type::create_decimal(resource, static_cast<uint8_t>(width), static_cast<uint8_t>(scale));
        if (deduced.has_error()) {
            return std::nullopt;
        }
        return std::move(deduced.value());
    }
} // namespace components::types
