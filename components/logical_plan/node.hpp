#pragma once

#include "forward.hpp"
#include <components/types/types.hpp>

#include <boost/smart_ptr/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include <components/base/collection_full_name.hpp>
#include <components/catalog/catalog_oids.hpp>
#include <components/expressions/expression.hpp>
#include <memory_resource>
#include <unordered_set>

namespace components::logical_plan {
    class node_t;
    using node_ptr = boost::intrusive_ptr<node_t>;
    using expression_ptr = expressions::expression_ptr;
    using hash_t = expressions::hash_t;

    struct resolved_table_metadata_t;

    struct result_alias_t {
        std::string name;
        std::vector<std::string> column_aliases;
    };

    class node_t : public boost::intrusive_ref_counter<node_t> {
    public:
        node_t(std::pmr::memory_resource* resource, node_type type);
        node_t(std::pmr::memory_resource* resource, node_type type, qualified_name_t target);
        virtual ~node_t() = default;

        node_type type() const;
        // As written; empty when the node names no table. Resolved-stage code routes by table_oid().
        const qualified_name_t& target() const noexcept { return target_; }
        void set_target(qualified_name_t target) { target_ = std::move(target); }

        const std::string& result_alias() const;
        const std::pmr::vector<node_ptr>& children() const;
        std::pmr::vector<node_ptr>& children();
        const std::pmr::vector<expression_ptr>& expressions() const;
        std::pmr::vector<expression_ptr>& expressions();

        void set_result_alias(const std::string& alias);
        void set_result_alias(std::string alias, std::vector<std::string> column_aliases);
        const std::vector<std::string>& column_aliases() const noexcept { return result_alias_.column_aliases; }
        void reserve_child(std::size_t count);
        void append_child(const node_ptr& child);
        void append_expression(const expression_ptr& expression);
        void append_expressions(const std::vector<expression_ptr>& expressions);
        void append_expressions(const std::pmr::vector<expression_ptr>& expressions);

        // Oid-only equivalent of collection_dependencies — walks the node
        // tree and collects the set of resolved table oids referenced by
        // this plan. INVALID_OID entries are filtered out (wrapper /
        // parser-window / DDL nodes that don't target a single table).
        // Used by dispatcher to populate `context_storage_t::known_oids`.
        std::unordered_set<components::catalog::oid_t> table_oid_dependencies();

        bool operator==(const node_t& rhs) const;
        bool operator!=(const node_t& rhs) const;

        hash_t hash() const;

        // Oid-keyed identity for nodes that target a specific table.
        // Stamped by enrich_logical_plan once cfn → oid is resolved. INVALID_OID
        // for nodes that do not target a table (wrappers like sequence_t,
        // db/ns DDL, query-tree internals like sort/limit).
        components::catalog::oid_t table_oid() const noexcept { return table_oid_; }
        void set_table_oid(components::catalog::oid_t oid) noexcept { table_oid_ = oid; }

        expressions::source_element_id_t source_element() const noexcept { return source_element_; }
        void set_source_element(expressions::source_element_id_t source_element) noexcept {
            source_element_ = source_element;
        }

        // The catalog metadata of the table this node targets, pasted here by
        // enrich_plan alongside table_oid()
        const resolved_table_metadata_t* table_metadata() const noexcept { return table_metadata_; }
        void set_table_metadata(const resolved_table_metadata_t* md) noexcept { table_metadata_ = md; }

        // Plan-time resolved output column types (Postgres TupleDesc analogue), one per
        // output column. Stamped by validate_schema during binding from the resolved
        // schema; read by the physical-plan generator so operators can build correctly-
        // typed results over ZERO input rows instead of falling back to logical_type::NA.
        // Empty when not stamped (control/DDL nodes, or a node the validator skipped)
        // -> consumers degrade to today's data-derived behavior, never a hard error.
        const std::pmr::vector<components::types::complex_logical_type>& output_types() const noexcept {
            return output_types_;
        }
        void set_output_types(std::pmr::vector<components::types::complex_logical_type> types) {
            output_types_ = std::move(types);
        }
        bool has_output_types() const noexcept { return !output_types_.empty(); }

        // Does the target table carry any index? Stamped by enrich, which already asks the
        // index manager for each table's keys. DML operators mirror rows into the index only
        // when this says there is one to mirror into. Defaults to TRUE and stays true unless
        // enrich says otherwise: guessing "no index" leaves the table correct while its index
        // silently goes stale.
        bool table_has_indexes() const noexcept { return table_has_indexes_; }
        void set_table_has_indexes(bool value) noexcept { table_has_indexes_ = value; }

        std::string to_string() const;
        std::pmr::memory_resource* resource() const noexcept;

    protected:
        const node_type type_;
        qualified_name_t target_;
        result_alias_t result_alias_;
        std::pmr::vector<node_ptr> children_;
        std::pmr::vector<expression_ptr> expressions_;
        // See table_oid()/set_table_oid() above. Default INVALID_OID; enrich
        // is responsible for stamping the resolved oid before plan execution.
        components::catalog::oid_t table_oid_{components::catalog::INVALID_OID};
        expressions::source_element_id_t source_element_{expressions::NO_SOURCE_ELEMENT};
        const resolved_table_metadata_t* table_metadata_{nullptr};
        // Resolved output column types (see output_types()). Allocated on this node's
        // resource (set in the ctor); empty until the validator stamps it.
        std::pmr::vector<components::types::complex_logical_type> output_types_;
        // See table_has_indexes().
        bool table_has_indexes_{true};

        void table_oid_dependencies_(std::unordered_set<components::catalog::oid_t>& upper_dependencies);

    private:
        virtual hash_t hash_impl() const = 0;
        virtual std::string to_string_impl() const = 0;
    };

    struct node_hash final {
        size_t operator()(const node_ptr& node) const { return node->hash(); }
    };

    struct node_equal final {
        size_t operator()(const node_ptr& lhs, const node_ptr& rhs) const { return lhs == rhs || *lhs == *rhs; }
    };

    template<class OStream>
    OStream& operator<<(OStream& stream, const node_ptr& node) {
        stream << node->to_string();
        return stream;
    }

#ifdef DEV_MODE
    // Test-observable counter of plan-tree stringifications (see node.cpp). A trace argument
    // is evaluated at the CALL SITE whatever the log level, so a plan rendered "only for a
    // trace line" is still rendered when logging is off. Tests assert this stays at zero.
    uint64_t node_to_string_calls() noexcept;
    void reset_node_to_string_calls() noexcept;
#endif
} // namespace components::logical_plan