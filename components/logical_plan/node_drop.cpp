#include "node_drop.hpp"

#include <boost/container_hash/hash.hpp>
#include <sstream>

namespace components::logical_plan {

    node_drop_t::node_drop_t(std::pmr::memory_resource* resource, drop_target_kind kind)
        : node_t(resource, node_type::drop_t)
        , kind_(kind) {}

    hash_t node_drop_t::hash_impl() const {
        // node_t::hash() combines type_ + hash_impl(); fold kind_ (and the
        // per-kind OID payload) here so the drop variants land in distinct
        // buckets of any node-keyed container despite sharing node_type::drop_t.
        //
        // The statement's OWN fields fold in too: at plan time the OIDs alone are worthless
        // (enrich hasn't stamped them yet), so `DROP TABLE a` vs `DROP TABLE b` would otherwise hash identically.
        hash_t hash_value{0};
        boost::hash_combine(hash_value, static_cast<uint8_t>(kind_));
        boost::hash_combine(hash_value, target_.connection.t);
        boost::hash_combine(hash_value, target_.database.t);
        boost::hash_combine(hash_value, target_.schema.t);
        boost::hash_combine(hash_value, target_.collection.t);
        boost::hash_combine(hash_value, index_name_.t);
        boost::hash_combine(hash_value, static_cast<uint8_t>(behavior_));
        boost::hash_combine(hash_value, if_exists_);
        switch (kind_) {
            case drop_target_kind::database:
                boost::hash_combine(hash_value, static_cast<hash_t>(static_cast<unsigned>(database_oid_)));
                break;
            case drop_target_kind::schema:
                boost::hash_combine(hash_value, static_cast<hash_t>(static_cast<unsigned>(namespace_oid_)));
                break;
            case drop_target_kind::collection:
                boost::hash_combine(hash_value, static_cast<hash_t>(static_cast<unsigned>(namespace_oid_)));
                boost::hash_combine(hash_value, static_cast<hash_t>(static_cast<unsigned>(table_oid())));
                break;
            case drop_target_kind::type:
                boost::hash_combine(hash_value, static_cast<hash_t>(static_cast<unsigned>(type_oid_)));
                break;
            case drop_target_kind::sequence:
            case drop_target_kind::view:
            case drop_target_kind::materialized_view:
            case drop_target_kind::macro:
                boost::hash_combine(hash_value, static_cast<hash_t>(static_cast<unsigned>(table_oid())));
                break;
            case drop_target_kind::index:
                boost::hash_combine(hash_value, static_cast<hash_t>(static_cast<unsigned>(namespace_oid_)));
                boost::hash_combine(hash_value, static_cast<hash_t>(static_cast<unsigned>(index_oid_)));
                boost::hash_combine(hash_value, static_cast<hash_t>(static_cast<unsigned>(table_oid())));
                break;
            case drop_target_kind::role:
                boost::hash_combine(hash_value, static_cast<hash_t>(static_cast<unsigned>(role_oid_)));
                break;
        }
        return hash_value;
    }

    std::string node_drop_t::to_string_impl() const {
        std::stringstream stream;
        switch (kind_) {
            case drop_target_kind::database:
                stream << "$drop_database: <oid:" << static_cast<unsigned>(database_oid_) << ">";
                break;
            case drop_target_kind::schema:
                stream << "$drop_schema: <oid:" << static_cast<unsigned>(namespace_oid_) << ">";
                break;
            case drop_target_kind::collection:
                stream << "$drop_collection: <oid:" << static_cast<unsigned>(table_oid()) << ">";
                break;
            case drop_target_kind::type:
                stream << "$drop_type: <oid:" << static_cast<unsigned>(type_oid_) << ">";
                break;
            case drop_target_kind::sequence:
                stream << "$drop_sequence: <oid:" << static_cast<unsigned>(table_oid()) << ">";
                break;
            case drop_target_kind::view:
                stream << "$drop_view: <oid:" << static_cast<unsigned>(table_oid()) << ">";
                break;
            case drop_target_kind::materialized_view:
                stream << "$drop_materialized_view: <oid:" << static_cast<unsigned>(table_oid()) << ">";
                break;
            case drop_target_kind::macro:
                stream << "$drop_macro: <oid:" << static_cast<unsigned>(table_oid()) << ">";
                break;
            case drop_target_kind::index:
                stream << "$drop_index: <oid:" << static_cast<unsigned>(index_oid_) << ">";
                break;
            case drop_target_kind::role:
                stream << "$drop_role: <oid:" << static_cast<unsigned>(role_oid_) << ">";
                break;
        }
        return stream.str();
    }

    node_drop_ptr make_node_drop(std::pmr::memory_resource* resource, drop_target_kind kind) {
        return {new node_drop_t{resource, kind}};
    }

} // namespace components::logical_plan
