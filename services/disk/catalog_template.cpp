#ifdef DEV_MODE

#include "catalog_template.hpp"

#include <components/table/storage/single_file_block_manager.hpp>

#include <dlfcn.h>
#include <unistd.h>

#include <chrono>
#include <functional>
#include <string>

namespace services::disk {

    namespace {

        constexpr const char* staging_infix = ".staging-";

        struct template_location_t final {
            std::filesystem::path root;
            // One live template per binary path: a newer build's publish removes the older ones.
            std::string family;
            std::string name;
        };

        // An empty name: the running binary could not be identified, so no template is read or written.
        template_location_t template_location() {
            static const char anchor = 0;
            template_location_t location;
            Dl_info info{};
            if (::dladdr(&anchor, &info) == 0 || info.dli_fname == nullptr) {
                return location;
            }
            std::error_code ec;
            const auto image = std::filesystem::canonical(info.dli_fname, ec);
            if (ec) {
                return location;
            }
            const auto size = std::filesystem::file_size(image, ec);
            if (ec) {
                return location;
            }
            const auto mtime = std::filesystem::last_write_time(image, ec);
            if (ec) {
                return location;
            }
            const auto temp = std::filesystem::temp_directory_path(ec);
            if (ec) {
                return location;
            }
            const auto mtime_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(mtime.time_since_epoch());
            const std::string build = std::to_string(size) + ":" + std::to_string(mtime_ns.count());
            location.root = temp / "otterbrix_catalog_templates";
            location.family = std::to_string(std::hash<std::string>{}(image.string()));
            location.name = location.family + "-" + std::to_string(std::hash<std::string>{}(build));
            return location;
        }

    } // namespace

    bool restore_catalog_template(const std::filesystem::path& sys_dir) {
        // A copy would bypass the interposed device, so a test injecting faults creates the catalog through it.
        if (components::table::storage::single_file_block_manager_t::dev_file_interposer_installed()) {
            return false;
        }
        const auto location = template_location();
        if (location.name.empty()) {
            return false;
        }
        std::error_code ec;
        const auto source = location.root / location.name;
        if (!std::filesystem::is_directory(source, ec)) {
            return false;
        }
        auto staging = sys_dir;
        staging += ".template";
        std::filesystem::remove_all(staging, ec);
        if (!ec) {
            std::filesystem::copy(source, staging, std::filesystem::copy_options::recursive, ec);
        }
        if (!ec) {
            std::filesystem::rename(staging, sys_dir, ec);
        }
        if (ec) {
            std::error_code ignored;
            std::filesystem::remove_all(staging, ignored);
            return false;
        }
        return true;
    }

    void publish_catalog_template(const std::filesystem::path& sys_dir) {
        const auto location = template_location();
        if (location.name.empty()) {
            return;
        }
        std::error_code ec;
        std::filesystem::create_directories(location.root, ec);
        const auto target = location.root / location.name;
        if (ec || std::filesystem::exists(target, ec) || ec) {
            return;
        }
        const auto staging = location.root / (location.name + staging_infix + std::to_string(::getpid()));
        std::error_code ignored;
        std::filesystem::remove_all(staging, ignored);
        std::filesystem::copy(sys_dir, staging, std::filesystem::copy_options::recursive, ec);
        if (!ec) {
            // Fails when a concurrent process published first: its copy is the same catalog.
            std::filesystem::rename(staging, target, ec);
        }
        if (ec) {
            std::filesystem::remove_all(staging, ignored);
            return;
        }
        const auto prefix = location.family + "-";
        for (std::filesystem::directory_iterator it(location.root, ec), end; !ec && it != end; it.increment(ec)) {
            const auto entry = it->path().filename().string();
            if (entry.rfind(prefix, 0) == 0 && entry != location.name &&
                entry.find(staging_infix) == std::string::npos) {
                std::filesystem::remove_all(it->path(), ignored);
            }
        }
    }

} // namespace services::disk

#endif
