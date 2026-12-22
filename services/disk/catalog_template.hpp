#pragma once

#ifdef DEV_MODE

#include <filesystem>

namespace services::disk {

    // True when the template was copied to `sys_dir` (which must not exist); false leaves `sys_dir` absent.
    // Never while a block-manager file interposer is installed.
    [[nodiscard]] bool restore_catalog_template(const std::filesystem::path& sys_dir);

    // Copies the freshly created, durable `sys_dir` as this binary's template, unless one is already there.
    void publish_catalog_template(const std::filesystem::path& sys_dir);

} // namespace services::disk

#endif
