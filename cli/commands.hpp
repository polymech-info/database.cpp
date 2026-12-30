#pragma once

#include <cstddef>
#include <filesystem>
#include <string>

namespace pm::database::cli {

struct BenchConfig {
    std::filesystem::path db_path;
    /// compare | text | jsonb | both
    std::string mode = "compare";
    std::size_t sessions = 4;
    std::size_t turns_per_session = 40;
    std::size_t turn_payload_kib = 8;
    std::size_t large_payload_kib = 1024; // 1 MiB bulky tool result
    std::size_t large_payload_every = 20;
    bool queue_sync = true;
    bool encrypt = false;
    bool strict_json = true;
};

int run_selftest(const std::filesystem::path& scratch_dir);
int run_bench(const BenchConfig& cfg);

} // namespace pm::database::cli
