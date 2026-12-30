#pragma once

#include <cstddef>
#include <filesystem>
#include <string>

namespace CLI {
class App;
}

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

struct QueueBenchConfig {
    std::string out_dir;
    std::size_t producers = 8;
    std::size_t ops_per_producer = 60;
    bool queue_sync = false;
    bool include_large = true;
};

int run_selftest(const std::filesystem::path& scratch_dir);
int run_bench(const BenchConfig& cfg);
int run_queue_selftest(const std::string& scratch_override);
int run_queue_bench(const QueueBenchConfig& cfg);
CLI::App* register_pg_commands(CLI::App& app,
                               const std::string& db_path,
                               const std::string& test_key,
                               int& exit_code_out);

} // namespace pm::database::cli
