#pragma once

#include "spill/codec.hpp"

#include <filesystem>
#include <functional>
#include <memory_resource>
#include <mutex>

namespace wk {

namespace fs = std::filesystem;

class BudgetError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

class Budget final : public std::pmr::memory_resource {
public:
    explicit Budget(std::size_t limit);
    // The allocation account is shared by every partition evaluated concurrently,
    // so all accounting is serialized and the reported peak never exceeds the limit.
    std::size_t available() const;
    std::size_t peak() const;
    std::size_t limit() const noexcept { return limit_; }

private:
    void* do_allocate(std::size_t bytes, std::size_t alignment) override;
    void do_deallocate(void* ptr, std::size_t bytes, std::size_t alignment) override;
    bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override;

    mutable std::mutex lock_;
    std::size_t limit_;
    std::size_t used_ = 0;
    std::size_t peak_ = 0;
};

enum class Event {
    initial_run_synced,
    order_files_synced,
    output_synced,
    prefix_synced,
    manifest_synced
};

struct EventInfo {
    Event event;
    fs::path path;
    std::uint64_t ordinal;
    std::uint64_t generation;
};

// Lifecycle of one partition evaluation inside the parallel scheduler.
// begin/finalize fire on a worker thread; commit fires on the coordinator thread,
// strictly in partition ordinal order even when finalize arrives out of order.
enum class EvaluationStage { begin, finalize, commit };

struct EvaluationInfo {
    std::uint64_t ordinal;
    std::uint64_t generation;
    EvaluationStage stage;
    std::uint64_t steady_ns;
    std::uint64_t thread_id;
};

struct ReadRequest {
    const fs::path& path;
    std::uint64_t offset;
    std::size_t bytes;
};

struct ReadDirective {
    std::size_t max_bytes = std::numeric_limits<std::size_t>::max();
    bool interrupt = false;
};

struct Hooks {
    std::function<void(const EventInfo&)> event;
    std::function<ReadDirective(const ReadRequest&)> read;
    // Fired for every partition evaluation transition. The callback may run on
    // several threads concurrently, so its implementation must be thread-safe.
    std::function<void(const EvaluationInfo&)> observe;
    // Invoked on the worker thread before a partition evaluation starts. Tests
    // block here to force two partitions to be active at the same time.
    std::function<void(std::uint64_t ordinal)> partition_gate;
};

struct Metrics {
    std::uint64_t in_memory_rows = 0;
    std::uint64_t initial_runs = 0;
    std::uint64_t merge_rounds = 0;
    std::uint64_t merged_runs = 0;
    std::uint64_t sort_comparisons = 0;
    std::uint64_t page_reads = 0;
    std::uint64_t index_reads = 0;
    std::uint64_t frame_members = 0;
    std::uint64_t read_retries = 0;
    std::uint64_t bytes_read = 0;
    std::uint64_t bytes_written = 0;
    std::uint64_t temporary_bytes = 0;
    std::uint64_t peak_temporary_bytes = 0;
    std::uint64_t order_ns = 0;
    std::uint64_t evaluate_ns = 0;
    std::uint64_t verify_ns = 0;
    std::uint64_t peak_active_partitions = 0;
    std::uint64_t evaluation_parallelism = 0;
    std::uint64_t evaluation_admissions = 0;
    std::size_t peak_memory_bytes = 0;
};

std::string metrics_json(const Metrics& metrics);

class File {
public:
    enum class Mode { read, create, update };
    File(fs::path path, Mode mode, const Hooks* hooks = nullptr, Metrics* metrics = nullptr);
    ~File();
    File(const File&) = delete;
    File& operator=(const File&) = delete;
    File(File&& other) noexcept;
    File& operator=(File&& other) noexcept;

    void read_exact(std::uint64_t offset, std::span<Byte> bytes) const;
    void write_exact(std::uint64_t offset, std::span<const Byte> bytes);
    std::uint64_t size() const;
    void truncate(std::uint64_t length);
    void sync();
    void lock(bool exclusive);
    const fs::path& path() const noexcept { return path_; }

private:
    fs::path path_;
    int fd_;
    const Hooks* hooks_;
    Metrics* metrics_;
};

void sync_directory(const fs::path& directory);
void replace_file(const fs::path& staged, const fs::path& target);
Digest hash_file(const File& file);
void write_durable(const fs::path& path, std::span<const Byte> bytes, Metrics* metrics = nullptr);
void fire(const Hooks* hooks, Event event, const fs::path& path,
          std::uint64_t ordinal, std::uint64_t generation);
void observe(const Hooks* hooks, std::uint64_t ordinal, std::uint64_t generation,
             EvaluationStage stage);
void record_space(const fs::path& root, Metrics& metrics);
void add_temporary(Metrics* metrics, std::uint64_t bytes);
void remove_temporary(Metrics* metrics, std::uint64_t bytes);
void erase_file(const fs::path& path, Metrics* metrics = nullptr);

} // namespace wk
