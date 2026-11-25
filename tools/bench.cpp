#include "tools/workload.hpp"

#include <chrono>
#include <fcntl.h>
#include <iostream>
#include <sys/mman.h>
#include <unistd.h>

namespace {
using namespace wk;
using workload::Shape;
using Clock = std::chrono::steady_clock;

struct Case {
    std::string_view name;
    Shape shape;
    std::uint64_t rows;
    std::uint32_t page_rows;
    bool constrain;
};

struct CacheState {
    std::uint64_t pages = 0;
    std::uint64_t resident = 0;
};

CacheState observe_cache(const fs::path& directory, bool evict) {
    CacheState result;
    const auto page_size = ::sysconf(_SC_PAGESIZE);
    if (page_size <= 0) {
        throw std::runtime_error("cannot obtain memory page size");
    }
    for (const auto& item : fs::recursive_directory_iterator(directory)) {
        if (!item.is_regular_file()) {
            continue;
        }
        const auto size = as_size(item.file_size());
        if (!size) {
            continue;
        }
        const int fd = ::open(item.path().c_str(), O_RDONLY | O_CLOEXEC);
        if (fd < 0) {
            throw std::runtime_error("cannot open cache probe file " + item.path().string());
        }
        const auto advise = evict ? ::posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED) : 0;
        auto* address = advise ? MAP_FAILED : ::mmap(nullptr, size, PROT_NONE, MAP_SHARED, fd, 0);
        ::close(fd);
        if (address == MAP_FAILED) {
            throw std::runtime_error("cache probe could not advise or map " + item.path().string());
        }
        const auto pages = (size - 1) / static_cast<std::size_t>(page_size) + 1;
        std::vector<unsigned char> residence(pages);
        const auto status = ::mincore(address, size, residence.data());
        ::munmap(address, size);
        if (status != 0) {
            throw std::runtime_error("mincore cache probe failed for " + item.path().string());
        }
        result.pages += pages;
        for (auto flag : residence) {
            result.resident += (flag & 1u) != 0;
        }
    }
    return result;
}

void show(std::string_view name, std::string_view path, std::uint64_t rows,
          std::uint64_t elapsed, const Digest& digest, const Metrics& metrics,
          std::optional<CacheState> cache = std::nullopt) {
    std::cout << "{\"case\":\"" << name << "\",\"path\":\"" << path << "\",\"rows\":" << rows
              << ",\"elapsed_ns\":" << elapsed << ",\"result_sha256\":\"" << hex(digest)
              << "\",\"metrics\":" << metrics_json(metrics);
    if (cache) {
        std::cout << ",\"cache_pages_before\":" << cache->pages
                  << ",\"resident_pages_before\":" << cache->resident;
    }
    std::cout << "}\n";
}

std::uint64_t elapsed(Clock::time_point start) {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count());
}

RunOptions small_plan(const WindowSpec& spec, std::uint32_t pages, bool constrain) {
    auto result = RunOptions{};
    result.page_rows = pages;
    result.fan_in = 2;
    if (constrain) {
        const auto bound = bind_window(workload::schema(), spec);
        const auto plan = plan_sort(bound, pages, result.memory_bytes, result.fan_in);
        result.memory_bytes = plan.minimum_bytes;
    }
    return result;
}

void run_case(const fs::path& root, const Case& scenario) {
    const auto directory = root / scenario.name;
    fs::create_directory(directory);
    const auto input = directory / "input.wkcb";
    workload::write(input, scenario.shape, scenario.rows, 0x615b53);
    auto spec = workload::spec(scenario.shape);
    const auto options = small_plan(spec, scenario.page_rows, scenario.constrain);
    const auto job = directory / "measured";
    auto started = Clock::now();
    auto report = run_or_resume(input, job, spec, options);
    const auto duration = elapsed(started);
    auto output = export_committed(job, directory / "measured.csv", options, true);

    RunOptions reference;
    reference.page_rows = 97;
    const auto reference_job = directory / "reference";
    run_or_resume(input, reference_job, spec, reference);
    auto expected = export_committed(reference_job, directory / "reference.csv", reference, true);
    if (output.rows != scenario.rows || output.result_digest != expected.result_digest ||
        report.metrics.peak_memory_bytes > options.memory_bytes ||
        (scenario.constrain && report.metrics.merge_rounds == 0)) {
        throw std::runtime_error("benchmark correctness or resource check failed");
    }
    show(scenario.name, "complete", output.rows, duration, output.result_digest, report.metrics);
}

struct StopAfterFirst {};

void recovery_case(const fs::path& root) {
    const auto input = root / "recovery.wkcb";
    constexpr std::uint64_t rows = 2850;
    workload::write(input, Shape::tiny_budget, rows, 81421);
    auto spec = workload::spec(Shape::tiny_budget);
    auto options = small_plan(spec, 16, true);
    const auto job = root / "recover";
    Hooks hooks;
    hooks.event = [](const EventInfo& info) {
        if (info.event == Event::manifest_synced && info.ordinal == 6) {
            throw StopAfterFirst{};
        }
    };
    options.hooks = &hooks;
    bool stopped = false;
    try {
        run_or_resume(input, job, spec, options);
    } catch (const StopAfterFirst&) {
        stopped = true;
    }
    if (!stopped) {
        throw std::runtime_error("recovery workload did not leave a prefix");
    }
    options.hooks = nullptr;
    // Probe only this job's files. The kernel may choose to retain some advised pages.
    const auto cold_cache = observe_cache(job, true);
    const auto cold_started = Clock::now();
    const auto fresh = inspect_job(job, options, true);
    const auto cold_elapsed = elapsed(cold_started);
    const auto warm_cache = observe_cache(job, false);
    const auto hot_started = Clock::now();
    const auto warm = inspect_job(job, options, true);
    const auto hot_elapsed = elapsed(hot_started);
    if (fresh.manifest.committed != 7 || warm.manifest.prefix_digest != fresh.manifest.prefix_digest) {
        throw std::runtime_error("prefix reopens disagree");
    }
    show("recovery-read", "cold-advised", fresh.manifest.committed_rows, cold_elapsed,
         fresh.manifest.prefix_digest, fresh.metrics, cold_cache);
    show("recovery-read", "warm-repeat", warm.manifest.committed_rows, hot_elapsed,
         warm.manifest.prefix_digest, warm.metrics, warm_cache);

    const auto started = Clock::now();
    auto resumed = run_or_resume(input, job, spec, options, true);
    const auto duration = elapsed(started);
    const auto result = export_committed(job, root / "resumed.csv", options, true);
    const auto healthy_job = root / "healthy";
    run_or_resume(input, healthy_job, spec);
    const auto healthy = export_committed(healthy_job, root / "healthy.csv", {}, true);
    if (resumed.resumed_at != 7 || result.result_digest != healthy.result_digest ||
        result.rows != rows) {
        throw std::runtime_error("recovery output differs from uninterrupted output");
    }
    show("recovery-read", "resume", result.rows, duration, result.result_digest, resumed.metrics);
}

} // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: wk_bench NEW_DIRECTORY\n";
        return 2;
    }
    try {
        const wk::fs::path root(argv[1]);
        if (!wk::fs::create_directory(root)) {
            throw std::invalid_argument("benchmark directory already exists");
        }
        constexpr Case cases[] = {
            {"cross-page-peer", Shape::peer, 630, 11, false},
            {"hot-partition", Shape::hot_partition, 8500, 23, true},
            {"wide-range", Shape::wide, 2300, 19, true},
            {"small-budget-many-runs", Shape::tiny_budget, 10240, 7, true},
            {"mostly-sorted", Shape::mostly_sorted, 7900, 31, true}
        };
        for (const auto& scenario : cases) {
            run_case(root, scenario);
        }
        recovery_case(root);
    } catch (const std::exception& error) {
        std::cerr << "wk_bench: " << error.what() << '\n';
        return 1;
    }
}
