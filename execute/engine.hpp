#pragma once

#include "execute/result.hpp"
#include "spill/audit.hpp"

namespace wk {

constexpr std::size_t default_memory_bytes = 32 * 1024 * 1024;

struct PreparedWindow {
    InputDescription input;
    BoundWindow window;
    JobIdentity identity;
};

struct RunOptions {
    std::size_t memory_bytes = default_memory_bytes;
    std::optional<std::uint32_t> page_rows;
    std::uint32_t fan_in = 0;
    const Hooks* hooks = nullptr;
};

struct RunReport {
    Manifest manifest;
    Metrics metrics;
    SortPlan plan;
    std::uint64_t resumed_at = 0;
};

struct InspectReport {
    Manifest manifest;
    BoundWindow window;
    Metrics metrics;
    bool verified = false;
    std::optional<PageAudit> pages;
};

struct ExportReport {
    Manifest manifest;
    Digest result_digest;
    std::uint64_t rows = 0;
    std::uint64_t bytes = 0;
    Metrics metrics;
};

// Committed order is the job's partition/order sequence. Input row order emits
// only the committed prefix and orders its rows strictly by the original input
// ordinal; the prefix is pinned by the manifest snapshot taken at open.
enum class ExportOrder : std::uint8_t { committed, input_row };

using PartitionVisitor = std::function<void(const Partition&, const std::optional<CommittedPartition>&)>;

PreparedWindow prepare_window(const fs::path& input, WindowSpec spec, const Hooks* hooks = nullptr,
                              Metrics* metrics = nullptr, const BatchVisitor& visitor = {});
RunReport run_or_resume(const fs::path& input, const fs::path& job, WindowSpec spec,
                        const RunOptions& options = {}, bool resume = false);
InspectReport inspect_job(const fs::path& job, const RunOptions& options, bool verify,
                          const PartitionVisitor& visitor = {}, const PageVisitor& pages = {});
RunAudit inspect_run(const fs::path& job, const fs::path& run, const RunOptions& options,
                     const PageVisitor& visitor = {});
Manifest visit_committed(const fs::path& job, const RunOptions& options,
                         const ResultVisitor& visitor);
ExportReport export_committed(const fs::path& job, const fs::path& csv,
                              const RunOptions& options = {}, bool require_complete = false,
                              ExportOrder order = ExportOrder::committed);

} // namespace wk
