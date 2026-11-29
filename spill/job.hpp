#pragma once

#include "spill/catalog.hpp"
#include "spill/linkage.hpp"
#include "spill/vector.hpp"

namespace wk {

struct BoundWindow;
struct OrderedFiles;

enum class Phase : std::uint32_t { preparing, ordered, complete };

struct Manifest {
    JobIdentity identity{};
    Digest order_digest{};
    Digest catalog_digest{};
    Digest prefix_digest{};
    Phase phase = Phase::preparing;
    std::uint32_t page_rows = 0;
    std::uint64_t generation = 0;
    std::uint64_t input_rows = 0;
    std::uint64_t input_bytes = 0;
    std::uint64_t partitions = 0;
    std::uint64_t committed = 0;
    std::uint64_t committed_rows = 0;
    std::uint64_t initial_runs = 0;
    std::uint64_t merge_rounds = 0;
    std::uint64_t merged_runs = 0;
    std::uint64_t comparisons = 0;
    std::uint64_t in_memory_rows = 0;
};

struct CommittedPartition {
    std::uint64_t ordinal;
    std::uint64_t first_row;
    std::uint64_t rows;
    std::uint64_t generation;
    Digest digest;
};

std::string_view phase_name(Phase phase);
fs::path manifest_path(const fs::path& root);
fs::path result_path(const fs::path& root, std::uint64_t ordinal, std::uint64_t generation);
fs::path staged_result_path(const fs::path& root, std::uint64_t ordinal, std::uint64_t generation);
File lock_job_writer(const fs::path& root, bool create);

Manifest create_job(const fs::path& root, const BoundWindow& bound, const JobIdentity& identity,
                    std::uint64_t input_bytes, std::uint64_t input_rows, std::uint32_t page_rows,
                    Metrics& metrics);
// Initializes an independent derived job that reuses the source job's ordered
// WKO1 files. The source is never opened for writing and the original input is
// neither scanned nor re-sorted: the order pages are hard-linked (copied across
// devices) into the target directory and referenced by a WKL1 linkage record.
Manifest create_derived_job(const fs::path& root, const fs::path& source_root,
                            const BoundWindow& bound, const JobIdentity& identity,
                            const Manifest& source, const OrderLinkage& linkage,
                            std::uint32_t page_rows, Metrics& metrics);
Manifest open_manifest(const fs::path& root, const Hooks* hooks, Metrics& metrics);
BoundWindow read_job_spec(const fs::path& root, const Manifest& manifest,
                          const Hooks* hooks, Metrics& metrics);
void discard_unpublished(const fs::path& root, const Manifest& manifest, Metrics& metrics);

void publish_order(const fs::path& root, Manifest& manifest, const OrderedFiles& files,
                   Metrics& metrics);
void commit_partition(const fs::path& root, Manifest& manifest, const Partition& partition,
                      std::uint32_t columns, Metrics& metrics, const Hooks* hooks);

class CommittedReader {
public:
    CommittedReader(const fs::path& root, const Manifest& manifest, const Hooks* hooks,
                     Metrics& metrics);
    CommittedPartition at(std::uint64_t ordinal) const;
    void verify(CatalogReader& catalog) const;

private:
    std::array<Byte, 80> record(std::uint64_t ordinal) const;
    File journal_;
    Manifest manifest_;
};

CommittedReader open_committed(const fs::path& root, const Manifest& manifest,
                               const Hooks* hooks, Metrics& metrics);

} // namespace wk
