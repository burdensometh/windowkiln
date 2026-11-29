#pragma once

#include "execute/engine.hpp"

namespace wk {

// Everything needed to open a job's ordered WKO1 files when those pages carry
// the source job identity instead of the current manifest identity.
struct OrderSource {
    JobIdentity identity;
    BoundWindow bound;
    std::uint32_t page_rows;
};

// Loads the order linkage and rebuilds a BoundWindow whose scan coordinates
// address the source ordered file's field layout. Returns std::nullopt for a
// job that owns its ordered files instead of deriving them.
std::optional<OrderSource> open_order_source(const fs::path& job, const BoundWindow& derived,
                                             const Manifest& manifest, const Hooks* hooks,
                                             Metrics& metrics);

// Validates that the derived specification shares the source total order and
// only references columns present in the source ordered data. Throws before
// the target job directory is touched on any incompatibility.
void require_order_compatible(const BoundWindow& source, const BoundWindow& derived);

// Creates an independent derived job from a source with published ordered
// data and starts (or resumes, when resume is set) its partition evaluation.
// The original input is never scanned and no sort runs are created.
RunReport derive_or_resume(const fs::path& source_job, const fs::path& target_job,
                           WindowSpec spec, const RunOptions& options, bool resume);

} // namespace wk
