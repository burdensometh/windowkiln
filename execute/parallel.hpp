#pragma once

#include "execute/engine.hpp"
#include "sort/order.hpp"

namespace wk {

// Largest number of partitions that may be evaluated at the same time without
// exceeding the shared memory account. One evaluation working set is always
// admissible, so a tight budget degrades to serial execution.
std::uint32_t parallel_width(const SortPlan& plan, std::size_t memory_bytes,
                             std::uint32_t requested);

// Evaluates every pending partition (manifest.committed..manifest.partitions).
//
// Workers evaluate different partitions concurrently and publish only staged
// result segments. A single coordinator then commits finished segments strictly
// in partition ordinal order, so a later partition that finishes early stays
// invisible until every earlier partition is committed. The generation of a
// partition is a pure function of its ordinal, which makes an interrupted
// evaluation resumable and guarantees a partition is committed at most once.
void evaluate_pending(const fs::path& job, Manifest& manifest, const BoundWindow& bound,
                      const SortPlan& plan, std::uint32_t width, Budget& memory,
                      Metrics& metrics, const Hooks* hooks);

} // namespace wk
