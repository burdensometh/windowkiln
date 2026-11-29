#pragma once

#include "batch/file.hpp"

namespace wk {

// Translates arbitrarily sized input batches into projected, bounded windows.
class ProjectedScan {
public:
    ProjectedScan(const fs::path& input, const Schema& expected_schema,
                  std::span<const std::uint16_t> slots, std::uint64_t expected_rows,
                  const Hooks* hooks, Metrics& metrics, Budget& budget);

    std::optional<ColumnBatch> next(std::uint32_t limit);
    // Advances past already-persisted input rows without projecting their payloads.
    // Only batch descriptors are consumed; rows before the target are never re-read.
    void skip_to(RowOrdinal target);
    void require_end();
    RowOrdinal position() const noexcept { return position_; }

private:
    bool find_nonempty_batch();

    BatchReader reader_;
    std::span<const std::uint16_t> slots_;
    std::uint64_t expected_rows_;
    Budget& budget_;
    std::optional<BatchDescriptor> batch_;
    std::uint32_t offset_ = 0;
    RowOrdinal position_ = 0;
    bool finished_ = false;
};

} // namespace wk
