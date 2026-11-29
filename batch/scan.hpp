#pragma once

#include "batch/file.hpp"

namespace wk {

// Translates arbitrarily sized input batches into projected, bounded windows.
// When a selection provider is supplied, each input batch contributes only its
// selected physical positions; the projected rows keep their original physical
// ordinals and empty batches advance the position by zero.
class ProjectedScan {
public:
    ProjectedScan(const fs::path& input, const Schema& expected_schema,
                  std::span<const std::uint16_t> slots, std::uint64_t expected_selected_rows,
                  const Hooks* hooks, Metrics& metrics, Budget& budget,
                  SelectionProvider selection = {});

    std::optional<ColumnBatch> next(std::uint32_t limit);
    void require_end();
    RowOrdinal position() const noexcept { return position_; }

private:
    bool find_nonempty_batch();

    BatchReader reader_;
    std::span<const std::uint16_t> slots_;
    SelectionProvider selection_;
    std::uint64_t expected_rows_;
    Budget& budget_;
    std::optional<BatchDescriptor> batch_;
    // Selected physical positions for the current batch. Held outside the
    // operator budget because the provider itself owns an untracked vector.
    SelectionPositions positions_;
    std::size_t offset_ = 0;
    RowOrdinal position_ = 0;
    bool finished_ = false;
};

} // namespace wk
