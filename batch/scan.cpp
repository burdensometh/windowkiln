#include "batch/scan.hpp"

#include <algorithm>

namespace wk {

ProjectedScan::ProjectedScan(const fs::path& input, const Schema& expected_schema,
                             std::span<const std::uint16_t> slots, std::uint64_t expected_rows,
                             const Hooks* hooks, Metrics& metrics, Budget& budget,
                             SelectionProvider selection)
    : reader_(input, hooks, &metrics), slots_(slots), selection_(std::move(selection)),
      expected_rows_(expected_rows), budget_(budget) {
    if (reader_.schema() != expected_schema) {
        throw FormatError("input schema changed after binding");
    }
}

bool ProjectedScan::find_nonempty_batch() {
    if (finished_) {
        return false;
    }
    if (!selection_) {
        // Frozen path, unchanged: walk physical batches and project contiguous
        // ranges. Empty batches advance by their (zero) physical length.
        while (!batch_ || offset_ == batch_->rows) {
            batch_ = reader_.next(false);
            offset_ = 0;
            if (!batch_) {
                if (position_ != expected_rows_) {
                    throw FormatError("prepared row count differs from projection scan");
                }
                finished_ = true;
                return false;
            }
        }
        return true;
    }
    while (offset_ == positions_.size()) {
        batch_ = reader_.next(false);
        positions_.clear();
        offset_ = 0;
        if (!batch_) {
            if (position_ != expected_rows_) {
                throw FormatError("selected row count differs from projection scan");
            }
            finished_ = true;
            return false;
        }
        if (auto selected = selection_(*batch_)) {
            positions_.assign(selected->begin(), selected->end());
        } else {
            // An absent optional selects the whole batch; an empty vector
            // selects no rows and simply advances past the batch.
            positions_.resize(batch_->rows);
            for (std::uint32_t row = 0; row < batch_->rows; ++row) {
                positions_[row] = row;
            }
        }
    }
    return true;
}

std::optional<ColumnBatch> ProjectedScan::next(std::uint32_t limit) {
    if (limit == 0) {
        throw std::invalid_argument("projected scan requires a positive row limit");
    }
    if (!find_nonempty_batch()) {
        return std::nullopt;
    }
    if (!selection_) {
        const auto rows = std::min<std::uint32_t>(
            limit, batch_->rows - static_cast<std::uint32_t>(offset_));
        if (rows > expected_rows_ - position_) {
            throw FormatError("projection exceeds the prepared input row count");
        }
        auto result = reader_.project(*batch_, static_cast<std::uint32_t>(offset_), rows, slots_,
                                      &budget_);
        offset_ += rows;
        position_ = checked_add(position_, rows);
        return result;
    }
    const auto remaining = positions_.size() - offset_;
    const auto rows = std::min<std::size_t>(limit, remaining);
    if (rows > expected_rows_ - position_) {
        throw FormatError("projection exceeds the prepared selected row count");
    }
    std::span<const std::uint32_t> span(positions_.data() + offset_, rows);
    auto result = reader_.project_rows(*batch_, span, slots_, &budget_);
    offset_ += rows;
    position_ = checked_add(position_, rows);
    return result;
}

void ProjectedScan::require_end() {
    if (find_nonempty_batch()) {
        throw FormatError("input has rows beyond the prepared projection");
    }
}

} // namespace wk
