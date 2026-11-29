#include "batch/scan.hpp"

#include <algorithm>

namespace wk {

ProjectedScan::ProjectedScan(const fs::path& input, const Schema& expected_schema,
                             std::span<const std::uint16_t> slots, std::uint64_t expected_rows,
                             const Hooks* hooks, Metrics& metrics, Budget& budget)
    : reader_(input, hooks, &metrics), slots_(slots), expected_rows_(expected_rows),
      budget_(budget) {
    if (reader_.schema() != expected_schema) {
        throw FormatError("input schema changed after binding");
    }
}

bool ProjectedScan::find_nonempty_batch() {
    if (finished_) {
        return false;
    }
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
        if (batch_->first != position_) {
            throw FormatError("batch projection started at an unexpected row ordinal");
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
    const auto rows = std::min(limit, batch_->rows - offset_);
    if (rows > expected_rows_ - position_) {
        throw FormatError("projection exceeds the prepared input row count");
    }
    auto result = reader_.project(*batch_, offset_, rows, slots_, &budget_);
    offset_ += rows;
    position_ += rows;
    return result;
}

void ProjectedScan::skip_to(RowOrdinal target) {
    if (target < position_ || target > expected_rows_) {
        throw std::invalid_argument("projected scan skip target is outside its extent");
    }
    while (position_ < target) {
        if (!find_nonempty_batch()) {
            throw FormatError("input ended before the scan could reach its durable frontier");
        }
        const auto advance = std::min<std::uint64_t>(batch_->rows - offset_, target - position_);
        offset_ += static_cast<std::uint32_t>(advance);
        position_ += advance;
    }
}

void ProjectedScan::require_end() {
    if (find_nonempty_batch()) {
        throw FormatError("input has rows beyond the prepared projection");
    }
}

} // namespace wk
