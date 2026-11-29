#pragma once

#include "sort/order.hpp"

namespace wk {

struct PeerSpan {
    std::uint64_t begin;
    std::uint64_t end;
    std::uint64_t dense_rank;
    Cell key;
};

struct FrameSpan {
    std::uint64_t begin;
    std::uint64_t end;
    std::uint64_t size() const noexcept { return end - begin; }
    bool operator==(const FrameSpan&) const = default;
};

struct FramedRow {
    std::uint64_t local;
    FrameSpan frame;
    PeerSpan peer;
};

class PeerCursor {
public:
    explicit PeerCursor(PartitionReader& reader);
    PeerSpan group_at(std::uint64_t local);

private:
    PartitionReader& reader_;
    std::optional<PeerSpan> group_;
};

// Resolves zero-based peer-group indexes to partition row positions. Each
// consecutive equal-key run — including a NULL run that crosses page
// boundaries — counts as exactly one group, and numbering restarts in every
// partition.
class GroupLocator {
public:
    explicit GroupLocator(PartitionReader& reader);
    // First row of the given peer group, or the partition size when the
    // partition has fewer groups. Indexes must arrive non-decreasing.
    std::uint64_t first_row(std::uint64_t group);

private:
    PartitionReader& reader_;
    PeerCursor peers_;
    std::uint64_t group_ = 0;
    std::uint64_t row_ = 0;
};

class FrameCursor {
public:
    FrameCursor(PartitionReader& reader, const BoundWindow& bound);
    std::optional<FramedRow> next();
    std::size_t next(std::span<FramedRow> rows);

private:
    FrameSpan rows_span(std::uint64_t local) const;
    FrameSpan range_span(const PeerSpan& peer);
    FrameSpan groups_span(const PeerSpan& peer);
    FrameSpan non_null_extent();
    Wide coordinate(std::int64_t key) const;

    PartitionReader& reader_;
    const BoundWindow& bound_;
    PeerCursor peers_;
    GroupLocator group_start_;
    GroupLocator group_end_;
    std::uint64_t next_ = 0;
    std::optional<FrameSpan> non_null_;
};

} // namespace wk
