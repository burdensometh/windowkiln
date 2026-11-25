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

class FrameCursor {
public:
    FrameCursor(PartitionReader& reader, const BoundWindow& bound);
    std::optional<FramedRow> next();
    std::size_t next(std::span<FramedRow> rows);

private:
    FrameSpan rows_span(std::uint64_t local) const;
    FrameSpan range_span(const PeerSpan& peer);
    FrameSpan non_null_extent();
    Wide coordinate(std::int64_t key) const;

    PartitionReader& reader_;
    const BoundWindow& bound_;
    PeerCursor peers_;
    std::uint64_t next_ = 0;
    std::optional<FrameSpan> non_null_;
};

} // namespace wk
