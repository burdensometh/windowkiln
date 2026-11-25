#include "frame/cursor.hpp"

#include <algorithm>

namespace wk {

PeerCursor::PeerCursor(PartitionReader& reader) : reader_(reader) {}

PeerSpan PeerCursor::group_at(std::uint64_t local) {
    if (local >= reader_.size() || (group_ && local < group_->begin)) {
        throw std::out_of_range("peer cursor requires a current or later partition row");
    }
    while (!group_ || local >= group_->end) {
        const auto begin = group_ ? group_->end : 0;
        const auto dense = group_ ? group_->dense_rank + 1 : 1;
        const auto key = reader_.key(begin).order;
        auto end = begin + 1;
        while (end < reader_.size() && reader_.key(end).order == key) {
            ++end;
        }
        group_ = PeerSpan{begin, end, dense, key};
    }
    return *group_;
}

FrameCursor::FrameCursor(PartitionReader& reader, const BoundWindow& bound)
    : reader_(reader), bound_(bound), peers_(reader) {}

FrameSpan FrameCursor::rows_span(std::uint64_t local) const {
    const auto& spec = bound_.spec.frame;
    const auto limit = static_cast<Wide>(reader_.size());
    const auto current = static_cast<Wide>(local);
    const auto start = spec.start.kind == BoundKind::unbounded_preceding
                           ? 0
                           : current + relative_offset(spec.start);
    const auto end = spec.end.kind == BoundKind::unbounded_following
                         ? limit
                         : current + relative_offset(spec.end) + 1;
    // For an entirely exterior frame, both endpoints land on the same edge.
    return {static_cast<std::uint64_t>(std::clamp(start, Wide{0}, limit)),
            static_cast<std::uint64_t>(std::clamp(end, Wide{0}, limit))};
}

Wide FrameCursor::coordinate(std::int64_t key) const {
    const auto wide = static_cast<Wide>(key);
    return bound_.spec.direction == Direction::descending ? -wide : wide;
}

FrameSpan FrameCursor::non_null_extent() {
    if (non_null_) {
        return *non_null_;
    }
    const bool nulls_first = bound_.spec.nulls == NullOrder::first;
    std::uint64_t lo = 0;
    std::uint64_t hi = reader_.size();
    while (lo < hi) {
        const auto mid = lo + (hi - lo) / 2;
        const bool present = reader_.key(mid).order.has_value();
        if (present == nulls_first) {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    non_null_ = nulls_first ? FrameSpan{lo, reader_.size()} : FrameSpan{0, lo};
    return *non_null_;
}

FrameSpan FrameCursor::range_span(const PeerSpan& peer) {
    const auto& spec = bound_.spec.frame;
    const auto endpoint = [&](FrameBound bound, bool upper) {
        if (bound.kind == BoundKind::unbounded_preceding) {
            return std::uint64_t{0};
        }
        if (bound.kind == BoundKind::unbounded_following) {
            return reader_.size();
        }
        if (!peer.key || bound.kind == BoundKind::current) {
            return upper ? peer.end : peer.begin;
        }
        const auto threshold = coordinate(*peer.key) + relative_offset(bound);
        const auto extent = non_null_extent();
        auto lo = extent.begin;
        auto hi = extent.end;
        while (lo < hi) {
            const auto mid = lo + (hi - lo) / 2;
            const auto axis = coordinate(reader_.key(mid).order.value());
            const bool before = axis < threshold || (upper && axis == threshold);
            if (before) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    };
    return {endpoint(spec.start, false), endpoint(spec.end, true)};
}

std::optional<FramedRow> FrameCursor::next() {
    if (next_ == reader_.size()) {
        return std::nullopt;
    }
    const auto local = next_;
    const auto peer = peers_.group_at(local);
    const auto frame = bound_.spec.frame.unit == FrameUnit::rows ? rows_span(local) : range_span(peer);
    if (frame.begin > frame.end || frame.end > reader_.size()) {
        throw std::logic_error("frame resolver returned a reversed or exterior span");
    }
    ++next_;
    return FramedRow{local, frame, peer};
}

std::size_t FrameCursor::next(std::span<FramedRow> rows) {
    std::size_t assigned = 0;
    for (auto& row : rows) {
        auto frame = next();
        if (!frame) {
            break;
        }
        row = *frame;
        ++assigned;
    }
    return assigned;
}

} // namespace wk
