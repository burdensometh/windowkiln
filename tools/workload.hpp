#pragma once

#include "execute/engine.hpp"

#include <limits>

namespace wk::workload {

enum class Shape { sample, peer, hot_partition, wide, tiny_budget, mostly_sorted };

struct Generator {
    std::uint64_t seed;

    std::uint64_t next() {
        auto value = (seed += 0x9e3779b97f4a7c15ULL);
        value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9ULL;
        value = (value ^ (value >> 27)) * 0x94d049bb133111ebULL;
        return value ^ (value >> 31);
    }
};

inline Schema schema() {
    return {{"p"}, {"k"}, {"amount"}, {"weight"}, {"unused", ColumnType::int64, false}};
}

inline WindowSpec spec(Shape shape) {
    auto result = parse_spec(
        "partition=p\norder=k\ndirection=asc\nframe=range,preceding:2,following:3\n"
        "project=amount,weight\n"
        "functions=sum:amount:total,count:amount:present,count_all:physical,"
        "row_number:rn,rank:rnk,dense_rank:dense,sum:weight:weight_total,"
        "lag:amount:prev:1,lag:weight:prior:3:ignore\n");
    if (shape == Shape::wide) {
        result.frame = {FrameUnit::range, {BoundKind::preceding, 320}, {BoundKind::following, 320}};
    } else if (shape == Shape::peer) {
        result.frame = {FrameUnit::range, {BoundKind::current}, {BoundKind::current}};
    } else if (shape != Shape::sample) {
        result.frame = {FrameUnit::rows, {BoundKind::preceding, 2}, {BoundKind::following, 3}};
    }
    return result;
}

inline Cell partition(Shape shape, std::uint64_t ordinal, std::uint64_t random) {
    switch (shape) {
    case Shape::sample:
        if (ordinal % 7 == 0) {
            return {};
        }
        return static_cast<std::int64_t>(ordinal % 3);
    case Shape::peer:
    case Shape::wide:
        return 0;
    case Shape::hot_partition:
        return random % 32 == 0 ? 1 : 0;
    case Shape::tiny_budget:
        return static_cast<std::int64_t>(random % 19);
    case Shape::mostly_sorted:
        return 0;
    }
    throw std::logic_error("invalid workload shape");
}

inline Cell key(Shape shape, std::uint64_t ordinal, std::uint64_t random) {
    switch (shape) {
    case Shape::sample:
        if (ordinal % 11 == 0) {
            return {};
        }
        if (ordinal % 53 == 0) {
            return std::numeric_limits<std::int64_t>::min();
        }
        if (ordinal % 47 == 0) {
            return std::numeric_limits<std::int64_t>::max();
        }
        return static_cast<std::int64_t>(random % 21) - 10;
    case Shape::peer:
        return ordinal % 5 != 0 ? 42 : static_cast<std::int64_t>(random % 40);
    case Shape::wide:
        return static_cast<std::int64_t>(random % 1700);
    case Shape::hot_partition:
    case Shape::tiny_budget:
        if (random % 23 == 0) {
            return {};
        }
        return static_cast<std::int64_t>(random % 4096);
    case Shape::mostly_sorted:
        return static_cast<std::int64_t>(ordinal / 2) - (ordinal % 191 == 0 ? 100 : 0);
    }
    throw std::logic_error("invalid workload shape");
}

inline void write(const fs::path& path, Shape shape, std::uint64_t rows, std::uint64_t seed) {
    BatchWriter writer(path, schema());
    writer.append(ColumnBatch(schema().size(), 0, 0));
    constexpr std::uint32_t batch_rows[] = {9, 17, 31, 6, 67, 29, 13};
    Generator random{seed};
    std::size_t batch_number = 0;
    for (RowOrdinal first = 0; first < rows;) {
        const auto count = static_cast<std::uint32_t>(std::min<std::uint64_t>(
            rows - first, batch_rows[batch_number % std::size(batch_rows)]));
        ColumnBatch batch(5, count, first);
        for (std::size_t row = 0; row < count; ++row) {
            const auto ordinal = batch.ordinal(row);
            const auto p = partition(shape, ordinal, random.next());
            const auto k = key(shape, ordinal, random.next());
            const auto amount = static_cast<std::int64_t>(random.next() % 500) - 250;
            const auto weight = static_cast<std::int64_t>(random.next() % 250) - 30;
            batch.column(0).put(row, p);
            batch.column(1).put(row, k);
            if (ordinal % 9 != 0 && (shape != Shape::sample || p != Cell(2))) {
                batch.column(2).put(row, ordinal % 41 == 0
                                             ? std::numeric_limits<std::int64_t>::max() : amount);
            }
            if (ordinal % 6 != 0) {
                batch.column(3).put(row, weight);
            }
            batch.column(4).put(row, 73);
        }
        writer.append(batch);
        first += count;
        ++batch_number;
        if (batch_number % 7 == 0) {
            writer.append(ColumnBatch(5, 0, first));
        }
    }
    writer.finish();
}

} // namespace wk::workload
