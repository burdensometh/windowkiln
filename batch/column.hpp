#pragma once

#include <cstddef>
#include <cstdint>
#include <memory_resource>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace wk {

using Byte = std::byte;
using RowOrdinal = std::uint64_t;
using Cell = std::optional<std::int64_t>;
using Wide = __int128_t;
using UWide = __uint128_t;

constexpr std::size_t max_columns = 64;
constexpr std::size_t max_name_bytes = 63;

enum class ColumnType : std::uint8_t {
    int64 = 1,
    uint64 = 2,
    int128 = 3
};

struct Field {
    std::string name;
    ColumnType type = ColumnType::int64;
    bool nullable = true;

    bool operator==(const Field&) const = default;
};

using Schema = std::vector<Field>;

std::size_t bitmap_bytes(std::size_t rows);
bool valid_at(std::span<const Byte> bitmap, std::size_t bit);
void set_valid(std::span<Byte> bitmap, std::size_t bit);
bool is_identifier(std::string_view name);
void validate_input_schema(const Schema& schema);

class ColumnSlice {
public:
    ColumnSlice(std::span<const std::int64_t> values,
                std::span<const Byte> validity, std::size_t bit_offset = 0);

    Cell value(std::size_t row) const;
    ColumnSlice slice(std::size_t begin, std::size_t length) const;
    std::size_t size() const noexcept { return values_.size(); }

private:
    std::span<const std::int64_t> values_;
    std::span<const Byte> validity_;
    std::size_t bit_offset_;
};

struct ColumnVector {
    explicit ColumnVector(std::pmr::memory_resource* memory);

    std::pmr::vector<std::int64_t> values;
    std::pmr::vector<Byte> validity;

    void resize(std::size_t rows);
    void put(std::size_t row, Cell value);
    ColumnSlice view() const;
};

class ColumnBatch {
public:
    ColumnBatch(std::size_t columns, std::size_t rows, RowOrdinal first,
                std::pmr::memory_resource* memory = std::pmr::get_default_resource());

    ColumnVector& column(std::size_t column);
    const ColumnVector& column(std::size_t column) const;
    RowOrdinal ordinal(std::size_t row) const;
    std::size_t rows() const noexcept { return rows_; }
    std::size_t columns() const noexcept { return data_.size(); }

    // A selection can leave physical gaps, so projected rows need not form a
    // contiguous ordinal range. Explicit ordinals take precedence over the
    // dense first + row mapping when present.
    bool has_explicit_ordinals() const noexcept { return !ordinals_.empty(); }
    void set_ordinals(std::pmr::vector<RowOrdinal> ordinals);

private:
    std::pmr::vector<ColumnVector> data_;
    std::pmr::vector<RowOrdinal> ordinals_;
    std::size_t rows_;
    RowOrdinal first_;
};

} // namespace wk
