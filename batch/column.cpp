#include "batch/column.hpp"

#include <limits>
#include <stdexcept>
#include <string_view>
#include <unordered_set>

namespace wk {

std::size_t bitmap_bytes(std::size_t rows) {
    return rows / 8 + (rows % 8 != 0);
}

bool valid_at(std::span<const Byte> bitmap, std::size_t bit) {
    return (std::to_integer<unsigned>(bitmap[bit / 8]) & (1u << (bit % 8))) != 0;
}

void set_valid(std::span<Byte> bitmap, std::size_t bit) {
    bitmap[bit / 8] |= static_cast<Byte>(1u << (bit % 8));
}

bool is_identifier(std::string_view name) {
    if (name.empty() || name.size() > max_name_bytes) {
        return false;
    }
    auto alpha = [](char ch) {
        return (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || ch == '_';
    };
    if (!alpha(name.front())) {
        return false;
    }
    for (char ch : name.substr(1)) {
        if (!alpha(ch) && (ch < '0' || ch > '9')) {
            return false;
        }
    }
    return true;
}

void validate_input_schema(const Schema& schema) {
    if (schema.empty() || schema.size() > max_columns) {
        throw std::invalid_argument("input schema must have between 1 and 64 columns");
    }
    std::unordered_set<std::string_view> names;
    std::unordered_set<std::uint64_t> ids;
    bool identified = false;
    for (const auto& field : schema) {
        if (!is_identifier(field.name) || !names.insert(field.name).second) {
            throw std::invalid_argument("invalid or duplicate input column: " + field.name);
        }
        if (field.type != ColumnType::int64) {
            throw std::invalid_argument("WKCB inputs support int64 columns");
        }
        if (field.id != 0) {
            identified = true;
            if (!ids.insert(field.id).second) {
                throw std::invalid_argument("duplicate stable column id " + std::to_string(field.id));
            }
        }
    }
    if (identified && ids.size() != schema.size()) {
        throw std::invalid_argument("WKCB2 requires a nonzero unique id for every column");
    }
}

ColumnSlice::ColumnSlice(std::span<const std::int64_t> values,
                         std::span<const Byte> validity, std::size_t bit_offset)
    : values_(values), validity_(validity), bit_offset_(bit_offset) {
    if (bit_offset > std::numeric_limits<std::size_t>::max() - values.size() ||
        bitmap_bytes(bit_offset + values.size()) > validity.size()) {
        throw std::out_of_range("column slice exceeds validity storage");
    }
}

Cell ColumnSlice::value(std::size_t row) const {
    if (row >= size()) {
        throw std::out_of_range("column slice row");
    }
    if (valid_at(validity_, bit_offset_ + row)) {
        return values_[row];
    }
    return std::nullopt;
}

ColumnSlice ColumnSlice::slice(std::size_t begin, std::size_t length) const {
    if (begin > size() || length > size() - begin) {
        throw std::out_of_range("column subslice");
    }
    return ColumnSlice(values_.subspan(begin, length), validity_, bit_offset_ + begin);
}

ColumnVector::ColumnVector(std::pmr::memory_resource* memory)
    : values(memory), validity(memory) {}

void ColumnVector::resize(std::size_t rows) {
    values.assign(rows, 0);
    validity.assign(bitmap_bytes(rows), Byte{});
}

void ColumnVector::put(std::size_t row, Cell value) {
    values.at(row) = value.value_or(0);
    const auto mask = static_cast<Byte>(1u << (row % 8));
    if (value.has_value()) {
        validity[row / 8] |= mask;
    } else {
        validity[row / 8] &= ~mask;
    }
}

ColumnSlice ColumnVector::view() const {
    return ColumnSlice(values, validity);
}

ColumnBatch::ColumnBatch(std::size_t columns, std::size_t rows, RowOrdinal first,
                         std::pmr::memory_resource* memory)
    : data_(memory), rows_(rows), first_(first) {
    if (rows > std::numeric_limits<RowOrdinal>::max() - first) {
        throw std::overflow_error("row ordinal overflow");
    }
    data_.reserve(columns);
    for (std::size_t col = 0; col < columns; ++col) {
        data_.emplace_back(memory);
        data_.back().resize(rows);
    }
}

ColumnVector& ColumnBatch::column(std::size_t column) {
    return data_.at(column);
}

const ColumnVector& ColumnBatch::column(std::size_t column) const {
    return data_.at(column);
}

RowOrdinal ColumnBatch::ordinal(std::size_t row) const {
    if (row >= rows_) {
        throw std::out_of_range("batch row ordinal");
    }
    return first_ + row;
}

} // namespace wk
