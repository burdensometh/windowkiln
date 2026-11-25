#include "spill/vector.hpp"

#include <algorithm>
#include <cstring>

namespace wk {
namespace {

std::size_t width_of(ColumnType type) {
    switch (type) {
    case ColumnType::int64: return sizeof(std::int64_t);
    case ColumnType::uint64: return sizeof(std::uint64_t);
    case ColumnType::int128: return sizeof(Wide);
    }
    throw std::logic_error("unsupported vector width");
}

} // namespace

VectorLayout::VectorLayout(std::span<const VectorField> fields, std::pmr::memory_resource* memory)
    : fields_(memory) {
    fields_.reserve(fields.size());
    for (auto field : fields) {
        fields_.push_back({field, 0, 0, width_of(field.type)});
    }
}

void VectorLayout::resize(std::uint32_t rows) {
    rows_ = rows;
    bytes_ = 0;
    for (auto& entry : fields_) {
        entry.offset = bytes_;
        entry.values = bytes_ + (entry.field.nullable ? bitmap_bytes(rows) : 0);
        bytes_ = entry.values + entry.width * rows;
    }
}

std::size_t VectorLayout::bytes_for(std::span<const VectorField> fields, std::uint32_t rows) {
    std::size_t total = 0;
    for (const auto field : fields) {
        total += width_of(field.type) * rows;
        if (field.nullable) {
            total += bitmap_bytes(rows);
        }
    }
    return total;
}

std::optional<Wide> VectorLayout::get(std::span<const Byte> page, std::size_t field,
                                      std::size_t row) const {
    const auto& entry = fields_.at(field);
    if (row >= rows_) {
        throw std::out_of_range("page vector row");
    }
    if (entry.field.nullable && !valid_at(page.subspan(entry.offset, bitmap_bytes(rows_)), row)) {
        return std::nullopt;
    }
    const auto offset = entry.values + row * entry.width;
    switch (entry.field.type) {
    case ColumnType::int64: return load_le<std::int64_t>(page, offset);
    case ColumnType::uint64: return load_le<std::uint64_t>(page, offset);
    case ColumnType::int128: return load_le<Wide>(page, offset);
    }
    throw std::logic_error("unsupported page vector field");
}

Cell VectorLayout::get_int64(std::span<const Byte> page, std::size_t field, std::size_t row) const {
    const auto& entry = fields_.at(field);
    if (entry.field.type != ColumnType::int64 || row >= rows_) {
        throw std::logic_error("int64 vector access has incompatible layout or coordinate");
    }
    if (entry.field.nullable && !valid_at(page.subspan(entry.offset, bitmap_bytes(rows_)), row)) {
        return std::nullopt;
    }
    return load_le<std::int64_t>(page, entry.values + row * sizeof(std::int64_t));
}

std::uint64_t VectorLayout::get_uint64(std::span<const Byte> page, std::size_t field,
                                        std::size_t row) const {
    const auto& entry = fields_.at(field);
    if (entry.field.type != ColumnType::uint64 || entry.field.nullable || row >= rows_) {
        throw std::logic_error("uint64 vector access has incompatible layout or coordinate");
    }
    return load_le<std::uint64_t>(page, entry.values + row * sizeof(std::uint64_t));
}

void VectorLayout::put(std::span<Byte> page, std::size_t field, std::size_t row,
                       std::optional<Wide> value) const {
    const auto& entry = fields_.at(field);
    if (row >= rows_ || (!value && !entry.field.nullable)) {
        throw std::logic_error("invalid vector write");
    }
    if (!value) {
        return;
    }
    if (entry.field.nullable) {
        set_valid(page.subspan(entry.offset, bitmap_bytes(rows_)), row);
    }
    const auto offset = entry.values + row * entry.width;
    switch (entry.field.type) {
    case ColumnType::int64:
        if (*value < std::numeric_limits<std::int64_t>::min() ||
            *value > std::numeric_limits<std::int64_t>::max()) {
            throw std::overflow_error("int64 vector value");
        }
        put_le(page, offset, static_cast<std::int64_t>(*value));
        return;
    case ColumnType::uint64:
        if (*value < 0 || *value > std::numeric_limits<std::uint64_t>::max()) {
            throw std::overflow_error("uint64 vector value");
        }
        put_le(page, offset, static_cast<std::uint64_t>(*value));
        return;
    case ColumnType::int128:
        put_le(page, offset, *value);
        return;
    }
    throw std::logic_error("unsupported vector write type");
}

std::span<const Byte> VectorLayout::compact(std::span<Byte> storage,
                                          std::uint32_t actual_rows) const {
    if (actual_rows == rows_) {
        return storage.first(bytes_);
    }
    if (actual_rows > rows_) {
        throw std::logic_error("short page cannot exceed its vector capacity");
    }
    std::size_t next = 0;
    for (const auto& entry : fields_) {
        if (entry.field.nullable) {
            const auto validity = bitmap_bytes(actual_rows);
            std::memmove(storage.data() + next, storage.data() + entry.offset, validity);
            if (actual_rows % 8 != 0) {
                storage[next + validity - 1] &= static_cast<Byte>((1u << (actual_rows % 8)) - 1u);
            }
            next += validity;
        }
        const auto bytes = actual_rows * entry.width;
        std::memmove(storage.data() + next, storage.data() + entry.values, bytes);
        next += bytes;
    }
    return storage.first(next);
}

void VectorLayout::validate(std::span<const Byte> payload) const {
    if (payload.size() != bytes_) {
        throw FormatError("vector page length does not match bound columns");
    }
    if (rows_ % 8 == 0) {
        return;
    }
    const auto mask = (1u << (rows_ % 8)) - 1u;
    for (const auto& entry : fields_) {
        if (entry.field.nullable &&
            (std::to_integer<unsigned>(payload[entry.values - 1]) & ~mask) != 0) {
            throw FormatError("vector page has nonzero padding validity");
        }
    }
}

VectorPageWriter::VectorPageWriter(const fs::path& path, PageDescriptor descriptor,
                                   std::span<const VectorField> fields, Budget& memory,
                                   Metrics& metrics)
    : layout_(fields, &memory),
      storage_(VectorLayout::bytes_for(fields, descriptor.rows_per_page), &memory),
      writer_(path, descriptor, &metrics) {
    layout_.resize(descriptor.rows_per_page);
}

void VectorPageWriter::advance() {
    ++filled_;
    if (filled_ == layout_.rows()) {
        flush();
    }
}

void VectorPageWriter::flush() {
    writer_.append(filled_, layout_.compact(storage_, filled_));
    filled_ = 0;
    std::fill(storage_.begin(), storage_.end(), Byte{});
}

void VectorPageWriter::finish() {
    if (filled_) {
        flush();
    }
    writer_.finish();
}

VectorPageReader::VectorPageReader(const fs::path& path, PageRole role, const JobIdentity& identity,
                                   std::span<const VectorField> fields, Budget& memory,
                                   const Hooks* hooks, Metrics* metrics, std::uint32_t expected)
    : reader_(path, role, identity, hooks, metrics), layout_(fields, &memory), storage_(&memory) {
    const auto& descriptor = reader_.descriptor();
    if (descriptor.rows_per_page != expected || descriptor.columns != fields.size()) {
        throw FormatError(path.string() + ": vector layout differs from bound plan");
    }
    storage_.resize(VectorLayout::bytes_for(fields, expected));
}

void VectorPageReader::seek(std::uint64_t row) {
    if (row >= descriptor().rows) {
        throw std::out_of_range("vector reader row outside file");
    }
    load(row / descriptor().rows_per_page);
}

void VectorPageReader::load(std::uint64_t page) {
    if (cached_ == page) {
        return;
    }
    cached_.reset();
    auto entry = reader_.read_page(page, storage_);
    layout_.resize(entry.rows);
    layout_.validate(std::span(storage_).first(as_size(entry.bytes)));
    entry_ = entry;
    cached_ = page;
}

std::size_t VectorPageReader::slot(std::uint64_t row) const {
    if (!cached_ || row < entry_.first_row || row - entry_.first_row >= entry_.rows) {
        throw std::logic_error("requested row is outside the current page");
    }
    return static_cast<std::size_t>(row - entry_.first_row);
}

} // namespace wk
