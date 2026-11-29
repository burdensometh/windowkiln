#include "spill/catalog.hpp"

#include <vector>

namespace wk {
namespace {

std::vector<Cell> partition_key(const Partition& partition, bool composite) {
    if (composite) {
        return {partition.key, partition.key2};
    }
    return {partition.key};
}

// Partition keys order lexicographically with NULL sorting before every present value.
bool key_less(std::span<const Cell> left, std::span<const Cell> right) {
    return std::lexicographical_compare(left.begin(), left.end(), right.begin(), right.end(),
                                        [](Cell a, Cell b) {
                                            if (!a || !b) {
                                                return !a && b.has_value();
                                            }
                                            return *a < *b;
                                        });
}

void encode(std::span<Byte> bytes, const Partition& partition, bool composite) {
    put_le(bytes, 0, partition.first_row);
    put_le(bytes, 8, partition.rows);
    put_le(bytes, 16, partition.key.value_or(0));
    bytes[24] = static_cast<Byte>(partition.key.has_value());
    if (composite) {
        put_le(bytes, 32, partition.key2.value_or(0));
        bytes[40] = static_cast<Byte>(partition.key2.has_value());
    }
}

Partition decode(std::span<const Byte> bytes, std::uint64_t ordinal, bool composite) {
    const auto key = load_le<std::int64_t>(bytes, 16);
    const auto has_key = std::to_integer<unsigned>(bytes[24]);
    const auto rows = load_le<std::uint64_t>(bytes, 8);
    if (has_key > 1 || (has_key == 0 && key != 0) || rows == 0) {
        throw FormatError("invalid WKO1 partition entry");
    }
    Cell second{};
    if (composite) {
        require_zero(bytes.subspan(41, 23), "WKO1 partition entry");
        const auto key2 = load_le<std::int64_t>(bytes, 32);
        const auto has_key2 = std::to_integer<unsigned>(bytes[40]);
        if (has_key2 > 1 || (has_key2 == 0 && key2 != 0)) {
            throw FormatError("invalid WKO1 partition entry");
        }
        second = has_key2 ? Cell(key2) : Cell{};
    } else {
        require_zero(bytes.subspan(25, 7), "WKO1 partition entry");
    }
    return {ordinal, load_le<std::uint64_t>(bytes, 0), rows,
            has_key ? Cell(key) : Cell{}, second};
}

} // namespace

CatalogWriter::CatalogWriter(const fs::path& path, const JobIdentity& identity,
                             std::uint32_t partition_columns, Budget& memory, Metrics& metrics)
    : bytes_(catalog_page_rows *
                 (partition_columns > 1 ? catalog_composite_entry_bytes : catalog_entry_bytes),
             &memory),
      file_(path, {PageRole::catalog, identity, 0, 1, partition_columns, catalog_page_rows}, &metrics),
      composite_(partition_columns > 1) {}

void CatalogWriter::append(const Partition& partition) {
    if (partition.ordinal != partitions_ || partition.first_row != rows_ || partition.rows == 0 ||
        (last_key_.has_value() && !key_less(*last_key_, partition_key(partition, composite_)))) {
        throw std::logic_error("partition catalog is not a contiguous increasing sequence");
    }
    const auto entry_bytes = composite_ ? catalog_composite_entry_bytes : catalog_entry_bytes;
    const auto at = pending_ * entry_bytes;
    encode(std::span(bytes_).subspan(at, entry_bytes), partition, composite_);
    last_key_.emplace(partition_key(partition, composite_));
    rows_ = checked_add(rows_, partition.rows);
    ++partitions_;
    ++pending_;
    if (pending_ == catalog_page_rows) {
        flush();
    }
}

void CatalogWriter::flush() {
    const auto entry_bytes = composite_ ? catalog_composite_entry_bytes : catalog_entry_bytes;
    file_.append(pending_, std::span(bytes_).first(pending_ * entry_bytes));
    pending_ = 0;
}

void CatalogWriter::finish() {
    if (pending_) {
        flush();
    }
    file_.finish();
}

CatalogReader::CatalogReader(const fs::path& path, const JobIdentity& identity,
                             Budget& memory, const Hooks* hooks, Metrics& metrics)
    : file_(path, PageRole::catalog, identity, hooks, &metrics),
      bytes_(catalog_page_rows * catalog_composite_entry_bytes, &memory) {
    require_descriptor(file_.descriptor(), 0, 1, file_.descriptor().columns);
    if (file_.descriptor().rows_per_page != catalog_page_rows) {
        throw FormatError("WKO1 catalog has unsupported page row count");
    }
    if (file_.descriptor().columns != 1 && file_.descriptor().columns != 2) {
        throw FormatError("WKO1 catalog has an unsupported partition key count");
    }
    composite_ = file_.descriptor().columns == 2;
}

Partition CatalogReader::at(std::uint64_t ordinal) {
    if (ordinal >= partitions()) {
        throw std::out_of_range("partition catalog ordinal");
    }
    const auto entry_bytes = composite_ ? catalog_composite_entry_bytes : catalog_entry_bytes;
    const auto page = ordinal / catalog_page_rows;
    if (page_ != page) {
        page_.reset();
        entry_ = file_.read_page(page, bytes_);
        if (entry_.bytes != entry_.rows * entry_bytes) {
            throw FormatError("WKO1 catalog page length mismatch");
        }
        page_ = page;
    }
    const auto offset = (ordinal % catalog_page_rows) * entry_bytes;
    return decode(std::span(bytes_).subspan(as_size(offset), entry_bytes), ordinal, composite_);
}

void CatalogReader::verify(std::uint64_t expected_count, std::uint64_t expected_rows) {
    if (partitions() != expected_count) {
        throw FormatError("WKO1 partition count differs from manifest");
    }
    std::uint64_t rows = 0;
    std::uint64_t end = paged_header_bytes;
    std::optional<std::vector<Cell>> last_key;
    for (std::uint64_t ordinal = 0; ordinal < partitions(); ++ordinal) {
        const auto partition = at(ordinal);
        if (ordinal % catalog_page_rows == 0) {
            if (entry_.offset != end) {
                throw FormatError("WKO1 catalog page is outside its contiguous extent");
            }
            end = checked_add(end, entry_.bytes);
        }
        const auto key = partition_key(partition, composite_);
        if (partition.first_row != rows ||
            (last_key.has_value() && !key_less(*last_key, key))) {
            throw FormatError("WKO1 partition coordinates or key ordering mismatch");
        }
        rows = checked_add(rows, partition.rows);
        last_key.emplace(std::move(key));
    }
    file_.verify_end(end);
    if (rows != expected_rows) {
        throw FormatError("WKO1 catalog rows differ from manifest");
    }
}

} // namespace wk
