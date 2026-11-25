#include "spill/catalog.hpp"

namespace wk {
namespace {

void encode(std::span<Byte> bytes, const Partition& partition) {
    put_le(bytes, 0, partition.first_row);
    put_le(bytes, 8, partition.rows);
    put_le(bytes, 16, partition.key.value_or(0));
    bytes[24] = static_cast<Byte>(partition.key.has_value());
}

Partition decode(std::span<const Byte> bytes, std::uint64_t ordinal) {
    const auto key = load_le<std::int64_t>(bytes, 16);
    const auto has_key = std::to_integer<unsigned>(bytes[24]);
    require_zero(bytes.subspan(25), "WKO1 partition entry");
    const auto rows = load_le<std::uint64_t>(bytes, 8);
    if (has_key > 1 || (has_key == 0 && key != 0) || rows == 0) {
        throw FormatError("invalid WKO1 partition entry");
    }
    return {ordinal, load_le<std::uint64_t>(bytes, 0), rows, has_key ? Cell(key) : Cell{}};
}

} // namespace

CatalogWriter::CatalogWriter(const fs::path& path, const JobIdentity& identity,
                             Budget& memory, Metrics& metrics)
    : bytes_(catalog_page_rows * catalog_entry_bytes, &memory),
      file_(path, {PageRole::catalog, identity, 0, 1, 1, catalog_page_rows}, &metrics) {}

void CatalogWriter::append(const Partition& partition) {
    if (partition.ordinal != partitions_ || partition.first_row != rows_ || partition.rows == 0 ||
        (last_key_.has_value() && partition.key <= *last_key_)) {
        throw std::logic_error("partition catalog is not a contiguous increasing sequence");
    }
    const auto at = pending_ * catalog_entry_bytes;
    encode(std::span(bytes_).subspan(at, catalog_entry_bytes), partition);
    last_key_.emplace(partition.key);
    rows_ = checked_add(rows_, partition.rows);
    ++partitions_;
    ++pending_;
    if (pending_ == catalog_page_rows) {
        flush();
    }
}

void CatalogWriter::flush() {
    file_.append(pending_, std::span(bytes_).first(pending_ * catalog_entry_bytes));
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
      bytes_(catalog_page_rows * catalog_entry_bytes, &memory) {
    require_descriptor(file_.descriptor(), 0, 1, 1);
    if (file_.descriptor().rows_per_page != catalog_page_rows) {
        throw FormatError("WKO1 catalog has unsupported page row count");
    }
}

Partition CatalogReader::at(std::uint64_t ordinal) {
    if (ordinal >= partitions()) {
        throw std::out_of_range("partition catalog ordinal");
    }
    const auto page = ordinal / catalog_page_rows;
    if (page_ != page) {
        page_.reset();
        entry_ = file_.read_page(page, bytes_);
        if (entry_.bytes != entry_.rows * catalog_entry_bytes) {
            throw FormatError("WKO1 catalog page length mismatch");
        }
        page_ = page;
    }
    const auto offset = (ordinal % catalog_page_rows) * catalog_entry_bytes;
    return decode(std::span(bytes_).subspan(as_size(offset), catalog_entry_bytes), ordinal);
}

void CatalogReader::verify(std::uint64_t expected_count, std::uint64_t expected_rows) {
    if (partitions() != expected_count) {
        throw FormatError("WKO1 partition count differs from manifest");
    }
    std::uint64_t rows = 0;
    std::uint64_t end = paged_header_bytes;
    std::optional<Cell> last_key;
    for (std::uint64_t ordinal = 0; ordinal < partitions(); ++ordinal) {
        const auto partition = at(ordinal);
        if (ordinal % catalog_page_rows == 0) {
            if (entry_.offset != end) {
                throw FormatError("WKO1 catalog page is outside its contiguous extent");
            }
            end = checked_add(end, entry_.bytes);
        }
        if (partition.first_row != rows || (last_key.has_value() && partition.key <= *last_key)) {
            throw FormatError("WKO1 partition coordinates or key ordering mismatch");
        }
        rows = checked_add(rows, partition.rows);
        last_key.emplace(partition.key);
    }
    file_.verify_end(end);
    if (rows != expected_rows) {
        throw FormatError("WKO1 catalog rows differ from manifest");
    }
}

} // namespace wk
