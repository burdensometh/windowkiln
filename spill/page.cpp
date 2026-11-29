#include "spill/page.hpp"

#include <algorithm>

namespace wk {
namespace {

constexpr std::size_t max_page_columns = 2 * max_columns + 8;

Tag role_tag(PageRole role) {
    switch (role) {
    case PageRole::run:
    case PageRole::key_run: return tag("WKR1");
    case PageRole::ordered:
    case PageRole::catalog: return tag("WKO1");
    case PageRole::result: return tag("WKOUT1");
    case PageRole::payload: return tag("WKP1");
    }
    throw std::logic_error("unknown page role");
}

std::array<Byte, paged_header_bytes> header_for(const PageDescriptor& descriptor) {
    std::array<Byte, paged_header_bytes> bytes{};
    put_common(bytes, {role_tag(descriptor.role), paged_header_bytes});
    put_digest(bytes, 16, descriptor.identity.input);
    put_digest(bytes, 48, descriptor.identity.spec);
    put_digest(bytes, 80, descriptor.identity.comparator);
    put_le(bytes, 112, descriptor.ordinal);
    put_le(bytes, 120, descriptor.generation);
    put_le(bytes, 128, descriptor.columns);
    put_le(bytes, 132, descriptor.rows_per_page);
    put_le(bytes, 136, descriptor.rows);
    put_le(bytes, 144, descriptor.pages);
    put_le(bytes, 152, descriptor.index_offset);
    put_le(bytes, 160, static_cast<std::uint32_t>(descriptor.role));
    seal_crc(bytes);
    return bytes;
}

void check_widths(const PageDescriptor& descriptor) {
    if (descriptor.rows_per_page == 0 || descriptor.rows_per_page > max_page_rows ||
        descriptor.columns == 0 || descriptor.columns > max_page_columns) {
        throw FormatError("invalid paged-file dimensions");
    }
}

PageDescriptor read_header(const File& file, PageRole role, const JobIdentity& identity) {
    std::array<Byte, paged_header_bytes> bytes{};
    file.read_exact(0, bytes);
    check_common(bytes, {role_tag(role), paged_header_bytes});
    require_crc(bytes, "paged-file header");
    const JobIdentity found{get_digest(bytes, 16), get_digest(bytes, 48), get_digest(bytes, 80)};
    if (found != identity || load_le<std::uint32_t>(bytes, 160) != static_cast<std::uint32_t>(role)) {
        throw FormatError(file.path().string() + ": job identity or page role mismatch");
    }
    PageDescriptor descriptor{role, found,
                              load_le<std::uint64_t>(bytes, 112),
                              load_le<std::uint64_t>(bytes, 120),
                              load_le<std::uint32_t>(bytes, 128),
                              load_le<std::uint32_t>(bytes, 132),
                              load_le<std::uint64_t>(bytes, 136),
                              load_le<std::uint64_t>(bytes, 144),
                              load_le<std::uint64_t>(bytes, 152)};
    check_widths(descriptor);
    const auto page_rows = descriptor.rows_per_page;
    const auto expected_pages = descriptor.rows / page_rows + (descriptor.rows % page_rows != 0);
    if (descriptor.pages != expected_pages || descriptor.index_offset < paged_header_bytes ||
        checked_add(descriptor.index_offset, checked_mul(descriptor.pages, page_index_bytes)) !=
            file.size()) {
        throw FormatError(file.path().string() + ": invalid paged-file index extent");
    }
    return descriptor;
}

std::array<Byte, page_index_bytes> encode_index(const PageIndex& entry) {
    std::array<Byte, page_index_bytes> bytes{};
    put_le(bytes, 0, entry.first_row);
    put_le(bytes, 8, entry.offset);
    put_le(bytes, 16, entry.bytes);
    put_le(bytes, 24, entry.rows);
    put_le(bytes, 28, entry.crc);
    seal_crc(bytes);
    return bytes;
}

PageIndex decode_index(std::span<const Byte> bytes) {
    require_crc(bytes, "page index entry");
    require_zero(bytes.subspan(32, 4), "page index entry");
    return {load_le<std::uint64_t>(bytes, 0), load_le<std::uint64_t>(bytes, 8),
            load_le<std::uint64_t>(bytes, 16), load_le<std::uint32_t>(bytes, 24),
            load_le<std::uint32_t>(bytes, 28)};
}

} // namespace

PageWriter::PageWriter(const fs::path& path, PageDescriptor descriptor, Metrics* metrics)
    : output_(path, File::Mode::create, nullptr, metrics),
      index_(path.string() + ".index-stage", File::Mode::create, nullptr, metrics),
      descriptor_(descriptor), metrics_(metrics) {
    check_widths(descriptor_);
    if (descriptor_.rows || descriptor_.pages || descriptor_.index_offset) {
        throw std::logic_error("page writer requires an empty descriptor");
    }
    output_.write_exact(0, header_for(descriptor_));
    add_temporary(metrics_, paged_header_bytes);
}

PageWriter::~PageWriter() {
    if (!finished_) {
        try {
            erase_file(index_.path(), metrics_);
        } catch (...) {
            // A reopened job discards unreferenced temporary indexes.
        }
    }
}

void PageWriter::append(std::uint32_t rows, std::span<const Byte> payload) {
    if (finished_ || rows == 0 || rows > descriptor_.rows_per_page || payload.empty() ||
        (descriptor_.pages != 0 && last_page_rows_ != descriptor_.rows_per_page)) {
        throw std::logic_error("invalid page append or append after short page");
    }
    const PageIndex entry{descriptor_.rows, offset_, payload.size(), rows, Crc32::of(payload)};
    output_.write_exact(offset_, payload);
    add_temporary(metrics_, payload.size());
    index_.write_exact(checked_mul(descriptor_.pages, page_index_bytes), encode_index(entry));
    add_temporary(metrics_, page_index_bytes);
    descriptor_.rows = checked_add(descriptor_.rows, rows);
    ++descriptor_.pages;
    offset_ = checked_add(offset_, payload.size());
    last_page_rows_ = rows;
}

void PageWriter::finish() {
    if (finished_) {
        throw std::logic_error("paged writer already finished");
    }
    descriptor_.index_offset = offset_;
    std::array<Byte, 4096> buffer{};
    const auto index_length = checked_mul(descriptor_.pages, page_index_bytes);
    for (std::uint64_t read = 0; read < index_length;) {
        auto bytes = std::span(buffer).first(as_size(std::min<std::uint64_t>(index_length - read,
                                                                           buffer.size())));
        index_.read_exact(read, bytes);
        output_.write_exact(offset_, bytes);
        add_temporary(metrics_, bytes.size());
        read += bytes.size();
        offset_ = checked_add(offset_, bytes.size());
    }
    output_.write_exact(0, header_for(descriptor_));
    output_.sync();
    erase_file(index_.path(), metrics_);
    finished_ = true;
}

PageReader::PageReader(const fs::path& path, PageRole role, const JobIdentity& identity,
                       const Hooks* hooks, Metrics* metrics)
    : file_(path, File::Mode::read, hooks, metrics), metrics_(metrics),
      descriptor_(read_header(file_, role, identity)) {}

PageIndex PageReader::index(std::uint64_t page) const {
    if (page >= descriptor_.pages) {
        throw std::out_of_range("page number outside index");
    }
    std::array<Byte, page_index_bytes> bytes{};
    const auto location = descriptor_.index_offset + page * page_index_bytes;
    file_.read_exact(location, bytes);
    if (metrics_) {
        ++metrics_->index_reads;
    }
    const auto entry = decode_index(bytes);
    const auto first = page * descriptor_.rows_per_page;
    const auto rows = std::min<std::uint64_t>(descriptor_.rows_per_page, descriptor_.rows - first);
    if (entry.first_row != first || entry.rows != rows || entry.offset < paged_header_bytes ||
        entry.bytes == 0 || checked_add(entry.offset, entry.bytes) > descriptor_.index_offset) {
        throw FormatError(file_.path().string() + ": invalid index entry at page " +
                          std::to_string(page));
    }
    return entry;
}

PageIndex PageReader::read_page(std::uint64_t page, std::span<Byte> destination) const {
    return read_page(index(page), destination);
}

PageIndex PageReader::read_page(PageIndex entry, std::span<Byte> destination) const {
    if (entry.bytes > destination.size()) {
        throw FormatError(file_.path().string() + ": page exceeds bound encoded size");
    }
    const auto payload = destination.first(as_size(entry.bytes));
    file_.read_exact(entry.offset, payload);
    if (metrics_) {
        ++metrics_->page_reads;
    }
    if (Crc32::of(payload) != entry.crc) {
        throw FormatError(file_.path().string() + ": payload CRC32 mismatch at first row " +
                          std::to_string(entry.first_row));
    }
    return entry;
}

void PageReader::verify_end(std::uint64_t expected_offset) const {
    if (descriptor_.index_offset != expected_offset) {
        throw FormatError(file_.path().string() + ": index begins before or after final page");
    }
}

Digest PageReader::digest() const {
    return hash_file(file_);
}

void require_descriptor(const PageDescriptor& descriptor, std::uint64_t ordinal,
                        std::uint64_t generation, std::uint32_t columns) {
    if (descriptor.ordinal != ordinal || descriptor.generation != generation ||
        descriptor.columns != columns) {
        throw FormatError("paged-file source ordinal, generation or column count mismatch");
    }
}

PageHeaderInfo read_page_header(const fs::path& path) {
    std::array<Byte, paged_header_bytes> bytes{};
    {
        File file(path, File::Mode::read);
        file.read_exact(0, bytes);
    }
    const auto role = static_cast<PageRole>(load_le<std::uint32_t>(bytes, 160));
    switch (role) {
    case PageRole::run:
    case PageRole::key_run:
        check_common(bytes, {tag("WKR1"), paged_header_bytes});
        break;
    case PageRole::ordered:
    case PageRole::catalog:
        check_common(bytes, {tag("WKO1"), paged_header_bytes});
        break;
    case PageRole::result:
        check_common(bytes, {tag("WKOUT1"), paged_header_bytes});
        break;
    case PageRole::payload:
        check_common(bytes, {tag("WKP1"), paged_header_bytes});
        break;
    default:
        throw FormatError(path.string() + ": unknown paged-file role");
    }
    require_crc(bytes, "paged-file header");
    return {role, load_le<std::uint64_t>(bytes, 112), load_le<std::uint64_t>(bytes, 120),
            load_le<std::uint32_t>(bytes, 128), load_le<std::uint32_t>(bytes, 132),
            load_le<std::uint64_t>(bytes, 136)};
}

} // namespace wk
