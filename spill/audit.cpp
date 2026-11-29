#include "spill/audit.hpp"

#include <algorithm>

namespace wk {
namespace {

class PageWalk {
public:
    PageWalk(const PageReader& reader, PageAudit& summary, const PageVisitor& visitor)
        : reader_(reader), summary_(summary), visitor_(visitor) {
        ++summary_.files;
    }

    void page(std::uint64_t number, const PageIndex& entry) {
        const auto& header = reader_.descriptor();
        if (number != next_ || entry.offset != end_ || entry.first_row != rows_) {
            throw FormatError(reader_.path().string() + ": noncontiguous page index");
        }
        end_ = checked_add(end_, entry.bytes);
        rows_ = checked_add(rows_, entry.rows);
        ++next_;
        ++summary_.pages;
        summary_.payload_bytes = checked_add(summary_.payload_bytes, entry.bytes);
        summary_.indexed_rows = checked_add(summary_.indexed_rows, entry.rows);
        if (visitor_) {
            visitor_({reader_.path(), header.role, header.ordinal, header.generation, number, entry});
        }
    }

    void finish() const {
        const auto& header = reader_.descriptor();
        reader_.verify_end(end_);
        if (next_ != header.pages || rows_ != header.rows) {
            throw FormatError(reader_.path().string() + ": page walk does not match header extent");
        }
    }

private:
    const PageReader& reader_;
    PageAudit& summary_;
    const PageVisitor& visitor_;
    std::uint64_t next_ = 0;
    std::uint64_t end_ = paged_header_bytes;
    std::uint64_t rows_ = 0;
};

void verify_digest(const PageReader& reader, const Digest& expected) {
    if (reader.digest() != expected) {
        throw FormatError(reader.path().string() + ": published SHA-256 mismatch");
    }
}

void walk_vectors(VectorPageReader& reader, PageAudit& summary, const PageVisitor& visitor) {
    PageWalk walk(reader.reader(), summary, visitor);
    for (std::uint64_t page = 0; page < reader.descriptor().pages; ++page) {
        reader.load(page);
        walk.page(page, reader.entry());
    }
    walk.finish();
}

void audit_order(const fs::path& root, const Manifest& manifest, const BoundWindow& bound,
                 Budget& memory, Metrics& metrics, const Hooks* hooks, PageAudit& summary,
                 const PageVisitor& visitor) {
    VectorPageReader reader(ordered_path(root), PageRole::ordered, manifest.identity,
                            order_fields(bound), memory, hooks, &metrics, manifest.page_rows);
    require_descriptor(reader.descriptor(), 0, 1, static_cast<std::uint32_t>(bound.scan_slots.size() + 1));
    if (reader.descriptor().rows != manifest.input_rows) {
        throw FormatError("WKO1 rows differ from manifest during page audit");
    }
    walk_vectors(reader, summary, visitor);
    verify_digest(reader.reader(), manifest.order_digest);
}

void audit_catalog(const CatalogReader& catalog, Budget& memory, PageAudit& summary,
                   const PageVisitor& visitor, const Digest& digest) {
    const auto& reader = catalog.reader();
    PageWalk walk(reader, summary, visitor);
    std::pmr::vector<Byte> payload(catalog_page_rows * catalog_entry_bytes, &memory);
    for (std::uint64_t page = 0; page < reader.descriptor().pages; ++page) {
        const auto entry = reader.read_page(page, payload);
        if (entry.bytes != entry.rows * catalog_entry_bytes) {
            throw FormatError("WKO1 catalog page has unexpected encoded length");
        }
        walk.page(page, entry);
    }
    walk.finish();
    verify_digest(reader, digest);
}

void audit_results(const fs::path& root, const Manifest& manifest, const BoundWindow& bound,
                   CatalogReader& catalog, Budget& memory, Metrics& metrics, const Hooks* hooks,
                   PageAudit& summary, const PageVisitor& visitor) {
    auto commits = open_committed(root, manifest, hooks, metrics);
    commits.verify(catalog);
    auto fields = result_fields(bound);
    for (std::uint64_t ordinal = 0; ordinal < manifest.committed; ++ordinal) {
        const auto commit = commits.at(ordinal);
        VectorPageReader reader(result_path(root, ordinal, commit.generation), PageRole::result,
                                manifest.identity, fields, memory, hooks, &metrics, manifest.page_rows);
        require_descriptor(reader.descriptor(), ordinal, commit.generation,
                           static_cast<std::uint32_t>(fields.size()));
        if (reader.descriptor().rows != commit.rows) {
            throw FormatError("WKOUT1 row count differs from its committed extent");
        }
        walk_vectors(reader, summary, visitor);
        verify_digest(reader.reader(), commit.digest);
    }
}

} // namespace

std::string_view page_role_name(PageRole role) {
    switch (role) {
    case PageRole::run: return "run";
    case PageRole::key_run: return "key-run";
    case PageRole::payload: return "payload";
    case PageRole::ordered: return "ordered";
    case PageRole::catalog: return "catalog";
    case PageRole::result: return "result";
    }
    throw std::logic_error("unknown page role");
}

PageAudit audit_published_pages(const fs::path& root, const Manifest& manifest,
                                const BoundWindow& bound, Budget& memory, Metrics& metrics,
                                const Hooks* hooks, const PageVisitor& visitor) {
    PageAudit summary;
    if (manifest.phase == Phase::preparing) {
        return summary;
    }
    audit_order(root, manifest, bound, memory, metrics, hooks, summary, visitor);
    CatalogReader catalog(catalog_path(root), manifest.identity, memory, hooks, metrics);
    catalog.verify(manifest.partitions, manifest.input_rows);
    audit_catalog(catalog, memory, summary, visitor, manifest.catalog_digest);
    audit_results(root, manifest, bound, catalog, memory, metrics, hooks, summary, visitor);
    return summary;
}

RunAudit audit_run(const fs::path& path, const Manifest& manifest, const BoundWindow& bound,
                   Budget& memory, const Hooks* hooks, const PageVisitor& visitor) {
    RunAudit report{};
    const auto header = read_page_header(path);
    const bool narrow = header.role == PageRole::key_run;
    auto fields = narrow ? key_fields(bound) : order_fields(bound);
    VectorPageReader reader(path, header.role, manifest.identity, fields, memory, hooks,
                            &report.metrics, manifest.page_rows);
    const auto& descriptor = reader.descriptor();
    report.run = {descriptor.generation, descriptor.ordinal, descriptor.rows};
    if (descriptor.rows == 0 || descriptor.rows > manifest.input_rows) {
        throw FormatError("WKR1 run row count falls outside its job extent");
    }
    PageWalk walk(reader.reader(), report.pages, visitor);
    const RowLess less(bound, &report.metrics);
    std::optional<OrderKey> previous;
    for (std::uint64_t page = 0; page < descriptor.pages; ++page) {
        reader.load(page);
        const auto& entry = reader.entry();
        walk.page(page, entry);
        const auto& layout = reader.layout();
        auto payload = reader.payload();
        for (std::uint32_t row = 0; row < entry.rows; ++row) {
            const auto partition_field = narrow ? 1 : 1 + bound.partition_slot;
            const auto order_field = narrow ? 2 : 1 + bound.order_slot;
            const OrderKey key{layout.get_int64(payload, partition_field, row),
                               layout.get_int64(payload, order_field, row),
                               layout.get_uint64(payload, 0, row)};
            if (key.ordinal >= manifest.input_rows || (previous && !less(*previous, key))) {
                throw FormatError("WKR1 row ordinal or ordering key violates the job comparator");
            }
            previous = key;
        }
    }
    walk.finish();
    report.digest = reader.reader().digest();
    report.metrics.peak_memory_bytes = memory.peak();
    return report;
}

} // namespace wk
