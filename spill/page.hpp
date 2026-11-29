#pragma once

#include "spill/io.hpp"

namespace wk {

enum class PageRole : std::uint32_t {
    run = 1,
    ordered = 2,
    catalog = 3,
    result = 4,
    // Narrow external-sort run: stable order key plus the original row ordinal.
    // Its payload is recovered by that ordinal from the staging store.
    key_run = 5,
    // Ordinal-addressable projected payload staging (temporary, under runs/).
    payload = 6
};

struct JobIdentity {
    Digest input;
    Digest spec;
    Digest comparator;
    bool operator==(const JobIdentity&) const = default;
};

struct PageDescriptor {
    PageRole role;
    JobIdentity identity;
    std::uint64_t ordinal;
    std::uint64_t generation;
    std::uint32_t columns;
    std::uint32_t rows_per_page;
    std::uint64_t rows = 0;
    std::uint64_t pages = 0;
    std::uint64_t index_offset = 0;
};

struct PageIndex {
    std::uint64_t first_row;
    std::uint64_t offset;
    std::uint64_t bytes;
    std::uint32_t rows;
    std::uint32_t crc;
};

constexpr std::uint32_t max_page_rows = 4096;
constexpr std::size_t paged_header_bytes = 168;
constexpr std::size_t page_index_bytes = 40;

class PageWriter {
public:
    PageWriter(const fs::path& path, PageDescriptor descriptor, Metrics* metrics);
    ~PageWriter();
    PageWriter(const PageWriter&) = delete;
    PageWriter& operator=(const PageWriter&) = delete;

    void append(std::uint32_t rows, std::span<const Byte> payload);
    void finish();
    const PageDescriptor& descriptor() const noexcept { return descriptor_; }

private:
    File output_;
    File index_;
    PageDescriptor descriptor_;
    Metrics* metrics_;
    std::uint64_t offset_ = paged_header_bytes;
    std::uint32_t last_page_rows_ = 0;
    bool finished_ = false;
};

class PageReader {
public:
    PageReader(const fs::path& path, PageRole role, const JobIdentity& identity,
               const Hooks* hooks, Metrics* metrics);

    PageIndex index(std::uint64_t page) const;
    PageIndex read_page(std::uint64_t page, std::span<Byte> destination) const;
    PageIndex read_page(PageIndex entry, std::span<Byte> destination) const;
    void verify_end(std::uint64_t expected_offset) const;
    Digest digest() const;
    const PageDescriptor& descriptor() const noexcept { return descriptor_; }
    const fs::path& path() const noexcept { return file_.path(); }

private:
    File file_;
    Metrics* metrics_;
    PageDescriptor descriptor_;
};

void require_descriptor(const PageDescriptor& descriptor, std::uint64_t ordinal,
                        std::uint64_t generation, std::uint32_t columns);

// Reads a paged header's role and dimensions without checking the job identity, so an
// archived run can be classified before the owning job's comparator is applied.
struct PageHeaderInfo {
    PageRole role;
    std::uint64_t ordinal;
    std::uint64_t generation;
    std::uint32_t columns;
    std::uint32_t rows_per_page;
    std::uint64_t rows;
};

PageHeaderInfo read_page_header(const fs::path& path);

} // namespace wk
