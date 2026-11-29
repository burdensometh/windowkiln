#pragma once

#include "spill/page.hpp"

#include <vector>

namespace wk {

constexpr std::uint32_t catalog_page_rows = 32;
constexpr std::size_t catalog_entry_bytes = 32;
constexpr std::size_t catalog_composite_entry_bytes = 64;

struct Partition {
    std::uint64_t ordinal;
    std::uint64_t first_row;
    std::uint64_t rows;
    Cell key;
    Cell key2;
};

class CatalogWriter {
public:
    CatalogWriter(const fs::path& path, const JobIdentity& identity,
                  std::uint32_t partition_columns, Budget& memory, Metrics& metrics);
    void append(const Partition& partition);
    void finish();
    std::uint64_t partitions() const noexcept { return partitions_; }
    std::uint64_t rows() const noexcept { return rows_; }

private:
    void flush();

    std::pmr::vector<Byte> bytes_;
    PageWriter file_;
    std::uint64_t partitions_ = 0;
    std::uint64_t rows_ = 0;
    std::optional<std::vector<Cell>> last_key_;
    std::uint32_t pending_ = 0;
    bool composite_;
};

class CatalogReader {
public:
    CatalogReader(const fs::path& path, const JobIdentity& identity, Budget& memory,
                  const Hooks* hooks, Metrics& metrics);
    Partition at(std::uint64_t ordinal);
    void verify(std::uint64_t expected_count, std::uint64_t expected_rows);
    const PageReader& reader() const noexcept { return file_; }
    std::uint64_t partitions() const noexcept { return file_.descriptor().rows; }
    bool composite() const noexcept { return composite_; }

private:
    PageReader file_;
    std::pmr::vector<Byte> bytes_;
    std::optional<std::uint64_t> page_;
    PageIndex entry_{};
    bool composite_;
};

} // namespace wk
