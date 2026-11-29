#pragma once

#include "batch/file.hpp"
#include "bind/spec.hpp"
#include "spill/catalog.hpp"
#include "spill/vector.hpp"

#include <array>

namespace wk {

constexpr std::uint32_t default_page_rows = 128;
constexpr std::uint32_t max_fan_in = 32;
constexpr std::size_t fixed_workspace_bytes = 8192;

constexpr std::size_t max_partition_keys = 2;

struct OrderKey {
    std::array<Cell, max_partition_keys> partition{};
    Cell order;
    RowOrdinal ordinal;

    OrderKey() = default;
    OrderKey(Cell first, Cell second, Cell order_key, RowOrdinal row)
        : partition{first, second}, order(order_key), ordinal(row) {}

    Cell first_partition() const noexcept { return partition[0]; }
};

class RowLess {
public:
    explicit RowLess(const BoundWindow& bound, Metrics* metrics = nullptr);
    bool operator()(const OrderKey& left, const OrderKey& right) const;
    bool order_less(Cell left, Cell right) const;
    std::size_t partition_count() const noexcept { return partition_count_; }

private:
    Direction direction_;
    NullOrder nulls_;
    std::size_t partition_count_;
    Metrics* metrics_;
};

struct SortPlan {
    std::uint32_t page_rows;
    std::uint32_t fan_in;
    std::size_t minimum_bytes;
    std::size_t merge_bytes;
    std::size_t evaluate_bytes;
    std::uint32_t initial_chunk_rows;
    std::uint32_t resident_rows;
};

SortPlan plan_sort(const BoundWindow& bound, std::uint32_t page_rows, std::size_t memory_bytes,
                   std::uint32_t requested_fan_in);
std::vector<VectorField> order_fields(const BoundWindow& bound);
std::vector<VectorField> result_fields(const BoundWindow& bound);

struct RunDescriptor {
    std::uint64_t generation;
    std::uint64_t ordinal;
    std::uint64_t rows;
};

struct OrderedFiles {
    fs::path rows_path;
    fs::path catalog_path;
    std::uint64_t rows;
    std::uint64_t partitions;
    Digest rows_digest{};
    Digest catalog_digest{};
};

class OrderWindowView {
public:
    OrderWindowView(const VectorLayout& layout, std::span<const Byte> payload,
                    std::size_t offset, std::size_t rows);
    std::size_t rows() const noexcept { return rows_; }
    EncodedColumnSlice<std::int64_t> column(std::size_t slot) const;

private:
    const VectorLayout& layout_;
    const std::span<const Byte> payload_;
    const std::size_t offset_;
    const std::size_t rows_;
};

using OrderWindowVisitor = std::function<void(const OrderWindowView&)>;

RunDescriptor merge_runs(const fs::path& directory, std::span<const RunDescriptor> sources,
                         std::uint64_t ordinal, const BoundWindow& bound,
                         const JobIdentity& identity, const SortPlan& plan, Budget& budget,
                         Metrics& metrics, const Hooks* hooks);

OrderedFiles order_partition_stream(const fs::path& input, const fs::path& job_directory,
                                   const BoundWindow& bound, const JobIdentity& identity,
                                   const SortPlan& plan, std::uint64_t expected_rows, Budget& budget,
                                   Metrics& metrics, const Hooks* hooks);

class OrderedReader {
public:
    OrderedReader(const fs::path& path, const BoundWindow& bound, const JobIdentity& identity,
                  std::uint32_t page_rows, Budget& budget, Metrics& metrics, const Hooks* hooks);

    OrderKey key(std::uint64_t row);
    Cell cell(std::uint64_t row, std::size_t slot);
    void visit_windows(std::uint64_t begin, std::uint64_t end, const OrderWindowVisitor& visitor);
    void verify(CatalogReader& catalog, std::uint64_t rows);
    const PageReader& reader() const noexcept { return rows_.reader(); }
    std::uint64_t rows() const noexcept { return rows_.descriptor().rows; }

private:
    VectorPageReader rows_;
    const BoundWindow& bound_;
};

class PartitionReader {
public:
    PartitionReader(OrderedReader& reader, Partition partition);
    OrderKey key(std::uint64_t local);
    Cell cell(std::uint64_t local, std::size_t slot);
    void visit_windows(std::uint64_t begin, std::uint64_t end, const OrderWindowVisitor& visitor);
    const Partition& partition() const noexcept { return partition_; }
    std::uint64_t size() const noexcept { return partition_.rows; }

private:
    std::uint64_t global(std::uint64_t local) const;
    OrderedReader& reader_;
    Partition partition_;
};

fs::path ordered_path(const fs::path& directory);
fs::path catalog_path(const fs::path& directory);
fs::path sort_directory(const fs::path& directory);

} // namespace wk
