#pragma once

#include "frame/cursor.hpp"
#include "spill/job.hpp"

namespace wk {

class ResultBatchView {
public:
    ResultBatchView(const VectorLayout& layout, std::span<const Byte> payload,
                    std::uint64_t partition, std::uint64_t first);

    std::uint32_t rows() const noexcept { return layout_.rows(); }
    std::size_t columns() const noexcept { return layout_.fields(); }
    std::uint64_t partition() const noexcept { return partition_; }
    std::uint64_t first() const noexcept { return first_; }
    std::optional<Wide> value(std::size_t column, std::size_t row) const;
    template<class T>
    EncodedColumnSlice<T> column(std::size_t field) const {
        return layout_.column<T>(payload_, field);
    }

private:
    const VectorLayout& layout_;
    std::span<const Byte> payload_;
    std::uint64_t partition_;
    std::uint64_t first_;
};

using ResultVisitor = std::function<void(const ResultBatchView&)>;

void evaluate_partition(PartitionReader& partition, const BoundWindow& bound,
                        const JobIdentity& identity, const fs::path& stage,
                        std::uint32_t page_rows, std::uint64_t generation,
                        Budget& memory, Metrics& metrics);

void read_result_segment(const fs::path& path, const JobIdentity& identity,
                         const BoundWindow& bound, const CommittedPartition& commit,
                         PartitionReader& partition, std::uint32_t page_rows, Budget& memory,
                         Metrics& metrics, const Hooks* hooks, const ResultVisitor& visitor = {},
                         const BoundWindow* order_bound = nullptr);

} // namespace wk
