#pragma once

#include "sort/order.hpp"

namespace wk {

// Both resident and external order pass through the same partition publication boundary.
class OrderedAssembler {
public:
    OrderedAssembler(const OrderedFiles& paths, const JobIdentity& identity,
                     const BoundWindow& bound, const SortPlan& plan,
                     Budget& memory, Metrics& metrics, std::uint64_t input_rows);

    void append(const OrderKey& key, std::span<const Cell> cells);
    void finish();
    std::uint64_t partitions() const noexcept { return catalog_.partitions(); }

private:
    const BoundWindow& bound_;
    RowLess less_;
    VectorPageWriter rows_;
    CatalogWriter catalog_;
    std::uint64_t expected_;
    std::uint64_t expected_input_rows_;
    std::uint64_t next_ = 0;
    Partition current_{0, 0, 0, {}};
    std::optional<OrderKey> previous_;
};

} // namespace wk
