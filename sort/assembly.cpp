#include "sort/assembly.hpp"

namespace wk {

OrderedAssembler::OrderedAssembler(const OrderedFiles& paths, const JobIdentity& identity,
                                   const BoundWindow& bound, const SortPlan& plan,
                                   Budget& memory, Metrics& metrics)
    : bound_(bound), less_(bound),
      rows_(paths.rows_path,
            {PageRole::ordered, identity, 0, 1,
             static_cast<std::uint32_t>(bound.scan_slots.size() + 1), plan.page_rows},
            order_fields(bound), memory, metrics),
      catalog_(paths.catalog_path, identity,
               static_cast<std::uint32_t>(bound.partition_count()), memory, metrics),
      expected_(paths.rows) {}

void OrderedAssembler::append(const OrderKey& key, std::span<const Cell> cells) {
    if (cells.size() != bound_.scan_slots.size() || next_ >= expected_ ||
        key.ordinal >= expected_ ||
        (previous_ && !less_(*previous_, key))) {
        throw FormatError("ordered assembly received an invalid projected row or ordering key");
    }
    for (std::size_t index = 0; index < bound_.partition_count(); ++index) {
        if (cells[bound_.partition_slot_at(index)] != key.partition[index]) {
            throw FormatError("ordered assembly received an invalid projected partition key");
        }
    }
    if (cells[bound_.order_slot] != key.order) {
        throw FormatError("ordered assembly received an invalid projected order key");
    }
    if (current_.rows != 0) {
        bool same_partition = true;
        for (std::size_t index = 0; index < bound_.partition_count(); ++index) {
            if (current_.partition[index] != key.partition[index]) {
                same_partition = false;
                break;
            }
        }
        if (!same_partition) {
            catalog_.append({current_.ordinal, current_.first_row, current_.rows,
                             current_.partition[0], current_.partition[1]});
            current_.ordinal = catalog_.partitions();
            current_.first_row = next_;
            current_.rows = 0;
            current_.partition = key.partition;
        }
    } else {
        current_.partition = key.partition;
    }
    ++current_.rows;
    ++next_;
    previous_ = key;
    const auto& layout = rows_.layout();
    auto output = rows_.payload();
    layout.put(output, 0, rows_.slot(), key.ordinal);
    for (std::size_t slot = 0; slot < cells.size(); ++slot) {
        layout.put(output, slot + 1, rows_.slot(), cells[slot]);
    }
    rows_.advance();
}

void OrderedAssembler::finish() {
    if (next_ != expected_) {
        throw FormatError("ordered assembly lost projected rows");
    }
    if (current_.rows != 0) {
        catalog_.append({current_.ordinal, current_.first_row, current_.rows,
                         current_.partition[0], current_.partition[1]});
    }
    rows_.finish();
    catalog_.finish();
}

} // namespace wk
