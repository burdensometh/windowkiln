#include "sort/assembly.hpp"

namespace wk {

OrderedAssembler::OrderedAssembler(const OrderedFiles& paths, const JobIdentity& identity,
                                   const BoundWindow& bound, const SortPlan& plan,
                                   Budget& memory, Metrics& metrics, std::uint64_t input_rows)
    : bound_(bound), less_(bound),
      rows_(paths.rows_path,
            {PageRole::ordered, identity, 0, 1,
             static_cast<std::uint32_t>(bound.scan_slots.size() + 1), plan.page_rows},
            order_fields(bound), memory, metrics),
      catalog_(paths.catalog_path, identity, memory, metrics), expected_(paths.rows),
      expected_input_rows_(input_rows) {}

void OrderedAssembler::append(const OrderKey& key, std::span<const Cell> cells) {
    // Ordinals need not be contiguous when a selection removes physical rows;
    // they must simply be unique and bounded so the published run stays a
    // partial order over the selected subset.
    if (cells.size() != bound_.scan_slots.size() || next_ >= expected_ ||
        key.ordinal >= expected_input_rows_ ||
        cells[bound_.partition_slot] != key.partition ||
        cells[bound_.order_slot] != key.order || (previous_ && !less_(*previous_, key))) {
        throw FormatError("ordered assembly received an invalid projected row or ordering key");
    }
    if (current_.rows != 0 && current_.key != key.partition) {
        catalog_.append(current_);
        current_ = {catalog_.partitions(), next_, 0, key.partition};
    }
    current_.key = key.partition;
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
        catalog_.append(current_);
    }
    rows_.finish();
    catalog_.finish();
}

} // namespace wk
