#include "execute/result.hpp"

#include <algorithm>

namespace wk {
namespace {

struct Aggregate {
    Wide sum = 0;
    std::uint64_t count = 0;
};

bool aggregates(Function function) {
    return function == Function::sum || function == Function::count;
}

// Walks LAG navigation independently of the aggregate frame. Navigation is
// partition-local and stops at the partition start. RESPECT counts physical rows.
// IGNORE counts preceding non-NULL values and keeps only a single slow cursor per
// call, so navigation uses constant memory: a hot partition never needs its values
// indexed and may cross whole pages of NULLs inside the existing page budget.
class Lagger {
public:
    enum class Mode : std::uint8_t { none, respect, ignore };

    struct State {
        std::uint16_t slot = 0;
        std::uint64_t offset = 0;
        std::uint64_t seen = 0;
        std::uint64_t first = 0;
        std::uint64_t target = 0;
        Mode mode = Mode::none;
        bool ready = false;
    };

    Lagger(PartitionReader& partition, const BoundWindow& bound)
        : partition_(partition) {
        if (bound.calls.size() > states_.size()) {
            throw std::logic_error("bound call count exceeds the LAG state array");
        }
        count_ = bound.calls.size();
        for (std::size_t index = 0; index < count_; ++index) {
            const auto& call = bound.calls[index];
            auto& state = states_[index];
            state.mode = Mode::none;
            if (call.function == Function::lag) {
                state.slot = call.slot;
                state.offset = call.offset;
                state.mode = call.lag_nulls == LagNulls::ignore ? Mode::ignore : Mode::respect;
            }
        }
    }

    // Rows must arrive in nondecreasing partition order. Everything strictly before
    // the current row is folded into the IGNORE cursors before the row is evaluated.
    void advance(std::uint64_t local) {
        if (local < current_) {
            throw std::logic_error("LAG navigation requires increasing partition rows");
        }
        while (current_ < local) {
            incorporate(current_);
            ++current_;
        }
    }

    std::optional<Wide> value(std::size_t call) const {
        if (call >= count_) {
            throw std::out_of_range("LAG call index");
        }
        const auto& state = states_[call];
        if (state.mode == Mode::none) {
            throw std::logic_error("LAG value requested for a non-LAG call");
        }
        if (state.mode == Mode::respect || state.offset == 0) {
            if (current_ < state.offset) {
                return std::nullopt;
            }
            return partition_.cell(current_ - state.offset, state.slot);
        }
        // IGNORE: `target` is the row holding the offset-th preceding non-NULL value.
        if (!state.ready) {
            return std::nullopt;
        }
        return partition_.cell(state.target, state.slot);
    }

private:
    void incorporate(std::uint64_t row) {
        for (std::size_t index = 0; index < count_; ++index) {
            auto& state = states_[index];
            if (state.mode != Mode::ignore || state.offset == 0 ||
                !partition_.cell(row, state.slot)) {
                continue;
            }
            // With `seen` preceding non-NULLs the result is the (seen - offset)-th
            // non-NULL, i.e. NULL until seen reaches offset and then the value that is
            // offset places old. Track that as one monotone `target` row: it starts at
            // the first non-NULL and advances by one non-NULL per later row. Constant
            // state per call means a hot partition is never indexed and long NULL runs
            // can span pages freely.
            ++state.seen;
            if (state.seen == 1) {
                state.first = row;
            }
            if (state.seen < state.offset) {
                continue;
            }
            if (!state.ready) {
                state.target = state.first;
                state.ready = true;
            } else {
                state.target = next_non_null(state.target + 1, state.slot);
            }
        }
    }

    std::uint64_t next_non_null(std::uint64_t from, std::uint16_t slot) const {
        while (from < partition_.size() && !partition_.cell(from, slot)) {
            ++from;
        }
        if (from >= partition_.size()) {
            throw std::logic_error("LAG cursor lost its preceding non-NULL value");
        }
        return from;
    }

    PartitionReader& partition_;
    std::array<State, max_calls> states_{};
    std::size_t count_ = 0;
    std::uint64_t current_ = 0;
};

class Reducer {
public:
    Reducer(PartitionReader& partition, const BoundWindow& bound, Budget& memory)
        : partition_(partition), slots_(&memory), aggregates_(&memory) {
        for (const auto& call : bound.calls) {
            if (aggregates(call.function) &&
                std::find(slots_.begin(), slots_.end(), call.slot) == slots_.end()) {
                slots_.push_back(call.slot);
            }
        }
        aggregates_.resize(slots_.size());
    }

    void scan(FrameSpan frame, Metrics& metrics) {
        if (slots_.empty()) {
            return;
        }
        std::fill(aggregates_.begin(), aggregates_.end(), Aggregate{});
        partition_.visit_windows(frame.begin, frame.end, [&](const OrderWindowView& window) {
            for (std::size_t index = 0; index < slots_.size(); ++index) {
                const auto column = window.column(slots_[index]);
                for (std::size_t row = 0; row < column.size(); ++row) {
                    if (auto value = column.value(row)) {
                        aggregates_[index].sum += static_cast<Wide>(*value);
                        ++aggregates_[index].count;
                    }
                }
            }
        });
        metrics.frame_members += frame.size();
    }

    std::optional<Wide> value(BoundCall const& call, const FramedRow& row) const {
        switch (call.function) {
        case Function::sum:
        case Function::count: {
            const auto found = std::find(slots_.begin(), slots_.end(), call.slot);
            const auto& state = aggregates_.at(static_cast<std::size_t>(found - slots_.begin()));
            if (call.function == Function::count) {
                return state.count;
            }
            return state.count ? std::optional<Wide>(state.sum) : std::nullopt;
        }
        case Function::count_all: return row.frame.size();
        case Function::row_number: return row.local + 1;
        case Function::rank: return row.peer.begin + 1;
        case Function::dense_rank: return row.peer.dense_rank;
        case Function::lag: break;
        }
        throw std::logic_error("invalid function in evaluator");
    }

private:
    PartitionReader& partition_;
    std::pmr::vector<std::uint16_t> slots_;
    std::pmr::vector<Aggregate> aggregates_;
};

class ResultVerifier {
public:
    ResultVerifier(PartitionReader& partition, const BoundWindow& bound)
        : partition_(partition), bound_(bound), frames_(partition, bound), lag_(partition, bound) {}

    void row(const ResultBatchView& batch, std::size_t slot) {
        const auto local = batch.first() + slot;
        const auto key = partition_.key(local);
        const auto framed = frames_.next();
        if (!framed || framed->local != local) {
            throw FormatError("WKOUT1 segment rows are outside their frame stream");
        }
        lag_.advance(local);
        const auto& peer = framed->peer;
        const auto value = [&](std::size_t column) { return batch.value(column, slot); };
        const auto begin = *value(4);
        const auto end = *value(5);
        if (value(0) != key.partition || value(1) != key.order || value(2) != key.ordinal ||
            value(3) != partition_.partition().ordinal || begin != framed->frame.begin ||
            end != framed->frame.end ||
            value(6) != peer.begin || value(7) != peer.end) {
            throw FormatError("WKOUT1 row ordering, partition or receipt differs at local row " +
                              std::to_string(local));
        }

        std::size_t index = output_receipt_columns;
        for (const auto projected : bound_.project_slots) {
            if (value(index++) != partition_.cell(local, projected)) {
                throw FormatError("WKOUT1 projected value or validity disagrees with ordered row");
            }
        }
        for (std::size_t call_index = 0; call_index < bound_.calls.size(); ++call_index) {
            const auto& call = bound_.calls[call_index];
            auto found = value(index++);
            switch (call.function) {
            case Function::sum:
                if (begin == end && found) {
                    throw FormatError("WKOUT1 empty frame has a valid SUM");
                }
                break;
            case Function::count:
                if (!found || *found > end - begin) {
                    throw FormatError("WKOUT1 COUNT(value) exceeds its frame");
                }
                break;
            case Function::count_all:
                if (found != end - begin) {
                    throw FormatError("WKOUT1 COUNT(*) differs from its frame span");
                }
                break;
            case Function::row_number:
                require_rank(found, local + 1);
                break;
            case Function::rank:
                require_rank(found, peer.begin + 1);
                break;
            case Function::dense_rank:
                require_rank(found, peer.dense_rank);
                break;
            case Function::lag: {
                const auto expected = lag_.value(call_index);
                if (found != expected) {
                    throw FormatError("WKOUT1 LAG value disagrees with its navigation source");
                }
                break;
            }
            }
        }
    }

private:
    static void require_rank(std::optional<Wide> value, std::uint64_t expected) {
        if (value != expected) {
            throw FormatError("WKOUT1 ranking value differs from ordered position or peer span");
        }
    }

    PartitionReader& partition_;
    const BoundWindow& bound_;
    FrameCursor frames_;
    Lagger lag_;
};

} // namespace

ResultBatchView::ResultBatchView(const VectorLayout& layout, std::span<const Byte> payload,
                                 std::uint64_t partition, std::uint64_t first)
    : layout_(layout), payload_(payload), partition_(partition), first_(first) {}

std::optional<Wide> ResultBatchView::value(std::size_t column, std::size_t row) const {
    return layout_.get(payload_, column, row);
}

void evaluate_partition(PartitionReader& partition, const BoundWindow& bound,
                        const JobIdentity& identity, const fs::path& stage,
                        std::uint32_t page_rows, std::uint64_t generation,
                        Budget& memory, Metrics& metrics) {
    const auto fields = result_fields(bound);
    const auto partition_ordinal = partition.partition().ordinal;
    const PageDescriptor descriptor{PageRole::result, identity, partition_ordinal, generation,
                                    static_cast<std::uint32_t>(fields.size()), page_rows};
    VectorPageWriter writer(stage, descriptor, fields, memory, metrics);
    Reducer reduce(partition, bound, memory);
    Lagger lag(partition, bound);
    FrameCursor cursor(partition, bound);
    // Bound the receipt vector independently of the physical page width.
    std::array<FramedRow, 8> receipts{};
    while (const auto count = cursor.next(receipts)) {
        for (const auto& row : std::span(receipts).first(count)) {
            reduce.scan(row.frame, metrics);
            lag.advance(row.local);
            const auto key = partition.key(row.local);
            auto page = writer.payload();
            const auto slot = writer.slot();
            const auto& layout = writer.layout();
            layout.put(page, 0, slot, key.partition);
            layout.put(page, 1, slot, key.order);
            layout.put(page, 2, slot, key.ordinal);
            layout.put(page, 3, slot, partition_ordinal);
            layout.put(page, 4, slot, row.frame.begin);
            layout.put(page, 5, slot, row.frame.end);
            layout.put(page, 6, slot, row.peer.begin);
            layout.put(page, 7, slot, row.peer.end);
            std::size_t output = output_receipt_columns;
            for (const auto projected : bound.project_slots) {
                layout.put(page, output++, slot, partition.cell(row.local, projected));
            }
            for (std::size_t index = 0; index < bound.calls.size(); ++index) {
                const auto& call = bound.calls[index];
                layout.put(page, output++, slot,
                           call.function == Function::lag ? lag.value(index)
                                                          : reduce.value(call, row));
            }
            writer.advance();
        }
    }
    writer.finish();
}

void read_result_segment(const fs::path& path, const JobIdentity& identity,
                         const BoundWindow& bound, const CommittedPartition& commit,
                         PartitionReader& partition, std::uint32_t page_rows, Budget& memory,
                         Metrics& metrics, const Hooks* hooks, const ResultVisitor& visitor) {
    const auto fields = result_fields(bound);
    VectorPageReader reader(path, PageRole::result, identity, fields, memory, hooks, &metrics,
                            page_rows);
    auto descriptor = reader.descriptor();
    require_descriptor(descriptor, commit.ordinal, commit.generation,
                       static_cast<std::uint32_t>(bound.output_schema.size()));
    if (descriptor.rows != commit.rows || commit.ordinal != partition.partition().ordinal ||
        commit.first_row != partition.partition().first_row || commit.rows != partition.size()) {
        throw FormatError("WKOUT1 segment extent differs from the published partition");
    }

    ResultVerifier verifier(partition, bound);
    std::uint64_t end = paged_header_bytes;
    for (std::uint64_t number = 0; number < descriptor.pages; ++number) {
        reader.load(number);
        const auto& entry = reader.entry();
        if (entry.offset != end) {
            throw FormatError("WKOUT1 page is outside its contiguous extent");
        }
        end = checked_add(end, entry.bytes);
        const ResultBatchView batch(reader.layout(), reader.payload(), commit.ordinal,
                                    entry.first_row);
        for (std::size_t row = 0; row < batch.rows(); ++row) {
            verifier.row(batch, row);
        }
        if (visitor) {
            visitor(batch);
        }
    }
    reader.reader().verify_end(end);
    if (reader.reader().digest() != commit.digest) {
        throw FormatError("WKOUT1 segment SHA-256 mismatch: " + path.string());
    }
}

} // namespace wk
