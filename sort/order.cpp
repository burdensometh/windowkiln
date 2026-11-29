#include "sort/order.hpp"
#include "batch/scan.hpp"
#include "sort/assembly.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <queue>

namespace wk {
namespace {

using Clock = std::chrono::steady_clock;

fs::path run_path(const fs::path& directory, std::uint64_t generation, std::uint64_t ordinal) {
    return directory / (std::to_string(generation) + "-" + std::to_string(ordinal) + ".wkr");
}

std::uint32_t field_count(const BoundWindow& bound) {
    return static_cast<std::uint32_t>(bound.scan_slots.size() + 1);
}

PageDescriptor key_descriptor(const JobIdentity& identity, std::uint64_t ordinal,
                              std::uint64_t generation, const SortPlan& plan) {
    return {PageRole::key_run, identity, ordinal, generation, 3, plan.page_rows};
}

PageDescriptor payload_descriptor(const JobIdentity& identity, std::uint32_t columns,
                                  const SortPlan& plan) {
    return {PageRole::payload, identity, 0, 0, columns, plan.page_rows};
}

std::vector<VectorField> key_layout(const BoundWindow& bound) {
    return {{ColumnType::uint64, false},
            {ColumnType::int64, bound.input_schema.at(bound.partition_physical).nullable},
            {ColumnType::int64, bound.input_schema.at(bound.order_physical).nullable}};
}

std::vector<VectorField> payload_layout(const BoundWindow& bound) {
    std::vector<VectorField> result;
    result.reserve(bound.scan_slots.size());
    for (const auto slot : bound.scan_slots) {
        const auto& field = bound.input_schema.at(slot);
        result.push_back({ColumnType::int64, field.nullable});
    }
    return result;
}

std::uint32_t run_columns(bool narrow, const BoundWindow& bound) {
    return narrow ? 3 : field_count(bound);
}

// A narrow run stores exactly the ordinal and the two sort keys. A wide run is the
// legacy full projected payload; both remain readable through the same role tag.
bool is_narrow(PageRole role) {
    return role == PageRole::key_run;
}

OrderKey key_from(VectorPageReader& reader, bool narrow, const BoundWindow& bound,
                  std::uint64_t row) {
    reader.seek(row);
    const auto slot = reader.slot(row);
    const auto& layout = reader.layout();
    auto payload = reader.payload();
    return {layout.get_int64(payload, narrow ? 1 : 1 + bound.partition_slot, slot),
            layout.get_int64(payload, narrow ? 2 : 1 + bound.order_slot, slot),
            layout.get_uint64(payload, 0, slot)};
}

void write_key_row(VectorPageWriter& writer, const OrderKey& key) {
    const auto& layout = writer.layout();
    auto payload = writer.payload();
    const auto slot = writer.slot();
    layout.put(payload, 0, slot, key.ordinal);
    layout.put(payload, 1, slot, key.partition);
    layout.put(payload, 2, slot, key.order);
    writer.advance();
}

void erase_run(const fs::path& directory, std::uint64_t round, std::uint64_t ordinal,
               Metrics& metrics) {
    erase_file(run_path(directory, round, ordinal), &metrics);
}

std::size_t page_work(std::span<const VectorField> fields, std::uint32_t page_rows) {
    // Include layout metadata and the reader/heap bookkeeping per merge input.
    return VectorLayout::bytes_for(fields, page_rows) + 40 * fields.size() + 512;
}

std::size_t input_transfer(std::size_t slots, std::uint32_t rows) {
    const auto per_column = sizeof(ColumnVector) + 8 * std::size_t(rows) + bitmap_bytes(rows);
    return (slots + 1) * per_column + 8;
}

class SortChunk {
public:
    SortChunk(std::uint32_t rows, RowOrdinal first, const BoundWindow& bound, Budget& budget)
        : columns_(bound.scan_slots.size(), rows, first, &budget), indexes_(&budget),
          bound_(bound) {
        indexes_.reserve(rows);
    }

    bool full() const noexcept { return indexes_.size() == columns_.rows(); }
    bool empty() const noexcept { return indexes_.empty(); }
    std::size_t size() const noexcept { return indexes_.size(); }
    std::size_t available() const noexcept { return columns_.rows() - size(); }

    void append(const ColumnBatch& batch) {
        const auto start = size();
        if (batch.rows() > available() || batch.columns() != columns_.columns()) {
            throw std::logic_error("sort chunk append exceeds extent");
        }
        for (std::size_t column = 0; column < columns_.columns(); ++column) {
            const auto source = batch.column(column).view();
            auto& destination = columns_.column(column);
            for (std::size_t row = 0; row < batch.rows(); ++row) {
                destination.put(start + row, source.value(row));
            }
        }
        for (std::size_t row = 0; row < batch.rows(); ++row) {
            if (columns_.ordinal(start + row) != batch.ordinal(row)) {
                throw std::logic_error("sort chunk changed input row ordinal");
            }
            indexes_.push_back(static_cast<std::uint32_t>(start + row));
        }
    }

    void sort(Metrics& metrics) {
        const auto partitions = columns_.column(bound_.partition_slot).view();
        const auto orders = columns_.column(bound_.order_slot).view();
        const RowLess less(bound_, &metrics);
        std::sort(indexes_.begin(), indexes_.end(), [&](std::uint32_t left, std::uint32_t right) {
            return less({partitions.value(left), orders.value(left), columns_.ordinal(left)},
                        {partitions.value(right), orders.value(right), columns_.ordinal(right)});
        });
    }

    // Writes the stable order key (row ordinal, partition, order) for each sorted row.
    void write_keys(VectorPageWriter& writer) const {
        const auto partitions = columns_.column(bound_.partition_slot).view();
        const auto orders = columns_.column(bound_.order_slot).view();
        for (const auto row : indexes_) {
            write_key_row(writer, {partitions.value(row), orders.value(row), columns_.ordinal(row)});
        }
    }

    // Writes the projected payload in original row ordinal order so it can be
    // addressed by ordinal after the keys are merged.
    void write_payload(VectorPageWriter& writer) const {
        const auto& layout = writer.layout();
        for (std::size_t row = 0; row < columns_.rows(); ++row) {
            auto payload = writer.payload();
            const auto slot = writer.slot();
            for (std::size_t field = 0; field < columns_.columns(); ++field) {
                layout.put(payload, field, slot, columns_.column(field).view().value(row));
            }
            writer.advance();
        }
    }

    void write(OrderedAssembler& writer) const {
        std::array<Cell, max_columns> values{};
        auto cells = std::span(values).first(columns_.columns());
        for (const auto row : indexes_) {
            for (std::size_t field = 0; field < cells.size(); ++field) {
                cells[field] = columns_.column(field).view().value(row);
            }
            writer.append({cells[bound_.partition_slot], cells[bound_.order_slot],
                           columns_.ordinal(row)}, cells);
        }
    }

private:
    ColumnBatch columns_;
    std::pmr::vector<std::uint32_t> indexes_;
    const BoundWindow& bound_;
};

// Reads projected payload rows back by original row ordinal. The store is written
// once in ordinal order; a merged key run is sorted by key, so recovery jumps around
// it. Keeping the payload out of the merge passes is what makes merging narrow.
class PayloadStore {
public:
    PayloadStore(const fs::path& path, const JobIdentity& identity, const BoundWindow& bound,
                 std::uint64_t rows, const SortPlan& plan, Budget& budget, const Hooks* hooks,
                 Metrics& metrics)
        : reader_(path, PageRole::payload, identity, payload_layout(bound), budget, hooks,
                  &metrics, plan.page_rows),
          rows_(rows) {
        if (reader_.descriptor().rows != rows) {
            throw FormatError("payload staging store row count changed");
        }
    }

    std::size_t fields() const noexcept { return reader_.layout().fields(); }
    // Positions the store's page window on one original row ordinal.
    std::size_t slot(std::uint64_t ordinal) {
        if (ordinal >= rows_) {
            throw FormatError("payload recovery requested an ordinal outside the store");
        }
        reader_.seek(ordinal);
        return reader_.slot(ordinal);
    }
    Cell value(std::size_t field, std::size_t slot) const {
        return reader_.layout().get_int64(reader_.payload(), field, slot);
    }

private:
    VectorPageReader reader_;
    std::uint64_t rows_;
};

std::uint32_t chunk_capacity(std::size_t slots, std::size_t work, std::size_t transfer,
                             std::size_t available, std::size_t extra) {
    const auto reserved = work + transfer + slots * (sizeof(ColumnVector) + 1) + extra;
    if (reserved >= available) {
        return 0;
    }
    // Use nine bytes per nullable value, conservatively accounting for bitmap rounding.
    const auto bytes_per_row = 9 * slots + sizeof(std::uint32_t);
    const auto rows = (available - reserved) / bytes_per_row;
    return static_cast<std::uint32_t>(std::min<std::size_t>(rows, 1u << 20));
}

RunDescriptor flush_run(const fs::path& directory, SortChunk& chunk, VectorPageWriter& payload,
                        const BoundWindow& bound, const JobIdentity& identity, const SortPlan& plan,
                        Budget& budget, Metrics& metrics, const Hooks* hooks) {
    const auto ordinal = metrics.initial_runs;
    const auto path = run_path(directory, 0, ordinal);
    const auto fields = key_layout(bound);
    VectorPageWriter writer(path, key_descriptor(identity, ordinal, 0, plan), fields, budget,
                            metrics);
    chunk.sort(metrics);
    chunk.write_keys(writer);
    writer.finish();
    chunk.write_payload(payload);
    sync_directory(directory);
    metrics.initial_run_bytes = checked_add(metrics.initial_run_bytes, fs::file_size(path));
    ++metrics.initial_runs;
    fire(hooks, Event::initial_run_synced, path, ordinal, 0);
    return {0, ordinal, chunk.size()};
}

RunDescriptor open_run(const fs::path& directory, std::uint64_t round, std::uint64_t ordinal,
                       const BoundWindow& bound, const JobIdentity& identity,
                       const Hooks* hooks, Metrics& metrics) {
    const auto path = run_path(directory, round, ordinal);
    const auto header = read_page_header(path);
    const bool narrow = is_narrow(header.role);
    const auto fields = narrow ? key_layout(bound) : order_fields(bound);
    PageReader reader(path, header.role, identity, hooks, &metrics);
    require_descriptor(reader.descriptor(), ordinal, round, run_columns(narrow, bound));
    if (reader.descriptor().rows == 0) {
        throw FormatError("unexpected empty sort run");
    }
    return {round, ordinal, reader.descriptor().rows};
}

void fill_chunk(SortChunk& chunk, ProjectedScan& scan, std::uint32_t page_rows) {
    while (!chunk.full()) {
        const auto limit = std::min(page_rows, static_cast<std::uint32_t>(chunk.available()));
        auto block = scan.next(limit);
        if (!block) {
            throw FormatError("input ended while filling a prepared sort chunk");
        }
        chunk.append(*block);
    }
}

std::uint64_t make_runs(ProjectedScan& scan, const fs::path& directory, const BoundWindow& bound,
                        const JobIdentity& identity, const SortPlan& plan,
                        std::uint64_t expected_rows, Budget& budget, Metrics& metrics,
                        const Hooks* hooks, VectorPageWriter& payload) {
    const auto capacity = plan.initial_chunk_rows;
    if (capacity == 0) {
        throw BudgetError("budget cannot fit an initial sort page and scan row");
    }
    while (scan.position() < expected_rows) {
        const auto rows = std::min<std::uint64_t>(capacity, expected_rows - scan.position());
        SortChunk chunk(static_cast<std::uint32_t>(rows), scan.position(), bound, budget);
        fill_chunk(chunk, scan, plan.page_rows);
        flush_run(directory, chunk, payload, bound, identity, plan, budget, metrics, hooks);
    }
    scan.require_end();
    return metrics.initial_runs;
}

struct MergeHead {
    OrderKey key;
    std::uint64_t row;
    std::size_t source;
};

void materialize(const fs::path& run_dir, const RunDescriptor& run, const OrderedFiles& paths,
                 const fs::path& store_path, const BoundWindow& bound, const JobIdentity& identity,
                 const SortPlan& plan, Budget& budget, Metrics& metrics, const Hooks* hooks) {
    const auto fields = key_layout(bound);
    VectorPageReader reader(run_path(run_dir, run.generation, run.ordinal), PageRole::key_run,
                            identity, fields, budget, hooks, &metrics, plan.page_rows);
    require_descriptor(reader.descriptor(), run.ordinal, run.generation,
                       static_cast<std::uint32_t>(fields.size()));
    if (reader.descriptor().rows != run.rows) {
        throw FormatError("final sort run row count changed");
    }
    PayloadStore store(store_path, identity, bound, run.rows, plan, budget, hooks, metrics);
    OrderedAssembler writer(paths, identity, bound, plan, budget, metrics);
    std::array<Cell, max_columns> values{};
    for (std::uint64_t row = 0; row < run.rows; ++row) {
        const auto key = key_from(reader, true, bound, row);
        const auto slot = store.slot(key.ordinal);
        auto cells = std::span(values).first(store.fields());
        for (std::size_t field = 0; field < cells.size(); ++field) {
            cells[field] = store.value(field, slot);
        }
        writer.append(key, cells);
    }
    writer.finish();
    metrics.gather_rows = checked_add(metrics.gather_rows, run.rows);
}

void materialize_resident(ProjectedScan& scan, const OrderedFiles& paths, const BoundWindow& bound,
                          const JobIdentity& identity, const SortPlan& plan, Budget& budget,
                          Metrics& metrics) {
    SortChunk chunk(static_cast<std::uint32_t>(paths.rows), 0, bound, budget);
    fill_chunk(chunk, scan, plan.page_rows);
    scan.require_end();
    chunk.sort(metrics);
    OrderedAssembler writer(paths, identity, bound, plan, budget, metrics);
    chunk.write(writer);
    writer.finish();
    metrics.in_memory_rows = paths.rows;
}

} // namespace

RowLess::RowLess(const BoundWindow& bound, Metrics* metrics)
    : direction_(bound.spec.direction), nulls_(bound.spec.nulls), metrics_(metrics) {}

bool RowLess::order_less(Cell left, Cell right) const {
    if (!left || !right) {
        if (left.has_value() == right.has_value()) {
            return false;
        }
        return nulls_ == NullOrder::first ? !left : left.has_value();
    }
    return direction_ == Direction::ascending ? *left < *right : *left > *right;
}

bool RowLess::operator()(const OrderKey& left, const OrderKey& right) const {
    if (metrics_) {
        ++metrics_->sort_comparisons;
    }
    if (left.partition != right.partition) {
        return left.partition < right.partition;
    }
    if (left.order != right.order) {
        return order_less(left.order, right.order);
    }
    return left.ordinal < right.ordinal;
}

std::vector<VectorField> order_fields(const BoundWindow& bound) {
    std::vector<VectorField> result{{ColumnType::uint64, false}};
    result.reserve(bound.scan_slots.size() + 1);
    for (const auto slot : bound.scan_slots) {
        const auto& field = bound.input_schema.at(slot);
        result.push_back({field.type, field.nullable});
    }
    return result;
}

std::vector<VectorField> key_fields(const BoundWindow& bound) {
    return key_layout(bound);
}

std::vector<VectorField> result_fields(const BoundWindow& bound) {
    std::vector<VectorField> result;
    result.reserve(bound.output_schema.size());
    for (const auto& field : bound.output_schema) {
        result.push_back({field.type, field.nullable});
    }
    return result;
}

SortPlan plan_sort(const BoundWindow& bound, std::uint32_t page_rows, std::size_t memory_bytes,
                   std::uint32_t requested_fan_in) {
    if (page_rows == 0 || page_rows > max_page_rows ||
        (requested_fan_in != 0 && (requested_fan_in < 2 || requested_fan_in > max_fan_in))) {
        throw std::invalid_argument("page rows must be 1..4096 and fan-in 2..32 (or auto)");
    }
    const auto keys = key_layout(bound);
    const auto payload = payload_layout(bound);
    const auto ordered = order_fields(bound);
    const auto results = result_fields(bound);
    const auto key_work = page_work(keys, page_rows);
    const auto payload_work = page_work(payload, page_rows);
    const auto wide_work = page_work(ordered, page_rows);
    const auto catalog = catalog_page_rows * catalog_entry_bytes;
    const auto transfer = input_transfer(bound.scan_slots.size(), page_rows);
    const auto scan_layout = bound.scan_slots.size() * (sizeof(ColumnVector) + 10);
    // An initial run holds one key-run page and one payload-store page at once.
    const auto sort_min = key_work + payload_work + transfer + scan_layout +
                          sizeof(std::uint32_t);
    const auto scratch = std::max(40 * bound.calls.size(), 41 * results.size() + 1);
    const auto evaluation = wide_work + page_work(results, page_rows) + catalog + scratch;
    const auto slots = bound.scan_slots.size();
    // A merge keeps fan_in narrow source pages and one narrow output page.
    const auto merge_floor = 3 * key_work;
    // Materializing a narrow run needs one wide ordered page, one key page, one
    // payload-store page and the partition catalog.
    const auto materialize_floor = wide_work + key_work + payload_work + catalog + 256;
    const auto minimum = fixed_workspace_bytes + std::max({merge_floor, 2 * wide_work + catalog,
                                                            sort_min, evaluation,
                                                            materialize_floor});
    if (memory_bytes < minimum) {
        throw BudgetError("memory plan needs at least " + std::to_string(minimum) +
                          " bytes for page-rows=" + std::to_string(page_rows) +
                          ", supplied " + std::to_string(memory_bytes));
    }
    const auto available = memory_bytes - fixed_workspace_bytes;
    const auto available_fan_in = available / key_work - 1;
    const auto fan_in = requested_fan_in ? requested_fan_in
                                         : std::min<std::size_t>(available_fan_in, max_fan_in);
    if (fan_in > available_fan_in) {
        throw BudgetError("requested fan-in exceeds the merge working set in memory budget");
    }
    const auto chunk = chunk_capacity(slots, key_work + payload_work, transfer, available, 0);
    const auto resident = chunk_capacity(slots, wide_work, transfer, available, catalog);
    return {page_rows, static_cast<std::uint32_t>(fan_in), minimum,
            fixed_workspace_bytes + (fan_in + 1) * key_work, fixed_workspace_bytes + evaluation,
            chunk, resident};
}

RunDescriptor merge_runs(const fs::path& directory, std::span<const RunDescriptor> sources,
                         std::uint64_t ordinal, const BoundWindow& bound,
                         const JobIdentity& identity, const SortPlan& plan, Budget& budget,
                         Metrics& metrics, const Hooks* hooks) {
    if (sources.empty() || sources.size() > plan.fan_in) {
        throw std::logic_error("invalid merge fan-in");
    }
    const auto source_generation = sources.front().generation;
    const auto generation = checked_add(source_generation, 1);
    const auto fields = key_layout(bound);
    std::pmr::vector<VectorPageReader> readers(&budget);
    readers.reserve(sources.size());
    const RowLess less(bound, &metrics);
    const auto later = [&](const MergeHead& left, const MergeHead& right) {
        return less(right.key, left.key);
    };
    std::pmr::vector<MergeHead> heap_storage(&budget);
    heap_storage.reserve(sources.size());
    std::priority_queue<MergeHead, std::pmr::vector<MergeHead>, decltype(later)>
        heap(later, std::move(heap_storage));

    std::uint64_t expected = 0;
    for (std::size_t index = 0; index < sources.size(); ++index) {
        const auto& source = sources[index];
        if (source.generation != source_generation || source.rows == 0) {
            throw FormatError("merge source run generation or extent mismatch");
        }
        const auto path = run_path(directory, source.generation, source.ordinal);
        const auto header = read_page_header(path);
        if (!is_narrow(header.role)) {
            throw FormatError("merge source is not a narrow key run");
        }
        auto& reader = readers.emplace_back(path, PageRole::key_run, identity, fields, budget,
                                            hooks, &metrics, plan.page_rows);
        require_descriptor(reader.descriptor(), source.ordinal, source.generation,
                           static_cast<std::uint32_t>(fields.size()));
        if (source.rows != reader.descriptor().rows) {
            throw FormatError("merge source run row count mismatch");
        }
        expected = checked_add(expected, source.rows);
        heap.push({key_from(reader, true, bound, 0), 0, index});
    }
    const auto output_path = run_path(directory, generation, ordinal);
    VectorPageWriter writer(output_path, key_descriptor(identity, ordinal, generation, plan), fields,
                            budget, metrics);
    std::optional<OrderKey> previous;
    while (!heap.empty()) {
        auto head = heap.top();
        heap.pop();
        if (previous && !less(*previous, head.key)) {
            throw FormatError("merge source violates the stable total order");
        }
        previous = head.key;
        write_key_row(writer, head.key);
        auto& reader = readers[head.source];
        ++head.row;
        if (head.row < sources[head.source].rows) {
            head.key = key_from(reader, true, bound, head.row);
            heap.push(head);
        }
    }
    writer.finish();
    sync_directory(directory);
    metrics.merge_run_bytes = checked_add(metrics.merge_run_bytes, fs::file_size(output_path));
    metrics.merge_rows = checked_add(metrics.merge_rows, expected);
    ++metrics.merged_runs;
    if (expected != writer.descriptor().rows) {
        throw FormatError("merge lost input rows");
    }
    return {generation, ordinal, expected};
}

fs::path ordered_path(const fs::path& directory) {
    return directory / "rows.wko";
}

fs::path catalog_path(const fs::path& directory) {
    return directory / "partitions.wko";
}

fs::path sort_directory(const fs::path& directory) {
    return directory / "runs";
}

OrderedFiles order_partition_stream(const fs::path& input, const fs::path& job_directory,
                                    const BoundWindow& bound, const JobIdentity& identity,
                                    const SortPlan& plan, std::uint64_t expected_rows, Budget& budget,
                                    Metrics& metrics, const Hooks* hooks) {
    const auto started = Clock::now();
    ProjectedScan scan(input, bound.input_schema, bound.scan_slots, expected_rows, hooks,
                       metrics, budget);
    OrderedFiles files{ordered_path(job_directory), catalog_path(job_directory), expected_rows, 0};
    std::uint64_t round = 0;
    if (expected_rows <= plan.resident_rows) {
        materialize_resident(scan, files, bound, identity, plan, budget, metrics);
    } else {
        const auto directory = sort_directory(job_directory);
        fs::create_directory(directory);
        const auto payload = payload_layout(bound);
        const auto store = directory / "payload.wkp";
        std::uint64_t count = 0;
        {
            // The staging writer is retired before materialization so its page buffer
            // does not compete with the ordered assembler for the memory budget.
            VectorPageWriter staged(store,
                                    payload_descriptor(identity,
                                                       static_cast<std::uint32_t>(payload.size()),
                                                       plan),
                                    payload, budget, metrics);
            count = make_runs(scan, directory, bound, identity, plan, expected_rows, budget,
                              metrics, hooks, staged);
            staged.finish();
        }
        while (count > 1) {
            std::uint64_t next = 0;
            for (std::uint64_t offset = 0; offset < count; ++next) {
                const auto group = std::min<std::uint64_t>(count - offset, plan.fan_in);
                std::pmr::vector<RunDescriptor> sources(&budget);
                sources.reserve(as_size(group));
                for (std::uint64_t pos = offset; pos < offset + group; ++pos) {
                    sources.push_back(open_run(directory, round, pos, bound, identity, hooks, metrics));
                }
                merge_runs(directory, sources, next, bound, identity, plan, budget, metrics, hooks);
                for (const auto& source : sources) {
                    erase_run(directory, source.generation, source.ordinal, metrics);
                }
                offset += group;
            }
            count = next;
            ++round;
            ++metrics.merge_rounds;
        }
        const auto final_run = open_run(directory, round, 0, bound, identity, hooks, metrics);
        materialize(directory, final_run, files, store, bound, identity, plan, budget, metrics,
                    hooks);
        erase_run(directory, final_run.generation, final_run.ordinal, metrics);
        erase_file(store, &metrics);
        fs::remove(directory);
    }
    sync_directory(job_directory);
    fire(hooks, Event::order_files_synced, files.rows_path, round, 1);

    CatalogReader catalog(files.catalog_path, identity, budget, hooks, metrics);
    OrderedReader rows(files.rows_path, bound, identity, plan.page_rows, budget, metrics, hooks);
    files.partitions = catalog.partitions();
    catalog.verify(files.partitions, expected_rows);
    rows.verify(catalog, expected_rows);
    files.rows_digest = rows.reader().digest();
    files.catalog_digest = catalog.reader().digest();
    metrics.order_ns = static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - started).count());
    return files;
}

OrderedReader::OrderedReader(const fs::path& path, const BoundWindow& bound,
                             const JobIdentity& identity, std::uint32_t page_rows,
                             Budget& budget, Metrics& metrics, const Hooks* hooks)
    : rows_(path, PageRole::ordered, identity, order_fields(bound), budget, hooks, &metrics, page_rows),
      bound_(bound) {
    require_descriptor(rows_.descriptor(), 0, 1, field_count(bound_));
}

OrderKey OrderedReader::key(std::uint64_t row) {
    return key_from(rows_, false, bound_, row);
}

Cell OrderedReader::cell(std::uint64_t row, std::size_t slot) {
    rows_.seek(row);
    return rows_.layout().get_int64(rows_.payload(), slot + 1, rows_.slot(row));
}

OrderWindowView::OrderWindowView(const VectorLayout& layout, std::span<const Byte> payload,
                                 std::size_t offset, std::size_t rows)
    : layout_(layout), payload_(payload), offset_(offset), rows_(rows) {
    if (offset_ > layout_.rows() || rows_ > layout_.rows() - offset_) {
        throw std::out_of_range("ordered column window crosses the decoded page");
    }
}

EncodedColumnSlice<std::int64_t> OrderWindowView::column(std::size_t slot) const {
    return layout_.column<std::int64_t>(payload_, slot + 1).slice(offset_, rows_);
}

void OrderedReader::visit_windows(std::uint64_t begin, std::uint64_t end,
                                  const OrderWindowVisitor& visitor) {
    if (begin > end || end > rows()) {
        throw std::out_of_range("ordered scan is outside its global extent");
    }
    if (begin < end && !visitor) {
        throw std::invalid_argument("ordered scan requires a visitor");
    }
    while (begin < end) {
        rows_.seek(begin);
        const auto page_offset = rows_.slot(begin);
        const auto page_rows = rows_.entry().rows - page_offset;
        const auto count = as_size(std::min<std::uint64_t>(end - begin, page_rows));
        visitor(OrderWindowView(rows_.layout(), rows_.payload(), page_offset, count));
        begin += count;
    }
}

void OrderedReader::verify(CatalogReader& catalog, std::uint64_t expected_rows) {
    if (rows() != expected_rows) {
        throw FormatError("WKO1 ordered rows differ from manifest");
    }
    const RowLess less(bound_);
    std::optional<OrderKey> previous;
    std::uint64_t end = paged_header_bytes;
    for (std::uint64_t part = 0; part < catalog.partitions(); ++part) {
        const auto partition = catalog.at(part);
        for (std::uint64_t local = 0; local < partition.rows; ++local) {
            const auto global = partition.first_row + local;
            const auto found = key(global);
            if (global % rows_.descriptor().rows_per_page == 0) {
                if (rows_.entry().offset != end) {
                    throw FormatError("WKO1 ordered page is outside its contiguous extent");
                }
                end = checked_add(end, rows_.entry().bytes);
            }
            if (found.partition != partition.key || found.ordinal >= expected_rows ||
                (previous && !less(*previous, found))) {
                throw FormatError("WKO1 rows violate partition directory or stable order");
            }
            previous = found;
        }
    }
    rows_.reader().verify_end(end);
}

PartitionReader::PartitionReader(OrderedReader& reader, Partition partition)
    : reader_(reader), partition_(partition) {
    if (checked_add(partition.first_row, partition.rows) > reader_.rows()) {
        throw FormatError("partition extent is outside ordered rows");
    }
}

OrderKey PartitionReader::key(std::uint64_t local) {
    return reader_.key(global(local));
}

Cell PartitionReader::cell(std::uint64_t local, std::size_t slot) {
    return reader_.cell(global(local), slot);
}

void PartitionReader::visit_windows(std::uint64_t begin, std::uint64_t end,
                                    const OrderWindowVisitor& visitor) {
    if (begin > end || end > size()) {
        throw std::out_of_range("ordered scan is outside its partition-relative extent");
    }
    reader_.visit_windows(partition_.first_row + begin, partition_.first_row + end, visitor);
}

std::uint64_t PartitionReader::global(std::uint64_t local) const {
    if (local >= size()) {
        throw std::out_of_range("partition-relative row outside partition");
    }
    return partition_.first_row + local;
}

} // namespace wk
