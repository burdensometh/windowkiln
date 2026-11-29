#include "sort/order.hpp"
#include "batch/scan.hpp"
#include "sort/assembly.hpp"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <queue>

namespace wk {
namespace {

using Clock = std::chrono::steady_clock;

fs::path run_path(const fs::path& directory, std::uint64_t generation, std::uint64_t ordinal) {
    return directory / (std::to_string(generation) + "-" + std::to_string(ordinal) + ".wkr");
}

fs::path run_index_stage_path(const fs::path& directory, std::uint64_t generation,
                              std::uint64_t ordinal) {
    return run_path(directory, generation, ordinal).string() + ".index-stage";
}

constexpr std::string_view checkpoint_tag = "WKPC1";
constexpr std::size_t checkpoint_bytes = 168;

fs::path checkpoint_stage_path(const fs::path& directory) {
    return directory / "checkpoint.wkp.stage";
}

struct RoundCheckpoint {
    JobIdentity identity;
    std::uint64_t round;
    std::uint64_t runs;
};

std::array<Byte, checkpoint_bytes> encode_checkpoint(const RoundCheckpoint& checkpoint) {
    std::array<Byte, checkpoint_bytes> bytes{};
    put_common(bytes, {tag(checkpoint_tag), checkpoint_bytes});
    put_digest(bytes, 16, checkpoint.identity.input);
    put_digest(bytes, 48, checkpoint.identity.spec);
    put_digest(bytes, 80, checkpoint.identity.comparator);
    put_le(bytes, 112, checkpoint.round);
    put_le(bytes, 120, checkpoint.runs);
    seal_crc(bytes);
    return bytes;
}

RoundCheckpoint decode_checkpoint(std::span<const Byte> bytes) {
    check_common(bytes, {tag(checkpoint_tag), checkpoint_bytes});
    require_crc(bytes, "WKPC1 round checkpoint");
    require_zero(bytes.subspan(128, 36), "WKPC1 round checkpoint");
    RoundCheckpoint checkpoint{{get_digest(bytes, 16), get_digest(bytes, 48),
                                get_digest(bytes, 80)},
                               load_le<std::uint64_t>(bytes, 112),
                               load_le<std::uint64_t>(bytes, 120)};
    if (checkpoint.runs == 0) {
        throw FormatError("WKPC1 checkpoint publishes an empty merge frontier");
    }
    return checkpoint;
}

void publish_checkpoint(const fs::path& directory, const RoundCheckpoint& checkpoint,
                        Metrics& metrics, const Hooks* hooks) {
    const auto stage = checkpoint_stage_path(directory);
    const auto encoded = encode_checkpoint(checkpoint);
    write_durable(stage, std::as_bytes(std::span(encoded.data(), encoded.size())), &metrics);
    replace_file(stage, round_checkpoint_path(directory));
    fire(hooks, Event::merge_round_synced, round_checkpoint_path(directory),
         checkpoint.round, checkpoint.runs);
}

std::optional<RoundCheckpoint> read_checkpoint(const fs::path& directory,
                                               const JobIdentity& identity,
                                               const Hooks* hooks, Metrics& metrics) {
    const auto path = round_checkpoint_path(directory);
    if (!fs::exists(path)) {
        return std::nullopt;
    }
    File file(path, File::Mode::read, hooks, &metrics);
    if (file.size() != checkpoint_bytes) {
        throw FormatError("WKPC1 unexpected checkpoint size");
    }
    std::array<Byte, checkpoint_bytes> bytes{};
    file.read_exact(0, bytes);
    auto checkpoint = decode_checkpoint(bytes);
    if (checkpoint.identity != identity) {
        throw FormatError("round checkpoint identity differs from the bound job");
    }
    return checkpoint;
}

std::uint32_t field_count(const BoundWindow& bound) {
    return static_cast<std::uint32_t>(bound.scan_slots.size() + 1);
}

PageDescriptor order_descriptor(PageRole role, const JobIdentity& identity,
                                std::uint64_t ordinal, std::uint64_t generation,
                                const BoundWindow& bound, const SortPlan& plan) {
    return {role, identity, ordinal, generation, field_count(bound), plan.page_rows};
}

OrderKey key_from(VectorPageReader& reader, const BoundWindow& bound, std::uint64_t row) {
    reader.seek(row);
    const auto slot = reader.slot(row);
    const auto& layout = reader.layout();
    auto payload = reader.payload();
    return {layout.get_int64(payload, 1 + bound.partition_slot, slot),
            layout.get_int64(payload, 1 + bound.order_slot, slot),
            layout.get_uint64(payload, 0, slot)};
}

void copy_row(VectorPageReader& reader, std::uint64_t row, VectorPageWriter& writer) {
    reader.seek(row);
    const auto slot = reader.slot(row);
    const auto& source = reader.layout();
    const auto& output = writer.layout();
    for (std::size_t field = 0; field < output.fields(); ++field) {
        output.put(writer.payload(), field, writer.slot(), source.get(reader.payload(), field, slot));
    }
    writer.advance();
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

    void write(VectorPageWriter& writer) const {
        const auto& layout = writer.layout();
        for (const auto row : indexes_) {
            auto payload = writer.payload();
            const auto slot = writer.slot();
            layout.put(payload, 0, slot, columns_.ordinal(row));
            for (std::size_t field = 0; field < columns_.columns(); ++field) {
                layout.put(payload, field + 1, slot, columns_.column(field).view().value(row));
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

std::uint32_t chunk_capacity(std::size_t slots, std::size_t work, std::size_t transfer,
                             std::size_t available,
                             std::size_t extra) {
    const auto reserved = work + transfer + slots * (sizeof(ColumnVector) + 1) + extra;
    if (reserved >= available) {
        return 0;
    }
    // Use nine bytes per nullable value, conservatively accounting for bitmap rounding.
    const auto bytes_per_row = 9 * slots + sizeof(std::uint32_t);
    const auto rows = (available - reserved) / bytes_per_row;
    return static_cast<std::uint32_t>(std::min<std::size_t>(rows, 1u << 20));
}

RunDescriptor flush_run(const fs::path& directory, SortChunk& chunk, const BoundWindow& bound,
                        const JobIdentity& identity, const SortPlan& plan, Budget& budget,
                        Metrics& metrics, const Hooks* hooks, std::uint64_t ordinal) {
    const auto path = run_path(directory, 0, ordinal);
    const auto fields = order_fields(bound);
    VectorPageWriter writer(path, order_descriptor(PageRole::run, identity, ordinal, 0, bound, plan),
                            fields, budget, metrics);
    chunk.sort(metrics);
    chunk.write(writer);
    writer.finish();
    sync_directory(directory);
    ++metrics.initial_runs;
    fire(hooks, Event::initial_run_synced, path, ordinal, 0);
    return {0, ordinal, writer.descriptor().rows};
}

RunDescriptor open_run(const fs::path& directory, std::uint64_t round, std::uint64_t ordinal,
                       const BoundWindow& bound, const JobIdentity& identity,
                       const Hooks* hooks, Metrics& metrics) {
    PageReader reader(run_path(directory, round, ordinal), PageRole::run, identity, hooks, &metrics);
    require_descriptor(reader.descriptor(), ordinal, round, field_count(bound));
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

// Generates only the initial runs missing from a previous attempt. Runs already durable
// keep their deterministic ordinal, so a resumed initial phase never re-reads their rows.
std::pmr::vector<RunDescriptor> make_initial_runs(
    ProjectedScan& scan, const fs::path& directory, const BoundWindow& bound,
    const JobIdentity& identity, const SortPlan& plan, std::uint64_t expected_rows,
    std::uint64_t already_durable, Budget& budget, Metrics& metrics, const Hooks* hooks) {
    const auto capacity = plan.initial_chunk_rows;
    if (capacity == 0) {
        throw BudgetError("budget cannot fit an initial sort page and scan row");
    }
    std::pmr::vector<RunDescriptor> runs(std::pmr::new_delete_resource());
    RowOrdinal covered = 0;
    for (std::uint64_t ordinal = 0; ordinal < already_durable; ++ordinal) {
        const auto run = open_run(directory, 0, ordinal, bound, identity, hooks, metrics);
        runs.push_back(run);
        covered = checked_add(covered, run.rows);
        ++metrics.initial_runs;
    }
    // Move the scan past the rows already captured by durable runs without projecting
    // their payloads again; only the remaining original rows are read into new chunks.
    scan.skip_to(covered);
    while (scan.position() < expected_rows) {
        const auto rows = std::min<std::uint64_t>(capacity, expected_rows - scan.position());
        SortChunk chunk(static_cast<std::uint32_t>(rows), scan.position(), bound, budget);
        fill_chunk(chunk, scan, plan.page_rows);
        runs.push_back(flush_run(directory, chunk, bound, identity, plan, budget, metrics, hooks,
                                 runs.size()));
    }
    scan.require_end();
    return runs;
}

// Files named "<generation>-<ordinal>.wkr"; every other name (checkpoints, staging
// indexes) is ignored so an interrupted merge never enters the recovered frontier.
struct RunLocation {
    std::uint64_t generation;
    std::uint64_t ordinal;
};

std::optional<RunLocation> parse_run_name(std::string_view name) {
    const auto suffix = std::string_view(".wkr");
    if (!name.ends_with(suffix) || name.size() <= suffix.size()) {
        return std::nullopt;
    }
    const auto body = name.substr(0, name.size() - suffix.size());
    const auto dash = body.find('-');
    if (dash == std::string_view::npos || dash == 0 || dash + 1 == body.size()) {
        return std::nullopt;
    }
    std::uint64_t generation = 0;
    std::uint64_t ordinal = 0;
    const auto parse = [](std::string_view text, std::uint64_t& value) {
        const auto* begin = text.data();
        const auto [end, error] = std::from_chars(begin, begin + text.size(), value);
        return error == std::errc{} && end == begin + text.size();
    };
    if (!parse(body.substr(0, dash), generation) ||
        !parse(body.substr(dash + 1), ordinal)) {
        return std::nullopt;
    }
    return RunLocation{generation, ordinal};
}

void erase_generation(const fs::path& directory, std::uint64_t generation, Metrics& metrics) {
    std::error_code error;
    for (fs::directory_iterator current(directory, error), end; current != end; ++current) {
        if (error) {
            throw fs::filesystem_error("list sort workspace", directory, error);
        }
        if (!current->is_regular_file(error)) {
            throw FormatError("unexpected nested entry in run workspace");
        }
        const auto name = current->path().filename().string();
        constexpr auto stage_suffix = std::string_view(".index-stage");
        if (name.ends_with(stage_suffix)) {
            const auto base = parse_run_name(
                name.substr(0, name.size() - stage_suffix.size()));
            if (base && base->generation == generation) {
                erase_file(current->path(), &metrics);
            }
            continue;
        }
        const auto location = parse_run_name(name);
        if (location && location->generation == generation) {
            erase_file(current->path(), &metrics);
            erase_file(run_index_stage_path(directory, generation, location->ordinal), &metrics);
        }
    }
}

// Removes every run generation except the checkpointed frontier: half-round targets
// above it and stale source runs below it (a stop between checkpoint publication and
// source retirement can leave the latter). The checkpoint alone authorizes inputs.
void erase_other_generations(const fs::path& directory, std::uint64_t keep, Metrics& metrics) {
    std::error_code error;
    std::pmr::vector<std::uint64_t> generations(std::pmr::new_delete_resource());
    for (fs::directory_iterator current(directory, error), end; current != end; ++current) {
        if (error) {
            throw fs::filesystem_error("list sort workspace", directory, error);
        }
        const auto name = current->path().filename().string();
        if (const auto location = parse_run_name(name);
            location && location->generation != keep &&
            std::find(generations.begin(), generations.end(), location->generation) ==
                generations.end()) {
            generations.push_back(location->generation);
        }
    }
    for (const auto generation : generations) {
        erase_generation(directory, generation, metrics);
    }
}

// Reopens the durable frontier: verifies every run of the checkpointed generation and
// discards every half-round artifact beyond it. The checkpoint itself is the authority
// for which generation is complete, so partial outputs can never cover its inputs.
std::pmr::vector<RunDescriptor> recover_frontier(const fs::path& directory, const BoundWindow& bound,
                                                 const JobIdentity& identity,
                                                 Metrics& metrics, const Hooks* hooks) {
    const auto checkpoint = read_checkpoint(directory, identity, hooks, metrics);
    if (!checkpoint) {
        throw FormatError("sort workspace has no durable round checkpoint");
    }
    std::pmr::vector<RunDescriptor> frontier(std::pmr::new_delete_resource());
    for (std::uint64_t ordinal = 0; ordinal < checkpoint->runs; ++ordinal) {
        frontier.push_back(open_run(directory, checkpoint->round, ordinal, bound, identity,
                                    hooks, metrics));
    }
    erase_other_generations(directory, checkpoint->round, metrics);
    erase_file(checkpoint_stage_path(directory), &metrics);
    sync_directory(directory);
    return frontier;
}

void publish_round(const fs::path& directory, std::uint64_t round,
                   std::span<const RunDescriptor> targets, std::uint64_t source_generation,
                   const JobIdentity& identity, Metrics& metrics, const Hooks* hooks) {
    // All target runs are already synced and CRC-verified by their writers/order checks.
    publish_checkpoint(directory, {identity, round, static_cast<std::uint64_t>(targets.size())},
                       metrics, hooks);
    // Only after the new frontier is durable may the previous round's runs be overwritten.
    erase_generation(directory, source_generation, metrics);
    sync_directory(directory);
}

struct MergeHead {
    OrderKey key;
    std::uint64_t row;
    std::size_t source;
};

void materialize(const fs::path& run_dir, const RunDescriptor& run,
                 const OrderedFiles& paths, const BoundWindow& bound, const JobIdentity& identity,
                 const SortPlan& plan, Budget& budget, Metrics& metrics, const Hooks* hooks) {
    const auto fields = order_fields(bound);
    VectorPageReader reader(run_path(run_dir, run.generation, run.ordinal), PageRole::run,
                            identity, fields, budget, hooks, &metrics, plan.page_rows);
    require_descriptor(reader.descriptor(), run.ordinal, run.generation, field_count(bound));
    if (reader.descriptor().rows != run.rows) {
        throw FormatError("final sort run row count changed");
    }
    OrderedAssembler writer(paths, identity, bound, plan, budget, metrics);
    std::array<Cell, max_columns> values{};
    auto cells = std::span(values).first(bound.scan_slots.size());
    for (std::uint64_t row = 0; row < run.rows; ++row) {
        const auto key = key_from(reader, bound, row);
        const auto slot = reader.slot(row);
        for (std::size_t field = 0; field < cells.size(); ++field) {
            cells[field] = reader.layout().get_int64(reader.payload(), field + 1, slot);
        }
        writer.append(key, cells);
    }
    writer.finish();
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
    const auto ordered = order_fields(bound);
    const auto results = result_fields(bound);
    const auto work = page_work(ordered, page_rows);
    const auto catalog = catalog_page_rows * catalog_entry_bytes;
    const auto transfer = input_transfer(bound.scan_slots.size(), page_rows);
    const auto scan_layout = bound.scan_slots.size() * (sizeof(ColumnVector) + 10);
    const auto sort_min = work + transfer + scan_layout + sizeof(std::uint32_t);
    const auto scratch = std::max(40 * bound.calls.size(), 41 * results.size() + 1);
    const auto evaluation = work + page_work(results, page_rows) + catalog + scratch;
    const auto minimum = fixed_workspace_bytes + std::max({3 * work, 2 * work + catalog,
                                                            sort_min, evaluation});
    if (memory_bytes < minimum) {
        throw BudgetError("memory plan needs at least " + std::to_string(minimum) +
                          " bytes for page-rows=" + std::to_string(page_rows) +
                          ", supplied " + std::to_string(memory_bytes));
    }
    const auto available = memory_bytes - fixed_workspace_bytes;
    const auto available_fan_in = available / work - 1;
    const auto fan_in = requested_fan_in ? requested_fan_in
                                         : std::min<std::size_t>(available_fan_in, max_fan_in);
    if (fan_in > available_fan_in) {
        throw BudgetError("requested fan-in exceeds the merge working set in memory budget");
    }
    const auto slots = bound.scan_slots.size();
    const auto chunk = chunk_capacity(slots, work, transfer, available, 0);
    const auto resident = chunk_capacity(slots, work, transfer, available, catalog);
    return {page_rows, static_cast<std::uint32_t>(fan_in), minimum,
            fixed_workspace_bytes + (fan_in + 1) * work, fixed_workspace_bytes + evaluation,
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
    const auto fields = order_fields(bound);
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
        auto& reader = readers.emplace_back(run_path(directory, source.generation, source.ordinal),
                                            PageRole::run, identity, fields, budget, hooks, &metrics,
                                            plan.page_rows);
        require_descriptor(reader.descriptor(), source.ordinal, source.generation, field_count(bound));
        if (source.rows != reader.descriptor().rows) {
            throw FormatError("merge source run row count mismatch");
        }
        expected = checked_add(expected, source.rows);
        heap.push({key_from(reader, bound, 0), 0, index});
    }
    VectorPageWriter writer(run_path(directory, generation, ordinal),
                            order_descriptor(PageRole::run, identity, ordinal, generation, bound, plan),
                            fields, budget, metrics);
    std::optional<OrderKey> previous;
    while (!heap.empty()) {
        auto head = heap.top();
        heap.pop();
        if (previous && !less(*previous, head.key)) {
            throw FormatError("merge source violates the stable total order");
        }
        previous = head.key;
        auto& reader = readers[head.source];
        copy_row(reader, head.row, writer);
        ++head.row;
        if (head.row < sources[head.source].rows) {
            head.key = key_from(reader, bound, head.row);
            heap.push(head);
        }
    }
    writer.finish();
    sync_directory(directory);
    ++metrics.merged_runs;
    if (expected != writer.descriptor().rows) {
        throw FormatError("merge lost input rows");
    }
    fire(hooks, Event::merge_run_synced, run_path(directory, generation, ordinal), ordinal,
         generation);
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

fs::path round_checkpoint_path(const fs::path& directory) {
    return directory / "checkpoint.wkp";
}

namespace {

// Counts the durable initial runs (generation 0, ordinals 0..N-1) left by an attempt
// that stopped before the initial-round checkpoint was published.
std::uint64_t durable_initial_runs(const fs::path& directory) {
    std::uint64_t ordinal = 0;
    while (fs::exists(run_path(directory, 0, ordinal))) {
        ++ordinal;
    }
    return ordinal;
}

} // namespace

// Rolls a preparing job's sort workspace back to its last fully checkpointed round.
// Half-round target runs and their staging indexes are removed; the checkpointed inputs
// stay. With no checkpoint, only the generation-0 initial runs survive. Called while the
// writer lock is held, before the ordering pass reopens the workspace.
void rollback_sort_workspace(const fs::path& job_directory, const BoundWindow& bound,
                             const JobIdentity& identity, Metrics& metrics, const Hooks* hooks) {
    const auto directory = sort_directory(job_directory);
    if (!fs::is_directory(directory)) {
        return;
    }
    if (const auto checkpoint = read_checkpoint(directory, identity, hooks, metrics)) {
        // Validate every checkpointed run before trusting the frontier, then remove
        // every other generation (half-round targets above and stale sources below).
        for (std::uint64_t ordinal = 0; ordinal < checkpoint->runs; ++ordinal) {
            open_run(directory, checkpoint->round, ordinal, bound, identity, hooks, metrics);
        }
        erase_other_generations(directory, checkpoint->round, metrics);
        erase_file(checkpoint_stage_path(directory), &metrics);
        sync_directory(directory);
        return;
    }
    // No complete merge round: keep the durable initial runs, drop every later artifact.
    erase_other_generations(directory, 0, metrics);
    erase_file(checkpoint_stage_path(directory), &metrics);
    sync_directory(directory);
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

        // RunDescriptor lists are small, fixed-size metadata (one entry per durable
        // run); they live on the default heap rather than the bounded operator account,
        // whose limit is reserved for page buffers, merge heaps and scan/sort working set.
        std::pmr::vector<RunDescriptor> frontier(std::pmr::new_delete_resource());
        if (const auto checkpoint = read_checkpoint(directory, identity, hooks, metrics)) {
            // Resume at the last fully verified merge round. Half-round targets beyond
            // the checkpoint are discarded and never enter the recovered frontier.
            auto recovered = recover_frontier(directory, bound, identity, metrics, hooks);
            frontier.assign(recovered.begin(), recovered.end());
            round = checkpoint->round;
            metrics.initial_runs = 0;
            for (const auto& run : frontier) {
                if (run.generation == 0) {
                    ++metrics.initial_runs;
                }
            }
        } else {
            // No complete round yet. Reuse any initial runs already durable and only
            // scan the remaining original rows instead of regenerating every run.
            const auto reusable = durable_initial_runs(directory);
            erase_other_generations(directory, 0, metrics);
            erase_file(checkpoint_stage_path(directory), &metrics);
            auto produced = make_initial_runs(scan, directory, bound, identity, plan, expected_rows,
                                              reusable, budget, metrics, hooks);
            frontier.assign(produced.begin(), produced.end());
            // The initial set is the first complete round and the first recovery frontier.
            publish_checkpoint(directory, {identity, 0, static_cast<std::uint64_t>(frontier.size())},
                               metrics, hooks);
            sync_directory(directory);
        }

        while (frontier.size() > 1) {
            const auto source_generation = round;
            const auto target_generation = checked_add(round, 1);
            std::pmr::vector<RunDescriptor> targets(std::pmr::new_delete_resource());
            for (std::uint64_t offset = 0; offset < frontier.size();) {
                const auto group = std::min<std::uint64_t>(frontier.size() - offset, plan.fan_in);
                std::pmr::vector<RunDescriptor> sources(std::pmr::new_delete_resource());
                sources.reserve(as_size(group));
                for (std::uint64_t pos = offset; pos < offset + group; ++pos) {
                    sources.push_back(frontier[as_size(pos)]);
                }
                // One bounded merge group becomes a single target run. The sources stay
                // on disk until the whole round is checkpointed, so a stop inside the
                // group only loses its target.
                targets.push_back(merge_runs(directory, sources, targets.size(), bound, identity,
                                             plan, budget, metrics, hooks));
                offset += group;
            }
            // Every target run is durable before this checkpoint makes the round the
            // new recovery frontier; only then are the source runs removed.
            publish_round(directory, target_generation, targets, source_generation, identity,
                          metrics, hooks);
            frontier = std::move(targets);
            round = target_generation;
            ++metrics.merge_rounds;
        }

        const auto final_run = frontier.front();
        if (final_run.generation != round) {
            throw FormatError("final sort run does not match the checkpointed merge frontier");
        }
        materialize(directory, final_run, files, bound, identity, plan, budget, metrics, hooks);
        erase_generation(directory, final_run.generation, metrics);
        erase_file(round_checkpoint_path(directory), &metrics);
        erase_file(checkpoint_stage_path(directory), &metrics);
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
    return key_from(rows_, bound_, row);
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
