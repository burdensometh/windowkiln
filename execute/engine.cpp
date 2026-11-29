#include "execute/engine.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <limits>
#include <unistd.h>

namespace wk {
namespace {

using Clock = std::chrono::steady_clock;

std::uint64_t elapsed(Clock::time_point since) {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - since).count());
}

class Workspace {
public:
    explicit Workspace(std::size_t bytes) : budget(bytes) {
        reserve_ = budget.allocate(fixed_workspace_bytes);
    }

    ~Workspace() {
        budget.deallocate(reserve_, fixed_workspace_bytes);
    }

    Workspace(const Workspace&) = delete;
    Workspace& operator=(const Workspace&) = delete;

    Budget budget;

private:
    void* reserve_;
};

struct OpenOrder {
    CatalogReader catalog;
    OrderedReader rows;

    OpenOrder(const fs::path& job, const Manifest& manifest, const BoundWindow& bound,
              Budget& memory, Metrics& metrics, const Hooks* hooks)
        : catalog(catalog_path(job), manifest.identity, memory, hooks, metrics),
          rows(ordered_path(job), bound, manifest.identity, manifest.page_rows, memory, metrics, hooks) {}

    void verify(const Manifest& manifest) {
        catalog.verify(manifest.partitions, manifest.input_rows);
        rows.verify(catalog, manifest.input_rows);
        if (catalog.reader().digest() != manifest.catalog_digest) {
            throw FormatError("WKO1 ordered partition catalog SHA-256 mismatch");
        }
        if (rows.reader().digest() != manifest.order_digest) {
            throw FormatError("WKO1 ordered rows SHA-256 mismatch");
        }
    }
};

void read_prefix(const fs::path& job, const Manifest& manifest, const BoundWindow& bound,
                 OpenOrder& order, Budget& memory, Metrics& metrics, const Hooks* hooks,
                 const ResultVisitor& visitor = {}) {
    auto committed = open_committed(job, manifest, hooks, metrics);
    committed.verify(order.catalog);
    for (std::uint64_t ordinal = 0; ordinal < manifest.committed; ++ordinal) {
        const auto entry = committed.at(ordinal);
        PartitionReader partition(order.rows, order.catalog.at(ordinal));
        read_result_segment(result_path(job, ordinal, entry.generation), manifest.identity, bound,
                            entry, partition, manifest.page_rows, memory, metrics, hooks, visitor);
    }
}

SortPlan stored_plan(const BoundWindow& bound, const Manifest& manifest,
                     const RunOptions& options) {
    if (options.page_rows && *options.page_rows != manifest.page_rows) {
        throw std::invalid_argument("page rows are fixed when the job is opened");
    }
    return plan_sort(bound, manifest.page_rows, options.memory_bytes, options.fan_in);
}

void require_input(const Manifest& manifest, const PreparedWindow& prepared) {
    if (manifest.identity.input != prepared.identity.input ||
        manifest.input_rows != prepared.input.rows || manifest.input_bytes != prepared.input.bytes) {
        throw FormatError("resume input content identity differs from the job");
    }
    if (manifest.identity.spec != prepared.identity.spec ||
        manifest.identity.comparator != prepared.identity.comparator) {
        throw FormatError("resume bound specification or comparator differs from the job");
    }
}

std::string csv_header(const Schema& schema) {
    std::string line;
    const char* separator = "";
    for (const auto& field : schema) {
        line += separator;
        line += field.name;
        separator = ",";
    }
    line += '\n';
    return line;
}

void protect_job_path(const fs::path& job, const fs::path& target) {
    const auto root = fs::weakly_canonical(job);
    const auto candidate = fs::weakly_canonical(target);
    const auto point = std::mismatch(root.begin(), root.end(), candidate.begin(), candidate.end());
    if (point.first == root.end()) {
        throw std::invalid_argument("CSV export must be outside the job directory");
    }
}

// Upper bound on one CSV row: every non-NULL value fits int128's exact decimal
// spelling, plus one field separator and the newline.
std::size_t csv_line_upper(const Schema& schema) {
    std::size_t bytes = 1;
    for (const auto& field : schema) {
        bytes += (field.type == ColumnType::int128 ? 40 : 20) + 1;
    }
    return bytes;
}

void format_csv_row(const ResultBatchView& view, std::size_t row, std::pmr::string& line) {
    for (std::size_t col = 0; col < view.columns(); ++col) {
        if (col != 0) {
            line += ',';
        }
        if (const auto value = view.value(col, row)) {
            line += decimal(*value);
        }
    }
}

class CsvWriter {
public:
    CsvWriter(const fs::path& path, const Schema& schema, Budget& budget)
        : stage_(path), file_(stage_, File::Mode::create), line_(&budget) {
        line_.reserve(41 * schema.size());
    }

    ~CsvWriter() {
        if (!published_) {
            std::error_code error;
            fs::remove(stage_, error);
        }
    }

    void header(const Schema& schema) {
        write(csv_header(schema));
    }

    void append(const ResultBatchView& view) {
        for (std::size_t row = 0; row < view.rows(); ++row) {
            line_.clear();
            format_csv_row(view, row, line_);
            line_ += '\n';
            row_text(line_);
        }
    }

    void row_text(std::string_view line) {
        write(line);
        ++rows_;
    }

    Digest finish(const fs::path& target) {
        auto digest = hash_.finish();
        file_.sync();
        replace_file(stage_, target);
        published_ = true;
        return digest;
    }

    std::uint64_t rows() const noexcept { return rows_; }
    std::uint64_t bytes() const noexcept { return bytes_; }

private:
    void write(std::string_view text) {
        file_.write_exact(bytes_, std::as_bytes(std::span(text.data(), text.size())));
        hash_.append(text);
        bytes_ = checked_add(bytes_, text.size());
    }

    fs::path stage_;
    File file_;
    std::pmr::string line_;
    Sha256 hash_;
    std::uint64_t rows_ = 0;
    std::uint64_t bytes_ = 0;
    bool published_ = false;
};

fs::path csv_stage(const fs::path& target) {
    static std::atomic<std::uint64_t> sequence{0};
    return target.parent_path() /
           ("." + target.filename().string() + ".wk-" + std::to_string(::getpid()) +
            "-" + std::to_string(sequence.fetch_add(1, std::memory_order_relaxed)));
}

// A private directory beside the CSV target, so sort runs never live inside the
// job and stay on the same filesystem as the atomic CSV replacement.
class TempWorkspace {
public:
    TempWorkspace(const fs::path& parent, std::string_view name, Metrics& metrics)
        : metrics_(metrics) {
        static std::atomic<std::uint64_t> sequence{0};
        for (unsigned attempt = 0; attempt < 1024; ++attempt) {
            const auto serial = sequence.fetch_add(1, std::memory_order_relaxed);
            auto candidate = parent / (std::string(name) + ".wk-sort-" +
                                       std::to_string(::getpid()) + "-" + std::to_string(serial));
            std::error_code error;
            if (fs::create_directory(candidate, error)) {
                directory_ = std::move(candidate);
                return;
            }
            if (error && error != std::errc::file_exists) {
                throw fs::filesystem_error("create export sort directory", candidate, error);
            }
        }
        throw std::runtime_error("cannot allocate an export sort directory");
    }

    ~TempWorkspace() {
        cleanup();
    }

    TempWorkspace(const TempWorkspace&) = delete;
    TempWorkspace& operator=(const TempWorkspace&) = delete;

    const fs::path& path() const noexcept { return directory_; }

private:
    void cleanup() noexcept {
        if (directory_.empty()) {
            return;
        }
        std::uint64_t bytes = 0;
        std::error_code error;
        for (fs::recursive_directory_iterator current(directory_, error), end;
             !error && current != end; current.increment(error)) {
            std::error_code type_error;
            if (!current->is_regular_file(type_error)) {
                continue;
            }
            const auto size = current->file_size(error);
            if (error) {
                error.clear();
                continue;
            }
            bytes = checked_add(bytes, size);
        }
        error.clear();
        fs::remove_all(directory_, error);
        try {
            remove_temporary(&metrics_, bytes);
        } catch (...) {
        }
        directory_.clear();
    }

    fs::path directory_;
    Metrics& metrics_;
};

// Phase 1 spool: committed result rows are verified and copied as
// [ordinal u64][length u32][CSV row bytes], with no row payload held in memory.
class SpoolWriter {
public:
    SpoolWriter(const fs::path& path, Metrics& metrics)
        : file_(path, File::Mode::create, nullptr, &metrics), metrics_(metrics) {}

    void append(std::uint64_t ordinal, std::string_view line) {
        if (line.size() > std::numeric_limits<std::uint32_t>::max()) {
            throw FormatError("export row exceeds the sort spool record width");
        }
        std::array<Byte, 12> head{};
        put_le(head, 0, ordinal);
        put_le(head, 8, static_cast<std::uint32_t>(line.size()));
        file_.write_exact(offset_, head);
        offset_ = checked_add(offset_, head.size());
        file_.write_exact(offset_, std::as_bytes(std::span(line.data(), line.size())));
        offset_ = checked_add(offset_, line.size());
        add_temporary(&metrics_, checked_add(head.size(), line.size()));
        ++rows_;
    }

    std::uint64_t rows() const noexcept { return rows_; }

private:
    File file_;
    Metrics& metrics_;
    std::uint64_t offset_ = 0;
    std::uint64_t rows_ = 0;
};

class RecordReader {
public:
    RecordReader(const fs::path& path, std::size_t buffer_bytes, Budget& memory)
        : file_(path, File::Mode::read), size_(file_.size()),
          buffer_(std::max<std::size_t>(buffer_bytes, 12), &memory) {}

    RecordReader(const RecordReader&) = delete;
    RecordReader& operator=(const RecordReader&) = delete;

    bool next(std::uint64_t& ordinal, std::pmr::string& line) {
        if (remaining() == 0) {
            return false;
        }
        std::array<Byte, 12> head{};
        read_exact(head);
        ordinal = load_le<std::uint64_t>(head, 0);
        const auto length = load_le<std::uint32_t>(head, 8);
        line.clear();
        line.resize(length);
        read_exact(std::as_writable_bytes(std::span(line.data(), line.size())));
        return true;
    }

private:
    std::uint64_t remaining() const noexcept {
        return static_cast<std::uint64_t>(tail_ - head_) + (size_ - position_);
    }

    void read_exact(std::span<Byte> bytes) {
        while (!bytes.empty()) {
            if (head_ == tail_) {
                const auto left = size_ - position_;
                if (left == 0) {
                    throw FormatError("export sort spool ended inside a record");
                }
                const auto take = static_cast<std::size_t>(std::min<std::uint64_t>(left, buffer_.size()));
                file_.read_exact(position_, std::span(buffer_).first(take));
                position_ = checked_add(position_, take);
                head_ = 0;
                tail_ = take;
            }
            const auto count = std::min(bytes.size(), tail_ - head_);
            std::memcpy(bytes.data(), buffer_.data() + head_, count);
            head_ += count;
            bytes = bytes.subspan(count);
        }
    }

    File file_;
    std::uint64_t size_;
    std::uint64_t position_ = 0;
    std::pmr::vector<Byte> buffer_;
    std::size_t head_ = 0;
    std::size_t tail_ = 0;
    std::size_t line_hint_;
};

struct SortEntry {
    std::uint64_t ordinal;
    std::size_t offset;
    std::uint32_t length;
};

// Phase 2 sorter: fills a bounded arena, sorts entries by ordinal, and spills a
// sorted run. Records larger than the whole arena become their own run.
class RunSorter {
public:
    RunSorter(const fs::path& directory, std::size_t arena_bytes, std::size_t entry_capacity,
              Budget& memory, Metrics& metrics)
        : directory_(directory), arena_(arena_bytes, &memory), entries_(&memory),
          metrics_(metrics) {
        entries_.reserve(entry_capacity);
        entry_capacity_ = std::max<std::size_t>(entry_capacity, 1);
    }

    void add(std::uint64_t ordinal, std::string_view line) {
        if (line.size() > std::numeric_limits<std::uint32_t>::max()) {
            throw FormatError("export row exceeds the sort run record width");
        }
        if (line.size() > arena_.size()) {
            // A record that cannot share the arena becomes its own sorted run.
            flush();
            const auto path = next_run_path();
            File output(path, File::Mode::create, nullptr, &metrics_);
            write_record(output, ordinal, line.data(), line.size());
            add_temporary(&metrics_, checked_add(record_header_bytes, line.size()));
            runs_.push_back(path);
            return;
        }
        if (used_ + line.size() > arena_.size() || entries_.size() == entry_capacity_) {
            flush();
        }
        std::memcpy(arena_.data() + used_, line.data(), line.size());
        entries_.push_back({ordinal, used_, static_cast<std::uint32_t>(line.size())});
        used_ += line.size();
    }

    void finish() {
        flush();
    }

    const std::vector<fs::path>& runs() const noexcept { return runs_; }
    std::vector<fs::path> take_runs() { return std::move(runs_); }

private:
    static constexpr std::size_t record_header_bytes = 12;

    fs::path next_run_path() {
        return directory_ / ("run-" + std::to_string(runs_.size()) + ".wks");
    }

    static void write_record(File& output, std::uint64_t ordinal, const char* data,
                             std::size_t length) {
        std::array<Byte, record_header_bytes> head{};
        put_le(head, 0, ordinal);
        put_le(head, 8, static_cast<std::uint32_t>(length));
        output.write_exact(0, head);
        output.write_exact(record_header_bytes,
                           std::as_bytes(std::span(data, length)));
    }

    void flush() {
        if (entries_.empty()) {
            return;
        }
        std::sort(entries_.begin(), entries_.end(),
                  [](const SortEntry& left, const SortEntry& right) {
                      return left.ordinal < right.ordinal;
                  });
        for (std::size_t index = 1; index < entries_.size(); ++index) {
            if (entries_[index - 1].ordinal == entries_[index].ordinal) {
                throw FormatError("export input row ordinals are not unique");
            }
        }
        const auto path = next_run_path();
        File output(path, File::Mode::create, nullptr, &metrics_);
        std::array<Byte, record_header_bytes> head{};
        std::uint64_t offset = 0;
        std::uint64_t bytes = 0;
        for (const auto& entry : entries_) {
            put_le(head, 0, entry.ordinal);
            put_le(head, 8, entry.length);
            output.write_exact(offset, head);
            offset = checked_add(offset, head.size());
            output.write_exact(offset, std::span(arena_).subspan(
                                           static_cast<std::ptrdiff_t>(entry.offset),
                                           entry.length));
            offset = checked_add(offset, entry.length);
            bytes = checked_add(bytes, checked_add(head.size(), entry.length));
        }
        add_temporary(&metrics_, bytes);
        runs_.push_back(path);
        entries_.clear();
        used_ = 0;
    }

    fs::path directory_;
    std::pmr::vector<Byte> arena_;
    std::pmr::vector<SortEntry> entries_;
    Metrics& metrics_;
    std::size_t entry_capacity_;
    std::size_t used_ = 0;
    std::vector<fs::path> runs_;
};

void erase_run(const fs::path& path, Metrics& metrics) {
    erase_file(path, &metrics);
}

// Merge one group of sorted runs. A final group writes CSV rows; an
// intermediate group writes another sorted run. Ordinals must be strict.
void merge_group(const std::vector<fs::path>& inputs, bool final, CsvWriter* writer,
                 const fs::path& output_path, std::size_t line_hint,
                 std::size_t reader_buffer, Budget& memory, Metrics& metrics,
                 std::vector<fs::path>& produced) {
    struct Cursor {
        Cursor(Budget& memory, std::size_t hint) : line(&memory) {
            line.reserve(hint);
        }
        std::unique_ptr<RecordReader> reader;
        std::pmr::string line;
        std::uint64_t ordinal = 0;
        bool live = false;
    };
    std::vector<std::unique_ptr<Cursor>> cursors;
    cursors.reserve(inputs.size());
    for (const auto& path : inputs) {
        auto cursor = std::make_unique<Cursor>(memory, line_hint);
        cursor->reader = std::make_unique<RecordReader>(path, reader_buffer, memory);
        cursor->live = cursor->reader->next(cursor->ordinal, cursor->line);
        cursors.push_back(std::move(cursor));
    }

    std::optional<File> output;
    std::uint64_t offset = 0;
    std::uint64_t bytes = 0;
    if (!final) {
        output.emplace(output_path, File::Mode::create, nullptr, &metrics);
    }

    bool have_previous = false;
    std::uint64_t previous = 0;
    for (;;) {
        Cursor* best = nullptr;
        for (auto& cursor : cursors) {
            if (cursor->live && (!best || cursor->ordinal < best->ordinal)) {
                best = cursor.get();
            }
        }
        if (!best) {
            break;
        }
        if (have_previous && best->ordinal == previous) {
            throw FormatError("export input row ordinals are not unique");
        }
        have_previous = true;
        previous = best->ordinal;
        if (final) {
            writer->row_text(best->line);
        } else {
            std::array<Byte, 12> head{};
            put_le(head, 0, best->ordinal);
            put_le(head, 8, static_cast<std::uint32_t>(best->line.size()));
            output->write_exact(offset, head);
            offset = checked_add(offset, head.size());
            output->write_exact(offset, std::as_bytes(std::span(best->line.data(), best->line.size())));
            offset = checked_add(offset, best->line.size());
            bytes = checked_add(bytes, checked_add(head.size(), best->line.size()));
        }
        best->live = best->reader->next(best->ordinal, best->line);
    }

    if (output) {
        add_temporary(&metrics, bytes);
        produced.push_back(output_path);
    }
}

std::size_t merge_buffer_bytes(std::size_t available) {
    // Small per-reader codec window; the row itself lives in its own line buffer.
    return std::clamp<std::size_t>(available / 512, 512, 16 * 1024);
}

std::size_t merge_fan_in(std::size_t available, std::size_t line_hint, std::uint32_t planned) {
    const std::size_t buffer = merge_buffer_bytes(available);
    const std::size_t per_reader = buffer + line_hint + 64;
    if (available < 2 * per_reader) {
        throw BudgetError("export merge needs at least " + std::to_string(2 * per_reader) +
                          " bytes for two ordered row streams, supplied " +
                          std::to_string(available));
    }
    std::size_t fan = available / per_reader;
    fan = std::min<std::size_t>(fan, std::max<std::uint32_t>(planned, 2));
    return std::max<std::size_t>(fan, 2);
}

void export_input_order(const fs::path& job, const Manifest& manifest, const BoundWindow& bound,
                        const SortPlan& plan, const fs::path& csv, CsvWriter& writer,
                        Budget& memory, Metrics& metrics, const Hooks* hooks) {
    TempWorkspace workspace(csv.parent_path(), "." + csv.filename().string(), metrics);
    const auto spool_path = workspace.path() / "rows.spool";
    const auto line_hint = csv_line_upper(bound.output_schema);

    std::pmr::string line(&memory);
    line.reserve(line_hint);
    {
        SpoolWriter spool(spool_path, metrics);
        {
            OpenOrder order(job, manifest, bound, memory, metrics, hooks);
            order.verify(manifest);
            read_prefix(job, manifest, bound, order, memory, metrics, hooks,
                        [&](const ResultBatchView& view) {
                            for (std::size_t row = 0; row < view.rows(); ++row) {
                                line.clear();
                                format_csv_row(view, row, line);
                                line += '\n';
                                const auto ordinal = view.value(2, row);
                                if (!ordinal || *ordinal < 0 ||
                                    static_cast<UWide>(*ordinal) >= manifest.input_rows) {
                                    throw FormatError(
                                        "export row ordinal is outside the input extent");
                                }
                                spool.append(static_cast<std::uint64_t>(*ordinal), line);
                            }
                        });
        }
        if (spool.rows() != manifest.committed_rows) {
            throw FormatError("exported rows differ from the published prefix");
        }
    }
    line.clear();
    line.shrink_to_fit();

    std::vector<fs::path> runs;
    {
        const auto buffer_bytes = merge_buffer_bytes(memory.available());
        RecordReader reader(spool_path, buffer_bytes, memory);
        std::pmr::string record(&memory);
        record.reserve(line_hint);
        const auto chunk = memory.available();
        // Split the free budget with headroom so both allocations fit exactly.
        const auto entry_capacity =
            std::max<std::size_t>(chunk / 8 / sizeof(SortEntry), 1);
        const auto entry_bytes = entry_capacity * sizeof(SortEntry);
        const auto payload_bytes = chunk > 2 * entry_bytes ? chunk / 2 : 0;
        RunSorter sorter(workspace.path(), payload_bytes, entry_capacity, memory, metrics);
        std::uint64_t ordinal = 0;
        while (reader.next(ordinal, record)) {
            sorter.add(ordinal, record);
        }
        sorter.finish();
        runs = sorter.take_runs();
    }

    const auto buffer_bytes = merge_buffer_bytes(memory.available());
    const auto fan = merge_fan_in(memory.available(), line_hint, plan.fan_in);
    std::size_t serial = 0;
    std::vector<fs::path> produced;
    while (runs.size() > fan) {
        std::vector<fs::path> next;
        for (std::size_t first = 0; first < runs.size(); first += fan) {
            const auto last = std::min(first + fan, runs.size());
            std::vector<fs::path> group(runs.begin() + static_cast<std::ptrdiff_t>(first),
                                        runs.begin() + static_cast<std::ptrdiff_t>(last));
            const auto output = workspace.path() /
                                ("merge-" + std::to_string(serial++) + ".wks");
            merge_group(group, false, nullptr, output, line_hint, buffer_bytes, memory, metrics,
                        next);
            for (const auto& path : group) {
                erase_run(path, metrics);
            }
        }
        runs = std::move(next);
    }
    if (!runs.empty()) {
        merge_group(runs, true, &writer, {}, line_hint, buffer_bytes, memory, metrics, produced);
    }
}

} // namespace

PreparedWindow prepare_window(const fs::path& input, WindowSpec spec, const Hooks* hooks,
                              Metrics* metrics, const BatchVisitor& visitor) {
    BatchReader reader(input, hooks, metrics);
    auto bound = bind_window(reader.schema(), std::move(spec));
    auto description = reader.describe(visitor);
    const JobIdentity identity{description.digest, bound.digest, bound.comparator};
    return {std::move(description), std::move(bound), identity};
}

RunReport run_or_resume(const fs::path& input, const fs::path& job, WindowSpec spec,
                        const RunOptions& options, bool resume) {
    RunReport report{};
    auto prepared = prepare_window(input, std::move(spec), options.hooks, &report.metrics);
    const auto& bound = prepared.window;
    if (!resume) {
        report.plan = plan_sort(bound, options.page_rows.value_or(default_page_rows),
                                options.memory_bytes, options.fan_in);
    }
    auto writer = lock_job_writer(job, !resume);
    if (resume) {
        report.manifest = open_manifest(job, options.hooks, report.metrics);
        require_input(report.manifest, prepared);
        report.plan = stored_plan(bound, report.manifest, options);
    }
    Workspace workspace(options.memory_bytes);
    auto& memory = workspace.budget;
    auto& manifest = report.manifest;
    auto& metrics = report.metrics;
    if (resume) {
        record_space(job, metrics);
        report.resumed_at = manifest.committed;
        read_job_spec(job, manifest, options.hooks, metrics);
        if (manifest.phase != Phase::preparing) {
            const auto started = Clock::now();
            OpenOrder order(job, manifest, bound, memory, metrics, options.hooks);
            order.verify(manifest);
            read_prefix(job, manifest, bound, order, memory, metrics, options.hooks);
            metrics.verify_ns = elapsed(started);
        }
        discard_unpublished(job, manifest, metrics);
    } else {
        manifest = create_job(job, bound, prepared.identity, prepared.input.bytes,
                              prepared.input.rows, report.plan.page_rows, metrics);
    }

    if (manifest.phase == Phase::preparing) {
        const auto files = order_partition_stream(input, job, bound, manifest.identity, report.plan,
                                                  manifest.input_rows, memory, metrics, options.hooks);
        // Detect an input replacement between the prepare and order passes before publication.
        File final_input(input, File::Mode::read, options.hooks, &metrics);
        if (hash_file(final_input) != manifest.identity.input) {
            throw FormatError("input file changed while generating the ordered partition stream");
        }
        publish_order(job, manifest, files, metrics);
    }
    if (manifest.phase == Phase::ordered) {
        const auto started = Clock::now();
        OpenOrder order(job, manifest, bound, memory, metrics, options.hooks);
        while (manifest.committed < manifest.partitions) {
            const auto meta = order.catalog.at(manifest.committed);
            PartitionReader partition(order.rows, meta);
            const auto generation = checked_add(manifest.generation, 1);
            evaluate_partition(partition, bound, manifest.identity,
                               staged_result_path(job, meta.ordinal, generation),
                               manifest.page_rows, generation, memory, metrics);
            commit_partition(job, manifest, meta, static_cast<std::uint32_t>(bound.output_schema.size()),
                             metrics, options.hooks);
        }
        metrics.evaluate_ns = elapsed(started);
    }
    metrics.peak_memory_bytes = memory.peak();
    return report;
}

InspectReport inspect_job(const fs::path& job, const RunOptions& options, bool verify,
                          const PartitionVisitor& visitor, const PageVisitor& pages) {
    InspectReport report{};
    auto& metrics = report.metrics;
    report.manifest = open_manifest(job, options.hooks, metrics);
    const auto& manifest = report.manifest;
    report.window = read_job_spec(job, manifest, options.hooks, metrics);
    if (verify || visitor || pages) {
        (void)stored_plan(report.window, manifest, options);
        Workspace workspace(options.memory_bytes);
        auto& memory = workspace.budget;
        const auto started = Clock::now();
        if (manifest.phase != Phase::preparing && (verify || visitor)) {
            OpenOrder order(job, manifest, report.window, memory, metrics, options.hooks);
            if (verify) {
                order.verify(manifest);
                read_prefix(job, manifest, report.window, order, memory, metrics, options.hooks);
            }
            if (visitor) {
                auto reader = open_committed(job, manifest, options.hooks, metrics);
                reader.verify(order.catalog);
                for (std::uint64_t i = 0; i < manifest.partitions; ++i) {
                    visitor(order.catalog.at(i), i < manifest.committed
                                ? std::optional(reader.at(i)) : std::nullopt);
                }
            }
        } else if (verify) {
            (void)open_committed(job, manifest, options.hooks, metrics);
        }
        if (pages) {
            report.pages = audit_published_pages(job, manifest, report.window, memory, metrics,
                                                 options.hooks, pages);
        }
        report.verified = verify;
        metrics.peak_memory_bytes = memory.peak();
        metrics.verify_ns = elapsed(started);
    }
    record_space(job, metrics);
    return report;
}

RunAudit inspect_run(const fs::path& job, const fs::path& run, const RunOptions& options,
                     const PageVisitor& visitor) {
    Metrics metrics;
    const auto manifest = open_manifest(job, options.hooks, metrics);
    const auto bound = read_job_spec(job, manifest, options.hooks, metrics);
    (void)stored_plan(bound, manifest, options);
    Workspace workspace(options.memory_bytes);
    return audit_run(run, manifest, bound, workspace.budget, options.hooks, visitor);
}

Manifest visit_committed(const fs::path& job, const RunOptions& options,
                         const ResultVisitor& visitor) {
    Metrics metrics;
    auto manifest = open_manifest(job, options.hooks, metrics);
    const auto bound = read_job_spec(job, manifest, options.hooks, metrics);
    (void)stored_plan(bound, manifest, options);
    Workspace workspace(options.memory_bytes);
    if (manifest.phase != Phase::preparing) {
        OpenOrder order(job, manifest, bound, workspace.budget, metrics, options.hooks);
        order.verify(manifest);
        read_prefix(job, manifest, bound, order, workspace.budget, metrics, options.hooks, visitor);
    }
    return manifest;
}

ExportReport export_committed(const fs::path& job, const fs::path& csv,
                              const RunOptions& options, bool require_complete,
                              ExportOrder order) {
    ExportReport report{};
    auto& metrics = report.metrics;
    report.manifest = open_manifest(job, options.hooks, metrics);
    const auto& manifest = report.manifest;
    if (require_complete && manifest.phase != Phase::complete) {
        throw FormatError("export requested a complete result, but the job still has a pending suffix");
    }
    protect_job_path(job, csv);
    const auto bound = read_job_spec(job, manifest, options.hooks, metrics);
    const auto plan = stored_plan(bound, manifest, options);
    Workspace workspace(options.memory_bytes);
    auto& memory = workspace.budget;
    CsvWriter writer(csv_stage(csv), bound.output_schema, memory);
    writer.header(bound.output_schema);
    if (manifest.phase != Phase::preparing) {
        const auto started = Clock::now();
        if (order == ExportOrder::committed) {
            OpenOrder ordered(job, manifest, bound, memory, metrics, options.hooks);
            ordered.verify(manifest);
            read_prefix(job, manifest, bound, ordered, memory, metrics, options.hooks,
                        [&](const ResultBatchView& view) { writer.append(view); });
        } else {
            export_input_order(job, manifest, bound, plan, csv, writer, memory, metrics,
                               options.hooks);
        }
        metrics.verify_ns = elapsed(started);
    }
    if (writer.rows() != manifest.committed_rows) {
        throw FormatError("exported rows differ from the published prefix");
    }
    report.result_digest = writer.finish(csv);
    report.rows = writer.rows();
    report.bytes = writer.bytes();
    metrics.peak_memory_bytes = memory.peak();
    return report;
}

} // namespace wk
