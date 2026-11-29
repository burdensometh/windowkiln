#include "execute/engine.hpp"
#include "execute/derive.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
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
              Budget& memory, Metrics& metrics, const Hooks* hooks,
              const OrderSource* source = nullptr)
        : catalog(catalog_path(job),
                  source ? source->identity : manifest.identity, memory, hooks, metrics),
          rows(ordered_path(job), bound,
               source ? source->identity : manifest.identity,
               source ? source->page_rows : manifest.page_rows, memory, metrics, hooks) {}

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
                 const ResultVisitor& visitor = {}, const BoundWindow* order_bound = nullptr) {
    auto committed = open_committed(job, manifest, hooks, metrics);
    committed.verify(order.catalog);
    for (std::uint64_t ordinal = 0; ordinal < manifest.committed; ++ordinal) {
        const auto entry = committed.at(ordinal);
        PartitionReader partition(order.rows, order.catalog.at(ordinal));
        read_result_segment(result_path(job, ordinal, entry.generation), manifest.identity, bound,
                            entry, partition, manifest.page_rows, memory, metrics, hooks, visitor,
                            order_bound);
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
            for (std::size_t col = 0; col < view.columns(); ++col) {
                if (col != 0) {
                    line_ += ',';
                }
                if (const auto value = view.value(col, row)) {
                    line_ += decimal(*value);
                }
            }
            line_ += '\n';
            write(line_);
            ++rows_;
        }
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
    auto order_source = open_order_source(job, report.window, manifest, options.hooks, metrics);
    const BoundWindow* order_bound = order_source ? &order_source->bound : &report.window;
    if (verify || visitor || pages) {
        (void)stored_plan(report.window, manifest, options);
        Workspace workspace(options.memory_bytes);
        auto& memory = workspace.budget;
        const auto started = Clock::now();
        if (manifest.phase != Phase::preparing && (verify || visitor)) {
            OpenOrder order(job, manifest, *order_bound, memory, metrics, options.hooks,
                            order_source ? &*order_source : nullptr);
            if (verify) {
                order.verify(manifest);
                read_prefix(job, manifest, report.window, order, memory, metrics, options.hooks,
                            {}, order_source ? &order_source->bound : nullptr);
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
            report.pages = audit_published_pages(
                job, manifest, *order_bound, order_source ? &order_source->identity : nullptr,
                order_source ? order_source->page_rows : manifest.page_rows, memory, metrics,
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
    auto order_source = open_order_source(job, bound, manifest, options.hooks, metrics);
    Workspace workspace(options.memory_bytes);
    return audit_run(run, manifest, order_source ? order_source->bound : bound,
                     order_source ? &order_source->identity : nullptr,
                     order_source ? order_source->page_rows : manifest.page_rows,
                     workspace.budget, options.hooks, visitor);
}

Manifest visit_committed(const fs::path& job, const RunOptions& options,
                         const ResultVisitor& visitor) {
    Metrics metrics;
    auto manifest = open_manifest(job, options.hooks, metrics);
    const auto bound = read_job_spec(job, manifest, options.hooks, metrics);
    (void)stored_plan(bound, manifest, options);
    auto order_source = open_order_source(job, bound, manifest, options.hooks, metrics);
    Workspace workspace(options.memory_bytes);
    if (manifest.phase != Phase::preparing) {
        OpenOrder order(job, manifest, order_source ? order_source->bound : bound,
                        workspace.budget, metrics, options.hooks,
                        order_source ? &*order_source : nullptr);
        order.verify(manifest);
        read_prefix(job, manifest, bound, order, workspace.budget, metrics, options.hooks, visitor,
                    order_source ? &order_source->bound : nullptr);
    }
    return manifest;
}

ExportReport export_committed(const fs::path& job, const fs::path& csv,
                              const RunOptions& options, bool require_complete) {
    ExportReport report{};
    auto& metrics = report.metrics;
    report.manifest = open_manifest(job, options.hooks, metrics);
    const auto& manifest = report.manifest;
    if (require_complete && manifest.phase != Phase::complete) {
        throw FormatError("export requested a complete result, but the job still has a pending suffix");
    }
    protect_job_path(job, csv);
    const auto bound = read_job_spec(job, manifest, options.hooks, metrics);
    (void)stored_plan(bound, manifest, options);
    auto order_source = open_order_source(job, bound, manifest, options.hooks, metrics);
    Workspace workspace(options.memory_bytes);
    auto& memory = workspace.budget;
    CsvWriter writer(csv_stage(csv), bound.output_schema, memory);
    writer.header(bound.output_schema);
    if (manifest.phase != Phase::preparing) {
        const auto started = Clock::now();
        OpenOrder order(job, manifest, order_source ? order_source->bound : bound, memory,
                        metrics, options.hooks, order_source ? &*order_source : nullptr);
        order.verify(manifest);
        read_prefix(job, manifest, bound, order, memory, metrics, options.hooks,
                    [&](const ResultBatchView& view) { writer.append(view); },
                    order_source ? &order_source->bound : nullptr);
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
