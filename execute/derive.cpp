#include "execute/derive.hpp"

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

struct LinkedOrder {
    CatalogReader catalog;
    OrderedReader rows;

    LinkedOrder(const fs::path& job, const JobIdentity& identity, const BoundWindow& bound,
                std::uint32_t page_rows, Budget& memory, Metrics& metrics, const Hooks* hooks)
        : catalog(catalog_path(job), identity, memory, hooks, metrics),
          rows(ordered_path(job), bound, identity, page_rows, memory, metrics, hooks) {}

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

void read_prefix(const fs::path& job, const Manifest& manifest, const BoundWindow& canonical,
                 const BoundWindow& order_bound, LinkedOrder& order, Budget& memory,
                 Metrics& metrics, const Hooks* hooks, const ResultVisitor& visitor = {}) {
    auto committed = open_committed(job, manifest, hooks, metrics);
    committed.verify(order.catalog);
    for (std::uint64_t ordinal = 0; ordinal < manifest.committed; ++ordinal) {
        const auto entry = committed.at(ordinal);
        PartitionReader partition(order.rows, order.catalog.at(ordinal));
        read_result_segment(result_path(job, ordinal, entry.generation), manifest.identity,
                            canonical, entry, partition, manifest.page_rows, memory, metrics,
                            hooks, visitor, &order_bound);
    }
}

SortPlan stored_plan(const BoundWindow& bound, const Manifest& manifest,
                     const RunOptions& options) {
    if (options.page_rows && *options.page_rows != manifest.page_rows) {
        throw std::invalid_argument("page rows are fixed when the job is opened");
    }
    return plan_sort(bound, manifest.page_rows, options.memory_bytes, options.fan_in);
}

void protect_distinct_paths(const fs::path& source, const fs::path& target) {
    const auto left = fs::weakly_canonical(source);
    const auto right = fs::weakly_canonical(target);
    const auto point = std::mismatch(left.begin(), left.end(), right.begin(), right.end());
    if (point.first == left.end() || point.first == right.end()) {
        throw std::invalid_argument("derived job must live outside the source job directory");
    }
}

// Rebinds the derived window onto the source ordered file's physical scan
// layout. Output schema, digests and function semantics stay untouched; only
// the coordinates used to address ordered WKO1 fields change.
BoundWindow remap_to_order(const BoundWindow& derived, const OrderLinkage& linkage) {
    BoundWindow ordered = derived;
    ordered.scan_slots = linkage.scan_slots;
    // A derived projection position names a physical input column through
    // derived.scan_slots; the ordered file names the same physical column by
    // its position in the linkage's original projection. Resolve the physical
    // column explicitly so reordered or subset projections cannot alias fields.
    const auto physical_at = [&](std::uint16_t derived_slot) {
        return derived.scan_slots.at(derived_slot);
    };
    const auto field_for_physical = [&](std::uint16_t physical) {
        const auto found = std::find(linkage.scan_slots.begin(), linkage.scan_slots.end(),
                                     physical);
        if (found == linkage.scan_slots.end()) {
            throw FormatError("ordered data cannot supply column physical slot " +
                              std::to_string(physical));
        }
        return static_cast<std::uint16_t>(found - linkage.scan_slots.begin());
    };
    const auto locate = [&](std::uint16_t derived_slot) {
        return field_for_physical(physical_at(derived_slot));
    };
    ordered.partition_slot = locate(derived.partition_slot);
    ordered.order_slot = locate(derived.order_slot);
    for (auto& slot : ordered.project_slots) {
        slot = locate(derived.project_slots.at(
            static_cast<std::size_t>(&slot - ordered.project_slots.data())));
    }
    for (auto& call : ordered.calls) {
        const auto& original = derived.calls.at(
            static_cast<std::size_t>(&call - ordered.calls.data()));
        if (original.function == Function::sum || original.function == Function::count) {
            call.slot = locate(original.slot);
        }
    }
    return ordered;
}

} // namespace

void require_order_compatible(const BoundWindow& source, const BoundWindow& derived) {
    if (source.partition_physical != derived.partition_physical) {
        throw std::invalid_argument(
            "derived window must reuse the source partition column to keep the total order");
    }
    if (source.order_physical != derived.order_physical) {
        throw std::invalid_argument(
            "derived window must reuse the source order column to keep the total order");
    }
    if (source.spec.direction != derived.spec.direction ||
        source.spec.nulls != derived.spec.nulls) {
        throw std::invalid_argument(
            "derived window must reuse the source sort direction and NULL placement");
    }
    if (source.comparator != derived.comparator) {
        throw FormatError("derived comparator identity differs from the published total order");
    }
    for (const auto physical : derived.scan_slots) {
        if (std::find(source.scan_slots.begin(), source.scan_slots.end(), physical) ==
            source.scan_slots.end()) {
            throw std::invalid_argument(
                "derived window references a column absent from the source ordered data: " +
                source.input_schema.at(physical).name);
        }
    }
}

std::optional<OrderSource> open_order_source(const fs::path& job, const BoundWindow& derived,
                                             const Manifest& manifest, const Hooks* hooks,
                                             Metrics& metrics) {
    if (!has_linkage(job)) {
        return std::nullopt;
    }
    const auto linkage = read_linkage(job, hooks, metrics);
    if (linkage.identity.input != manifest.identity.input ||
        linkage.identity.comparator != manifest.identity.comparator ||
        linkage.order_digest != manifest.order_digest ||
        linkage.catalog_digest != manifest.catalog_digest) {
        throw FormatError("order linkage identity no longer matches the derived manifest");
    }
    if (linkage.identity.spec == manifest.identity.spec) {
        throw FormatError("order linkage cannot point at a job with its own specification");
    }
    auto ordered = remap_to_order(derived, linkage);
    return OrderSource{linkage.identity, std::move(ordered), linkage.page_rows};
}

RunReport derive_or_resume(const fs::path& source_job, const fs::path& target_job,
                           WindowSpec spec, const RunOptions& options, bool resume) {
    RunReport report{};
    auto& metrics = report.metrics;
    protect_distinct_paths(source_job, target_job);

    BoundWindow bound;
    OrderSource order_source;
    std::optional<File> writer;

    if (!resume) {
        const auto source_manifest = open_manifest(source_job, options.hooks, metrics);
        if (source_manifest.phase == Phase::preparing) {
            throw FormatError("a derived window requires a job with published ordered data");
        }
        const auto source_bound = read_job_spec(source_job, source_manifest, options.hooks,
                                                metrics);
        bound = bind_window(source_bound.input_schema, std::move(spec));
        require_order_compatible(source_bound, bound);

        // When the source is itself derived, follow its linkage to the original
        // ordered WKO1 pages. The linkage scan projection holds physical input
        // slots, while the derived bound holds its own projection positions.
        OrderLinkage linkage;
        if (has_linkage(source_job)) {
            linkage = read_linkage(source_job, options.hooks, metrics);
            if (linkage.identity.input != source_manifest.identity.input ||
                linkage.order_digest != source_manifest.order_digest ||
                linkage.catalog_digest != source_manifest.catalog_digest) {
                throw FormatError("source order linkage does not match its manifest");
            }
        } else {
            linkage = {source_manifest.identity, source_manifest.order_digest,
                       source_manifest.catalog_digest, source_manifest.page_rows,
                       source_bound.scan_slots};
        }
        const JobIdentity derived_identity{source_manifest.identity.input, bound.digest,
                                           bound.comparator};
        const auto plan = plan_sort(bound, options.page_rows.value_or(default_page_rows),
                                    options.memory_bytes, options.fan_in);
        // The derived projection positions resolve to physical input columns;
        // remap_to_order locates those columns inside the linked order layout.
        order_source = {linkage.identity, remap_to_order(bound, linkage), linkage.page_rows};
        // Only now acquire the target writer lock and create its directory.
        writer.emplace(lock_job_writer(target_job, true));
        report.plan = plan;
        report.manifest = create_derived_job(
            target_job, source_job, bound, derived_identity, source_manifest, linkage,
            plan.page_rows, metrics);
    } else {
        writer.emplace(lock_job_writer(target_job, false));
        report.manifest = open_manifest(target_job, options.hooks, metrics);
        bound = read_job_spec(target_job, report.manifest, options.hooks, metrics);
        report.plan = stored_plan(bound, report.manifest, options);
        auto loaded = open_order_source(target_job, bound, report.manifest, options.hooks,
                                        metrics);
        if (!loaded) {
            throw FormatError("resume target is not a derived window job");
        }
        order_source = std::move(*loaded);
    }

    Workspace workspace(options.memory_bytes);
    auto& memory = workspace.budget;
    auto& manifest = report.manifest;
    const BoundWindow& order_bound = order_source.bound;
    if (resume) {
        record_space(target_job, metrics);
        report.resumed_at = manifest.committed;
        const auto started = Clock::now();
        LinkedOrder order(target_job, order_source.identity, order_bound,
                          order_source.page_rows, memory, metrics, options.hooks);
        order.verify(manifest);
        read_prefix(target_job, manifest, bound, order_bound, order, memory, metrics,
                    options.hooks);
        metrics.verify_ns = elapsed(started);
        discard_unpublished(target_job, manifest, metrics);
    }

    if (manifest.phase == Phase::ordered) {
        const auto started = Clock::now();
        LinkedOrder order(target_job, order_source.identity, order_bound,
                          order_source.page_rows, memory, metrics, options.hooks);
        while (manifest.committed < manifest.partitions) {
            const auto meta = order.catalog.at(manifest.committed);
            PartitionReader partition(order.rows, meta);
            const auto generation = checked_add(manifest.generation, 1);
            evaluate_partition(partition, order_bound, manifest.identity,
                               staged_result_path(target_job, meta.ordinal, generation),
                               manifest.page_rows, generation, memory, metrics);
            commit_partition(target_job, manifest, meta,
                             static_cast<std::uint32_t>(bound.output_schema.size()), metrics,
                             options.hooks);
        }
        metrics.evaluate_ns = elapsed(started);
    }
    metrics.peak_memory_bytes = memory.peak();
    return report;
}

} // namespace wk
