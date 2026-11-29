// Fixed acceptance fixture for narrow-key external sorting.
//
// Writes 10,000 rows with 32 projected payload columns and runs the window job under
// a 36,000-byte memory budget. The workload is wide enough that the operator must
// spill, and small enough that each sort chunk holds ~50 rows, so at least two merge
// rounds are forced. The tool reports the initial-run and merge-run staging bytes and
// checks that the merge phase writes less than half of the baseline plan's merge
// staging bytes while never exceeding the same memory limit.
//
// The same input is also re-divided into different batch extents and the job is
// stopped after ORDERED, then resumed; every plan must return the identical payload
// for each original row ordinal and the identical CSV SHA-256.

#include "execute/engine.hpp"

#include <iostream>
#include <limits>
#include <map>

namespace {

using namespace wk;

constexpr std::uint64_t fixture_rows = 10000;
constexpr std::size_t fixture_payload_columns = 32;
constexpr std::size_t fixture_budget = 36000;
constexpr std::uint32_t fixture_page_rows = 4;

// Thrown from the durable-event hook to stop a run just after ORDERED publishes.
struct OrderStopped {};

Schema schema() {
    Schema result;
    result.push_back({"p", ColumnType::int64, true});
    result.push_back({"k", ColumnType::int64, true});
    for (std::size_t column = 0; column < fixture_payload_columns; ++column) {
        result.push_back({"v" + std::to_string(column), ColumnType::int64, true});
    }
    return result;
}

WindowSpec spec() {
    std::string text =
        "partition=p\norder=k\ndirection=asc\nframe=rows,preceding:2,following:1\nproject=";
    for (std::size_t column = 0; column < fixture_payload_columns; ++column) {
        if (column != 0) {
            text += ',';
        }
        text += "v" + std::to_string(column);
    }
    text +=
        "\nfunctions=sum:v0:total,count:v1:present,count_all:physical,row_number:rn,"
        "rank:rk,dense_rank:dk,sum:v31:tail\n";
    return parse_spec(text);
}

struct Generator {
    std::uint64_t state;

    std::uint64_t next() {
        auto value = (state += 0x9e3779b97f4a7c15ULL);
        value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9ULL;
        value = (value ^ (value >> 27)) * 0x94d049bb133111ebULL;
        return value ^ (value >> 31);
    }
};

void write_input(const fs::path& path, const std::uint32_t* splits, std::size_t split_count,
                 std::uint64_t seed) {
    const auto fields = schema();
    BatchWriter writer(path, fields);
    writer.append(ColumnBatch(fields.size(), 0, 0));
    Generator random{seed};
    std::size_t batch = 0;
    for (RowOrdinal first = 0; first < fixture_rows; ++batch) {
        const auto split = splits[batch % split_count];
        const auto count = static_cast<std::uint32_t>(
            std::min<std::uint64_t>(fixture_rows - first, split));
        ColumnBatch rows(fields.size(), count, first);
        for (std::size_t row = 0; row < count; ++row) {
            const auto ordinal = rows.ordinal(row);
            const auto first_random = random.next();
            // Null partitions sort first; null and extreme keys exercise NULL order,
            // peer formation and the exact-wide SUM path.
            rows.column(0).put(row, ordinal % 7 == 0
                                        ? Cell{}
                                        : Cell(static_cast<std::int64_t>(first_random % 5)));
            rows.column(1).put(row, ordinal % 11 == 0
                                        ? Cell{}
                                        : Cell(static_cast<std::int64_t>(first_random % 2000)));
            for (std::size_t column = 0; column < fixture_payload_columns; ++column) {
                const auto value = random.next();
                if (ordinal % 13 == column) {
                    continue;
                }
                auto amount = static_cast<std::int64_t>(value % 100000) - 50000;
                if ((value >> 20) % 37 == 0) {
                    amount = std::numeric_limits<std::int64_t>::max();
                }
                rows.column(2 + column).put(row, amount);
            }
        }
        writer.append(rows);
        first += count;
        if (batch % 5 == 4) {
            writer.append(ColumnBatch(fields.size(), 0, first));
        }
    }
    writer.finish();
}

struct Outcome {
    std::uint64_t rows = 0;
    Digest digest{};
    Metrics metrics{};
    SortPlan plan{};
    Phase before_phase = Phase::preparing;
};

Outcome run_plan(const fs::path& input, const fs::path& job, const WindowSpec& window_spec,
                 std::uint32_t page_rows) {
    RunOptions options;
    options.page_rows = page_rows;
    options.memory_bytes = fixture_budget;
    const auto report = run_or_resume(input, job, window_spec, options);
    const auto exported = export_committed(job, fs::path(job).concat(".csv"), options, true);
    Outcome outcome;
    outcome.rows = exported.rows;
    outcome.digest = exported.result_digest;
    outcome.metrics = report.metrics;
    outcome.plan = report.plan;
    return outcome;
}

// Independent reference: the default 32 MiB budget keeps the whole input resident, so
// the result does not depend on the narrow-run plan under test.
Outcome run_resident(const fs::path& input, const fs::path& job, const WindowSpec& window_spec,
                     std::uint32_t page_rows) {
    RunOptions options;
    options.page_rows = page_rows;
    options.memory_bytes = default_memory_bytes;
    const auto report = run_or_resume(input, job, window_spec, options);
    const auto exported = export_committed(job, fs::path(job).concat(".csv"), options, true);
    Outcome outcome;
    outcome.rows = exported.rows;
    outcome.digest = exported.result_digest;
    outcome.metrics = report.metrics;
    outcome.plan = report.plan;
    return outcome;
}

Outcome resume_plan(const fs::path& input, const fs::path& job, const WindowSpec& window_spec,
                    std::uint32_t page_rows, Event cut) {
    RunOptions options;
    options.page_rows = page_rows;
    options.memory_bytes = fixture_budget;
    Hooks hooks;
    hooks.event = [cut](const EventInfo& info) {
        if (info.event == cut) {
            throw OrderStopped{};
        }
    };
    options.hooks = &hooks;
    bool stopped = false;
    try {
        run_or_resume(input, job, window_spec, options);
    } catch (const OrderStopped&) {
        stopped = true;
    }
    if (!stopped) {
        throw std::runtime_error("fixture resume run did not stop at the requested cut");
    }
    Outcome outcome;
    // Reopening verifies whatever state published before the cut; a cut before ORDERED
    // leaves a PREPARING job that is rebuilt from the same immutable input.
    const auto before = inspect_job(job, options, true);
    options.hooks = nullptr;
    run_or_resume(input, job, window_spec, options, true);
    const auto exported = export_committed(job, fs::path(job).concat(".csv"), options, true);
    outcome.rows = exported.rows;
    outcome.digest = exported.result_digest;
    outcome.metrics = exported.metrics;
    outcome.before_phase = before.manifest.phase;
    return outcome;
}

// Maps each original row ordinal to its projected payload values, as read back from the
// committed result. The result's row ordinal receipt names the original input row, and
// the projection columns after the eight receipts carry that row's payload, so two plans
// of the same input must agree here for every ordinal.
std::map<std::uint64_t, std::vector<std::optional<Wide>>> payload_by_ordinal(
    const fs::path& job, const RunOptions& options, std::size_t projected) {
    std::map<std::uint64_t, std::vector<std::optional<Wide>>> by_ordinal;
    const auto manifest = visit_committed(job, options, [&](const ResultBatchView& batch) {
        const auto ordinals = batch.column<std::uint64_t>(2);
        for (std::size_t row = 0; row < batch.rows(); ++row) {
            const auto ordinal = ordinals.value(row).value();
            std::vector<std::optional<Wide>> cells;
            cells.reserve(projected);
            for (std::size_t column = 0; column < projected; ++column) {
                cells.push_back(batch.value(8 + column, row));
            }
            if (!by_ordinal.emplace(ordinal, std::move(cells)).second) {
                throw std::runtime_error("duplicate original row ordinal in the result");
            }
        }
    });
    if (by_ordinal.size() != manifest.committed_rows) {
        throw std::runtime_error("payload recovery missed original row ordinals");
    }
    return by_ordinal;
}

} // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: wk_sort_budget NEW_DIRECTORY\n";
        return 2;
    }
    try {
        const fs::path root(argv[1]);
        if (!fs::create_directory(root)) {
            throw std::invalid_argument("fixture directory already exists");
        }
        const auto window_spec = spec();

        // Two physically different divisions of the identical rows.
        constexpr std::uint32_t first_split[] = {9, 17, 31, 6, 67, 29, 13};
        constexpr std::uint32_t second_split[] = {1, 256, 7, 64, 3};
        const auto first_input = root / "input-a.wkcb";
        const auto second_input = root / "input-b.wkcb";
        write_input(first_input, first_split, std::size(first_split), 0xdeadbeef);
        write_input(second_input, second_split, std::size(second_split), 0xdeadbeef);

        const auto reference = run_resident(first_input, root / "reference", window_spec, 97);
        if (reference.rows != fixture_rows) {
            throw std::runtime_error("reference plan row count");
        }

        const auto narrow = run_plan(first_input, root / "narrow", window_spec, fixture_page_rows);
        if (narrow.rows != fixture_rows || narrow.digest != reference.digest) {
            throw std::runtime_error("narrow plan result differs from the reference plan");
        }
        if (narrow.metrics.merge_rounds < 2) {
            throw std::runtime_error("fixture did not force at least two merge rounds");
        }
        if (narrow.metrics.peak_memory_bytes > fixture_budget) {
            throw std::runtime_error("narrow plan exceeded the fixture memory limit");
        }

        // The baseline comparison: the pre-narrow wide run rewrote the payload in every
        // merge pass. Here the merge output carries only ordinal plus the two sort keys,
        // so its staging bytes must be under half of the wide-run merge staging estimate.
        const auto wide_rows = fixture_rows;
        const auto wide_row_bytes = 8 * (1 + 2 + fixture_payload_columns) +
                                    2 * ((1 + fixture_payload_columns + 7) / 8);
        const auto merge_rounds = narrow.metrics.merge_rounds;
        const auto wide_merge_bytes =
            static_cast<std::uint64_t>(wide_row_bytes) * wide_rows * merge_rounds;
        if (narrow.metrics.merge_run_bytes * 2 >= wide_merge_bytes) {
            throw std::runtime_error("merge staging bytes were not reduced by at least half");
        }

        // A different batch split, the same rows, must produce the same payload and CSV.
        const auto split_outcome = run_plan(second_input, root / "split", window_spec,
                                            fixture_page_rows);
        if (split_outcome.rows != fixture_rows || split_outcome.digest != reference.digest) {
            throw std::runtime_error("alternate batch split changed the result");
        }

        // Stopping before ORDERED and reopening must rebuild to the same payloads.
        const auto before_order = resume_plan(first_input, root / "before-order", window_spec,
                                              fixture_page_rows, Event::initial_run_synced);
        if (before_order.before_phase != Phase::preparing || before_order.rows != fixture_rows ||
            before_order.digest != reference.digest) {
            throw std::runtime_error("reopen before ORDERED changed the result");
        }

        // Stopping just after ORDERED and reopening must also return the same payloads.
        // `output_synced` fires while the first partition is staged, after ORDERED
        // published, so the reopened job is in the ORDERED phase.
        const auto after_order = resume_plan(first_input, root / "after-order", window_spec,
                                             fixture_page_rows, Event::output_synced);
        if (after_order.before_phase != Phase::ordered || after_order.rows != fixture_rows ||
            after_order.digest != reference.digest) {
            throw std::runtime_error("resume after ORDERED changed the result");
        }

        // Independent per-ordinal check: read each plan's result back and confirm the
        // projected payload attached to every original row ordinal is identical. This is
        // the byte-for-byte payload recovery guarantee, not just an aggregate CSV match.
        RunOptions narrow_options;
        narrow_options.page_rows = fixture_page_rows;
        narrow_options.memory_bytes = fixture_budget;
        const auto narrow_payloads = payload_by_ordinal(root / "narrow", narrow_options,
                                                        fixture_payload_columns);
        for (const auto& job_name : {"split", "before-order", "after-order"}) {
            const auto rows = payload_by_ordinal(root / job_name, narrow_options,
                                                 fixture_payload_columns);
            if (rows != narrow_payloads) {
                throw std::runtime_error(std::string("payload by original row ordinal differs: ") +
                                         job_name);
            }
        }

        std::cout << "{\"rows\":" << narrow.rows
                  << ",\"merge_rounds\":" << narrow.metrics.merge_rounds
                  << ",\"merge_rows\":" << narrow.metrics.merge_rows
                  << ",\"initial_run_bytes\":" << narrow.metrics.initial_run_bytes
                  << ",\"merge_run_bytes\":" << narrow.metrics.merge_run_bytes
                  << ",\"wide_merge_bytes_estimate\":" << wide_merge_bytes
                  << ",\"peak_memory_bytes\":" << narrow.metrics.peak_memory_bytes
                  << ",\"memory_limit\":" << fixture_budget
                  << ",\"result_sha256\":\"" << hex(narrow.digest)
                  << "\",\"split_sha256\":\"" << hex(split_outcome.digest)
                  << "\",\"before_order_sha256\":\"" << hex(before_order.digest)
                  << "\",\"after_order_sha256\":\"" << hex(after_order.digest) << "\"}\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "wk_sort_budget: " << error.what() << '\n';
        return 1;
    }
}
