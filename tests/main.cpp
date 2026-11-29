#include "execute/engine.hpp"

#include <algorithm>
#include <array>
#include <fstream>
#include <iostream>
#include <random>
#include <sys/wait.h>
#include <unistd.h>

namespace {
using namespace wk;

void check(bool condition, std::string_view what) {
    if (!condition) {
        throw std::runtime_error(std::string(what));
    }
}

template<class Error>
void rejects(const std::function<void()>& action, std::string_view part) {
    try {
        action();
    } catch (const Error& error) {
        check(std::string_view(error.what()).find(part) != std::string_view::npos, error.what());
        return;
    }
    throw std::runtime_error("expected exception containing " + std::string(part));
}

class TestDirectory {
public:
    TestDirectory() {
        auto pattern = (fs::temp_directory_path() / "windowkiln-XXXXXX").string();
        auto result = ::mkdtemp(pattern.data());
        if (!result) {
            throw std::runtime_error("mkdtemp failed");
        }
        path = result;
    }

    ~TestDirectory() {
        std::error_code ignored;
        fs::remove_all(path, ignored);
    }

    fs::path path;
};

struct InputRow {
    Cell p;
    Cell k;
    Cell a;
    Cell b;
};

Schema schema() {
    // Keys occupy different physical slots from their canonical projected positions.
    return {{"amount"}, {"k"}, {"unused", ColumnType::int64, false}, {"p"}, {"weight"}};
}

WindowSpec window() {
    return parse_spec(
        "partition=p\norder=k\nframe=rows,preceding:2,following:1\nproject=weight,amount\n"
        "functions=rank:r,count_all:n,sum:amount:s,count:amount:c,row_number:rn,"
        "dense_rank:d,sum:weight:t,count:weight:w\n");
}

WindowSpec average_window() {
    return parse_spec(
        "partition=p\norder=k\nframe=rows,preceding:2,following:1\nproject=weight,amount\n"
        "functions=avg:amount:0:a0,avg:amount:2:a2,avg:weight:6:aw,sum:amount:s,"
        "count:amount:c,count_all:n\n");
}

std::vector<InputRow> dataset(std::size_t count) {
    std::mt19937_64 random(88);
    constexpr auto min = std::numeric_limits<std::int64_t>::min();
    constexpr auto max = std::numeric_limits<std::int64_t>::max();
    std::vector<InputRow> result;
    for (std::size_t i = 0; i < count; ++i) {
        Cell p;
        if (i % 6) {
            p = static_cast<std::int64_t>(i % 4);
        }
        Cell k;
        if (i % 13) {
            k = (i % 3 == 0 ? 7 : static_cast<std::int64_t>(random() % 17) - 8);
        }
        if (i % 19 == 0) {
            k = min;
        } else if (i % 17 == 0) {
            k = max;
        }
        Cell a;
        if (p != Cell(2) && i % 5 != 0) {
            a = i % 3 == 0 ? min : max;
        }
        Cell b;
        if (i % 7) {
            b = static_cast<std::int64_t>(random() % 71) - 37;
        }
        result.push_back({p, k, a, b});
    }
    return result;
}

void write_input(const fs::path& path, std::span<const InputRow> rows,
                 std::span<const std::size_t> pieces) {
    BatchWriter writer(path, schema());
    writer.append(ColumnBatch(5, 0, 0));
    for (std::size_t first = 0, split = 0; first < rows.size(); ++split) {
        const auto count = std::min(rows.size() - first, pieces[split % pieces.size()]);
        ColumnBatch batch(5, count, first);
        for (std::size_t row = 0; row < count; ++row) {
            const auto& value = rows[first + row];
            batch.column(0).put(row, value.a);
            batch.column(1).put(row, value.k);
            batch.column(2).put(row, 400);
            batch.column(3).put(row, value.p);
            batch.column(4).put(row, value.b);
        }
        writer.append(batch);
        first += count;
        if (split % 3 == 1) {
            writer.append(ColumnBatch(5, 0, first));
        }
    }
    writer.finish();
}

RunOptions plan(std::uint32_t page_rows, WindowSpec spec, bool tight) {
    RunOptions options;
    options.page_rows = page_rows;
    options.fan_in = 2;
    if (tight) {
        options.memory_bytes =
            plan_sort(bind_window(schema(), std::move(spec)), page_rows, options.memory_bytes, 2)
                .minimum_bytes;
    }
    return options;
}

int key_cmp(Cell left, Cell right, const WindowSpec& spec) {
    if (left == right) {
        return 0;
    }
    if (!left || !right) {
        return left.has_value() == (spec.nulls == NullOrder::first) ? 1 : -1;
    }
    return ((*left < *right) == (spec.direction == Direction::ascending)) ? -1 : 1;
}

Wide test_delta(FrameBound bound) {
    if (bound.kind == BoundKind::preceding) {
        return Wide{0} - bound.offset;
    }
    if (bound.kind == BoundKind::following) {
        return bound.offset;
    }
    return 0;
}

int compare_bound(const InputRow& current, const InputRow& candidate, std::size_t row,
                  std::size_t test, FrameBound endpoint, const WindowSpec& spec) {
    if (endpoint.kind == BoundKind::unbounded_preceding) {
        return 1;
    }
    if (endpoint.kind == BoundKind::unbounded_following) {
        return -1;
    }
    Wide distance;
    if (spec.frame.unit == FrameUnit::rows) {
        distance = static_cast<Wide>(test) - row;
    } else if (current.k && candidate.k) {
        distance = static_cast<Wide>(*candidate.k) - *current.k;
        if (spec.direction == Direction::descending) {
            distance = 0 - distance;
        }
    } else {
        return key_cmp(candidate.k, current.k, spec);
    }
    const auto target = test_delta(endpoint);
    return distance == target ? 0 : (distance < target ? -1 : 1);
}

using Expected = std::array<std::optional<Wide>, 18>;

std::vector<Expected> oracle(const std::vector<InputRow>& data, const WindowSpec& spec) {
    std::vector<std::size_t> order(data.size());
    for (std::size_t index = 0; index < order.size(); ++index) {
        order[index] = index;
    }
    std::stable_sort(order.begin(), order.end(), [&](std::size_t a, std::size_t b) {
        const auto& left = data[a];
        const auto& right = data[b];
        return left.p == right.p ? key_cmp(left.k, right.k, spec) < 0 : left.p < right.p;
    });

    std::vector<Expected> output;
    for (std::size_t start = 0, partition = 0; start < order.size(); ++partition) {
        std::size_t end = start + 1;
        while (end < order.size() && data[order[start]].p == data[order[end]].p) {
            ++end;
        }
        for (auto at = start; at < end; ++at) {
            const auto row = at - start;
            const auto& current = data[order[at]];
            std::size_t lo = 0;
            std::size_t hi = 0;
            std::size_t peer_before = 0;
            std::size_t equal = 0;
            std::size_t groups_before = 0;
            std::optional<Cell> last_group;
            std::uint64_t physical = 0;
            std::uint64_t present_a = 0;
            std::uint64_t present_b = 0;
            Wide total_a = 0;
            Wide total_b = 0;
            for (auto other = start; other < end; ++other) {
                const auto& candidate = data[order[other]];
                const auto lower = compare_bound(current, candidate, row, other - start,
                                                  spec.frame.start, spec);
                const auto upper = compare_bound(current, candidate, row, other - start,
                                                  spec.frame.end, spec);
                lo += lower < 0;
                hi += upper <= 0;
                auto position = key_cmp(candidate.k, current.k, spec);
                peer_before += position < 0;
                equal += position == 0;
                if (position < 0 && (!last_group || candidate.k != *last_group)) {
                    ++groups_before;
                    last_group.emplace(candidate.k);
                }
                if (lower >= 0 && upper <= 0) {
                    ++physical;
                    if (candidate.a) {
                        total_a += *candidate.a;
                        ++present_a;
                    }
                    if (candidate.b) {
                        total_b += *candidate.b;
                        ++present_b;
                    }
                }
            }
            output.push_back({current.p, current.k, order[at], partition, lo, hi, peer_before,
                              peer_before + equal, current.b, current.a, peer_before + 1, physical,
                              present_a ? std::optional<Wide>(total_a) : std::nullopt, present_a,
                              row + 1, groups_before + 1,
                              present_b ? std::optional<Wide>(total_b) : std::nullopt, present_b});
        }
        start = end;
    }
    return output;
}

void verify_oracle(const fs::path& job, const RunOptions& options,
                   const std::vector<Expected>& expected) {
    std::size_t index = 0;
    const auto m = visit_committed(job, options, [&](const ResultBatchView& batch) {
        check(batch.columns() == Expected{}.size(), "typed output vector width");
        for (std::size_t slot = 0; slot < batch.rows(); ++slot, ++index) {
            const auto& row = expected.at(index);
            for (std::size_t col = 0; col < row.size(); ++col) {
                check(batch.value(col, slot) == row[col], "oracle mismatch at row " +
                      std::to_string(index) + " field " + std::to_string(col));
            }
            check(batch.column<std::uint64_t>(2).value(slot) == row[2] &&
                  batch.column<Wide>(12).value(slot) == row[12] &&
                  batch.column<std::int64_t>(9).value(slot) == row[9], "typed vector access");
        }
    });
    check(index == expected.size() && m.committed_rows == expected.size(), "oracle row count");
}

void column_and_binding() {
    TestDirectory temp;
    auto data = dataset(38);
    constexpr std::size_t pieces[] = {21, 2, 9};
    auto input = temp.path / "input";
    write_input(input, data, pieces);
    const auto info = BatchReader(input).describe();
    check(info.rows == data.size() && info.empty_batches == 2 && info.batches == 6,
          "schema/batch descriptors");
    BatchReader reader(input);
    check(reader.next()->rows == 0, "leading empty batch");
    const auto real = *reader.next();
    const std::uint16_t input_slots[]{0, 3};
    const auto sliced = reader.project(real, 7, 11, input_slots, std::pmr::get_default_resource());
    const auto nested = sliced.column(0).view().slice(2, 5).slice(1, 4);
    for (std::size_t i = 0; i < nested.size(); ++i) {
        check(nested.value(i) == data[10 + i].a, "non-aligned bitmap slice");
    }
    check(sliced.ordinal(0) == 7 && sliced.ordinal(10) == 17, "projected global ordinals");

    auto bound = bind_window(info.schema, window());
    check(bound.partition_physical == 3 && bound.order_physical == 1 &&
          bound.scan_slots == std::vector<std::uint16_t>{3, 1, 4, 0}, "bound physical projection");
    check(bound.output_schema[12].type == ColumnType::int128 && bound.output_schema[12].nullable,
          "typed nullable SUM");
    auto serialized = encode_bound_spec(bound);
    auto explicit_policy = serialized + "nulls=last\n";
    check(decode_bound_spec(explicit_policy).digest == bound.digest, "normalized default NULL policy");
    auto changed = bound.spec;
    changed.nulls = NullOrder::first;
    check(bind_window(info.schema, changed).digest != bound.digest, "different NULL identity");
    changed.frame.start = {BoundKind::following, 5};
    rejects<std::invalid_argument>([&] { bind_window(info.schema, changed); }, "reversed");
    rejects<std::invalid_argument>([] { parse_spec("partition=p\npartition=q\n"); }, "duplicate key");

    auto invalid = temp.path / "damaged";
    fs::copy_file(input, invalid);
    File damaged(invalid, File::Mode::update);
    std::array<Byte, 1> byte{Byte{0x19}};
    damaged.write_exact(48 + 72 * 5 + 32 + 32, byte);
    rejects<FormatError>([&] { BatchReader(invalid).describe(); }, "CRC32");
}

void all_frame_semantics() {
    TestDirectory temp;
    const auto data = dataset(781);
    constexpr std::size_t first_split[] = {11, 61, 3, 171};
    constexpr std::size_t second_split[] = {18, 21, 53};
    const auto input = temp.path / "input";
    const auto split = temp.path / "split";
    write_input(input, data, first_split);
    write_input(split, data, second_split);
    const auto extreme = std::numeric_limits<std::uint64_t>::max();
    const FrameSpec frames[] = {
        {FrameUnit::rows, {BoundKind::preceding, 2}, {BoundKind::following, 4}},
        {FrameUnit::rows, {BoundKind::preceding, extreme}, {BoundKind::preceding, extreme - 1}},
        {FrameUnit::rows, {BoundKind::following, extreme}, {BoundKind::following, extreme}},
        {FrameUnit::rows, {BoundKind::unbounded_preceding}, {BoundKind::unbounded_following}},
        {FrameUnit::range, {BoundKind::current}, {BoundKind::current}},
        {FrameUnit::range, {BoundKind::preceding, 2}, {BoundKind::following, 8}},
        {FrameUnit::range, {BoundKind::unbounded_preceding}, {BoundKind::preceding, 1}},
        {FrameUnit::range, {BoundKind::following, extreme}, {BoundKind::unbounded_following}},
        {FrameUnit::range, {BoundKind::preceding, extreme}, {BoundKind::following, extreme}},
        {FrameUnit::range, {BoundKind::following, 3}, {BoundKind::following, 4}},
        {FrameUnit::range, {BoundKind::preceding, 4}, {BoundKind::preceding, 3}}
    };
    for (const auto direction : {Direction::ascending, Direction::descending}) {
        for (std::size_t variant = 0; variant < std::size(frames); ++variant) {
            auto spec = window();
            spec.direction = direction;
            spec.nulls = variant % 2 == 0 ? NullOrder::first : NullOrder::last;
            spec.frame = frames[variant];
            const auto id = std::to_string(variant) + (direction == Direction::ascending ? "a" : "d");
            const auto direct = temp.path / (id + "-direct");
            const auto spill = temp.path / (id + "-spill");
            const auto big = plan(47, spec, false);
            const auto tight = plan(7, spec, true);
            auto reference = run_or_resume(input, direct, spec, big);
            auto external = run_or_resume(split, spill, spec, tight);
            check(reference.manifest.initial_runs == 0 && reference.manifest.merge_rounds == 0 &&
                  reference.manifest.in_memory_rows == data.size() &&
                  external.manifest.merge_rounds >= 2 &&
                  external.metrics.peak_memory_bytes <= tight.memory_bytes, "plan mode or peak memory");
            auto expected = oracle(data, spec);
            verify_oracle(direct, big, expected);
            verify_oracle(spill, tight, expected);
            const auto a = export_committed(direct, temp.path / (id + "-a.csv"), big, true);
            const auto b = export_committed(spill, temp.path / (id + "-b.csv"), tight, true);
            check(a.result_digest == b.result_digest, "CSV changes with pages, batches or memory");
        }
    }
}

void strong_failure_before_job() {
    TestDirectory temp;
    const auto data = dataset(13);
    constexpr std::size_t pieces[] = {9};
    const auto input = temp.path / "input";
    write_input(input, data, pieces);
    auto options = plan(9, window(), true);
    --options.memory_bytes;
    const auto job = temp.path / "budget";
    rejects<BudgetError>([&] { run_or_resume(input, job, window(), options); }, "needs at least");
    check(!fs::exists(job), "budget failure touched the job directory");
    auto spec = window();
    spec.order = "unknown";
    rejects<std::invalid_argument>([&] { run_or_resume(input, job, spec); }, "does not exist");
    check(!fs::exists(job), "bind failure touched the job directory");
}

void wait_child(pid_t child) {
    if (child < 0) {
        throw std::runtime_error("fork failed");
    }
    int status = 0;
    if (::waitpid(child, &status, 0) != child || !WIFEXITED(status) || WEXITSTATUS(status) != 86) {
        throw std::runtime_error("fault child did not exit at the requested cut");
    }
}

void fault_child(const fs::path& input, const fs::path& job, const WindowSpec& spec,
                 RunOptions options, Event cut, std::uint64_t ordinal, bool resume = false) {
    const auto child = ::fork();
    if (child == 0) {
        Hooks hooks;
        hooks.event = [&](const EventInfo& info) {
            if (info.event == cut && info.ordinal == ordinal) {
                ::_exit(86);
            }
        };
        options.hooks = &hooks;
        try {
            run_or_resume(input, job, spec, options, resume);
        } catch (...) {
            ::_exit(91);
        }
        ::_exit(92);
    }
    wait_child(child);
}

void recovery_cuts() {
    TestDirectory temp;
    constexpr std::size_t pieces[] = {13, 23, 151};
    auto data = dataset(803);
    const auto input = temp.path / "input";
    write_input(input, data, pieces);
    auto spec = window();
    auto options = plan(7, spec, true);
    const auto job = temp.path / "job";

    fault_child(input, job, spec, options, Event::initial_run_synced, 0);
    auto state = inspect_job(job, options, true).manifest;
    check(state.phase == Phase::preparing && state.generation == 0 &&
          state.committed == 0, "unpublished order exposed as committed");
    check(fs::exists(sort_directory(job) / "0-0.wkr"), "durable pre-publication run is absent");
    auto run = inspect_run(job, sort_directory(job) / "0-0.wkr", options);
    check(run.run.generation == 0 && run.run.rows > 0 && run.pages.files == 1 &&
          run.pages.pages > 1 && run.pages.indexed_rows == run.run.rows,
          "archived run inspection did not traverse the native index");
    auto altered = data;
    altered[12].b = 55;
    const auto wrong = temp.path / "wrong";
    write_input(wrong, altered, pieces);
    check(fs::file_size(wrong) == fs::file_size(input), "wrong input control must have same length");
    rejects<FormatError>([&] { run_or_resume(wrong, job, spec, options, true); }, "input content");
    check(fs::exists(sort_directory(job) / "0-0.wkr"), "wrong input changed retry state");

    fault_child(input, job, spec, options, Event::output_synced, 1, true);
    state = inspect_job(job, options, true).manifest;
    check(state.phase == Phase::ordered && state.generation == 2 && state.committed == 1 &&
          state.merge_rounds >= 2, "pre-replace committed cut");
    check(fs::exists(staged_result_path(job, 1, 3)), "pre-replace staged output is absent");
    const auto prefix = export_committed(job, temp.path / "prefix", options);
    check(prefix.rows == state.committed_rows && prefix.rows < data.size(), "export leaked staged rows");
    rejects<FormatError>(
        [&] { export_committed(job, temp.path / "incomplete", options, true); }, "pending suffix");
    auto changed = spec;
    changed.nulls = NullOrder::first;
    rejects<FormatError>([&] { run_or_resume(input, job, changed, options, true); }, "specification");

    fault_child(input, job, spec, options, Event::prefix_synced, 1, true);
    const auto journal_pending = inspect_job(job, options, true).manifest;
    check(journal_pending.generation == 2 && journal_pending.committed == 1 &&
          journal_pending.prefix_digest == state.prefix_digest &&
          fs::exists(result_path(job, 1, 3)), "unreferenced journal suffix became visible");
    fault_child(input, job, spec, options, Event::manifest_synced, 1, true);
    const auto after = inspect_job(job, options, true).manifest;
    check(after.generation == 3 && after.committed == 2 &&
          after.committed_rows > prefix.rows, "post-replace committed cut");

    Hooks reader;
    unsigned hit = 0;
    reader.read = [&](const ReadRequest& request) {
        if (request.path == ordered_path(job) && request.offset > paged_header_bytes &&
            request.bytes > 20 && hit < 2) {
            ++hit;
            return hit == 1 ? ReadDirective{17, false} : ReadDirective{0, true};
        }
        return ReadDirective{};
    };
    options.hooks = &reader;
    auto inspected = inspect_job(job, options, true);
    check(hit == 2 && inspected.metrics.read_retries >= 2, "short read and EINTR not retried");
    options.hooks = nullptr;
    auto resumed = run_or_resume(input, job, spec, options, true);
    check(resumed.resumed_at == 2 && resumed.manifest.phase == Phase::complete &&
          resumed.metrics.initial_runs == 0, "resume did not start at the first uncommitted partition");
    verify_oracle(job, options, oracle(data, spec));
    auto finished = run_or_resume(input, job, spec, options, true);
    check(finished.manifest.generation == resumed.manifest.generation &&
          finished.manifest.prefix_digest == resumed.manifest.prefix_digest, "complete resume advanced");
}

void flip_byte(const fs::path& path, std::uint64_t offset) {
    File file(path, File::Mode::update);
    std::array<Byte, 1> byte{};
    file.read_exact(offset, byte);
    byte[0] ^= Byte{1};
    file.write_exact(offset, byte);
    file.sync();
}

void checksum_and_empty() {
    TestDirectory temp;
    const auto data = dataset(809);
    constexpr std::size_t pieces[] = {29, 153};
    const auto input = temp.path / "input";
    write_input(input, data, pieces);
    auto spec = window();
    auto options = plan(7, spec, true);
    Hooks hooks;
    bool corrupted = false;
    hooks.event = [&](const EventInfo& info) {
        if (info.event == Event::order_files_synced) {
            check(info.ordinal >= 2, "expected multiple two-way merge rounds");
            flip_byte(info.path, paged_header_bytes + 19);
            corrupted = true;
        }
    };
    options.hooks = &hooks;
    const auto job = temp.path / "job";
    rejects<FormatError>([&] { run_or_resume(input, job, spec, options); }, "CRC32");
    check(corrupted && inspect_job(job, options, true).manifest.phase == Phase::preparing,
          "corrupt ordered page became reachable");
    options.hooks = nullptr;
    auto result = run_or_resume(input, job, spec, options, true);
    check(result.manifest.input_rows == data.size(), "rebuild after corrupt unreferenced order");
    auto first = result_path(job, 0, 2);
    flip_byte(first, paged_header_bytes + 26);
    rejects<FormatError>([&] { inspect_job(job, options, true); }, "CRC32");
    rejects<FormatError>([&] { export_committed(job, temp.path / "damaged", options); }, "CRC32");
    check(!fs::exists(temp.path / "damaged"), "failed export published a partial CSV");
    const auto order_file = ordered_path(job);
    File truncated(order_file, File::Mode::update);
    truncated.truncate(truncated.size() - 7);
    rejects<FormatError>([&] { inspect_job(job, options, true); }, "index extent");

    const auto empty_input = temp.path / "empty-input";
    const auto empty_job = temp.path / "empty-job";
    write_input(empty_input, {}, pieces);
    run_or_resume(empty_input, empty_job, spec, options);
    auto output = export_committed(empty_job, temp.path / "empty.csv", options, true);
    check(output.rows == 0 && output.bytes > 0 && output.manifest.generation == 1 &&
          output.manifest.partitions == 0 && output.manifest.phase == Phase::complete,
          "zero-row jobs publish a typed header and complete empty directory");
    verify_oracle(empty_job, options, {});
}

// Independent half-even average over the same ordered frames used by oracle().
std::optional<Wide> oracle_average(Wide sum, std::uint64_t present, unsigned decimals) {
    return average_scaled(sum, present, decimals);
}

void average_semantics() {
    TestDirectory temp;
    // Binding and grammar checks, including the decimals range 0..6.
    auto bound = bind_window(schema(), average_window());
    const auto avg_index = [&](std::string_view alias) {
        for (std::size_t i = 0; i < bound.output_schema.size(); ++i) {
            if (bound.output_schema[i].name == alias) {
                return i;
            }
        }
        throw std::runtime_error("missing average output column");
    };
    const auto a0 = avg_index("a0");
    const auto a2 = avg_index("a2");
    const auto aw = avg_index("aw");
    check(bound.output_schema[a0].type == ColumnType::int128 &&
              bound.output_schema[a0].nullable && bound.output_schema[a0].decimals == 0,
          "AVG is a nullable int128 fixed-point column");
    check(bound.output_schema[a2].decimals == 2 && bound.output_schema[aw].decimals == 6,
          "AVG carries its declared decimals as output metadata");
    check(bound.calls.size() == 6 && bound.calls[0].decimals == 0 &&
              bound.calls[1].decimals == 2 && bound.calls[2].decimals == 6,
          "bound calls retain the decimals parameter");
    auto encoded = encode_bound_spec(bound);
    check(decode_bound_spec(encoded).digest == bound.digest, "AVG spec canonical round trip");
    auto changed = average_window();
    changed.functions.front().decimals = 3;
    check(bind_window(schema(), changed).digest != bound.digest,
          "changing AVG decimals changes the specification identity");
    rejects<std::invalid_argument>(
        [] { parse_spec("partition=p\norder=k\nframe=rows,current,current\n"
                        "functions=avg:amount:7:x\n"); },
        "0 to 6");
    rejects<std::invalid_argument>(
        [] { parse_spec("partition=p\norder=k\nframe=rows,current,current\n"
                        "functions=avg:amount:x:y\n"); },
        "decimals");
    rejects<std::invalid_argument>(
        [] { parse_spec("partition=p\norder=k\nframe=rows,current,current\n"
                        "functions=avg:amount:2\n"); },
        "avg");

    // Pure integer rounding: null/all-null/empty frames, zero sums, half-even, extremes.
    using O = std::optional<Wide>;
    check(average_scaled(0, 0, 2) == std::nullopt, "empty or all-NULL frame returns NULL");
    check(average_scaled(0, 3, 2) == O(0), "zero-sum frame returns a valid zero");
    check(average_scaled(1, 2, 0) == O(0) && average_scaled(3, 2, 0) == O(2) &&
              average_scaled(5, 2, 0) == O(2) && average_scaled(7, 2, 0) == O(4),
          "positive exact halves round to even");
    check(average_scaled(-1, 2, 0) == O(0) && average_scaled(-3, 2, 0) == O(-2) &&
              average_scaled(-5, 2, 0) == O(-2) && average_scaled(-7, 2, 0) == O(-4),
          "negative exact halves round symmetrically to even");
    check(average_scaled(1, 8, 2) == O(12) && average_scaled(3, 8, 2) == O(38) &&
              average_scaled(-1, 8, 2) == O(-12) && average_scaled(-3, 8, 2) == O(-38),
          "scaled half-even keeps declared precision");
    constexpr auto mx = std::numeric_limits<std::int64_t>::max();
    constexpr auto mn = std::numeric_limits<std::int64_t>::min();
    check(average_scaled(mx, 1, 6) == O(static_cast<Wide>(mx) * 1000000) &&
              average_scaled(mn, 1, 6) == O(static_cast<Wide>(mn) * 1000000),
          "int64 extremes scale without overflow");
    check(decimal_fixed(0, 3) == "0.000" && decimal_fixed(5, 6) == "0.000005" &&
              decimal_fixed(-123456, 3) == "-123.456" && decimal_fixed(1000000, 6) == "1.000000",
          "fixed-point CSV spelling preserves every declared digit");

    // End to end through resident and spilled plans, validated against an oracle.
    const auto data = dataset(523);
    constexpr std::size_t pieces[] = {17, 5, 41};
    const auto input = temp.path / "input";
    write_input(input, data, pieces);
    const auto spec = average_window();
    const auto direct = temp.path / "direct";
    const auto spill = temp.path / "spill";
    const auto big = plan(53, spec, false);
    const auto tight = plan(7, spec, true);
    run_or_resume(input, direct, spec, big);
    run_or_resume(input, spill, spec, tight);

    // Build the ordered rows once, then recompute each frame's averages by hand.
    std::vector<std::size_t> order(data.size());
    for (std::size_t i = 0; i < order.size(); ++i) {
        order[i] = i;
    }
    std::stable_sort(order.begin(), order.end(), [&](std::size_t a, std::size_t b) {
        const auto& left = data[a];
        const auto& right = data[b];
        return left.p == right.p ? key_cmp(left.k, right.k, spec) < 0 : left.p < right.p;
    });
    struct AvgExpect {
        O amount0;
        O amount2;
        O weight6;
    };
    std::vector<AvgExpect> expected;
    for (std::size_t start = 0; start < order.size();) {
        std::size_t end = start + 1;
        while (end < order.size() && data[order[start]].p == data[order[end]].p) {
            ++end;
        }
        for (std::size_t at = start; at < end; ++at) {
            const auto row = at - start;
            Wide sum_a = 0;
            Wide sum_w = 0;
            std::uint64_t have_a = 0;
            std::uint64_t have_w = 0;
            // Frame is rows,preceding:2,following:1 (half-open, partition clamped).
            const auto lo = row >= 2 ? row - 2 : 0;
            const auto hi = std::min(row + 1, end - start - 1);
            for (std::size_t other = start + lo; other <= start + hi; ++other) {
                const auto& candidate = data[order[other]];
                if (candidate.a) {
                    sum_a += *candidate.a;
                    ++have_a;
                }
                if (candidate.b) {
                    sum_w += *candidate.b;
                    ++have_w;
                }
            }
            expected.push_back({oracle_average(sum_a, have_a, 0),
                                oracle_average(sum_a, have_a, 2),
                                oracle_average(sum_w, have_w, 6)});
        }
        start = end;
    }

    std::size_t rows_seen = 0;
    auto verify = [&](const ResultBatchView& batch) {
        for (std::size_t slot = 0; slot < batch.rows(); ++slot, ++rows_seen) {
            const auto& want = expected.at(rows_seen);
            check(batch.value(a0, slot) == want.amount0, "AVG d=0 oracle mismatch");
            check(batch.value(a2, slot) == want.amount2, "AVG d=2 oracle mismatch");
            check(batch.value(aw, slot) == want.weight6, "AVG d=6 oracle mismatch");
            if (auto value = batch.value(a2, slot)) {
                const auto text = decimal_fixed(*value, 2);
                check(text.find('.') != std::string::npos &&
                          text.size() - text.find('.') - 1 == 2,
                      "AVG vector value renders its declared two digits");
            }
        }
    };
    visit_committed(direct, big, verify);
    check(rows_seen == data.size(), "resident AVG row count");
    rows_seen = 0;
    visit_committed(spill, tight, verify);
    check(rows_seen == data.size(), "spilled AVG row count");
    const auto csv_a = export_committed(direct, temp.path / "a.csv", big, true);
    const auto csv_b = export_committed(spill, temp.path / "b.csv", tight, true);
    check(csv_a.result_digest == csv_b.result_digest,
          "AVG CSV identical across resident and spilled plans");

    // A job created with one decimals value rejects a resume with another.
    const auto partial = temp.path / "partial";
    run_or_resume(input, partial, spec, tight, false);
    rejects<FormatError>([&] { run_or_resume(input, partial, changed, tight, true); },
                         "specification or comparator differs");
}

} // namespace

int main() {
    const std::array tests{
        std::pair{"column_and_binding", &column_and_binding},
        std::pair{"average_semantics", &average_semantics},
        std::pair{"all_frame_semantics", &all_frame_semantics},
        std::pair{"strong_failure_before_job", &strong_failure_before_job},
        std::pair{"recovery_cuts", &recovery_cuts},
        std::pair{"checksum_and_empty", &checksum_and_empty}
    };
    unsigned fail = 0;
    for (const auto& [name, test] : tests) {
        try {
            test();
            std::cout << "PASS " << name << '\n';
        } catch (const std::exception& error) {
            ++fail;
            std::cerr << "FAIL " << name << ": " << error.what() << '\n';
        }
    }
    return fail != 0;
}
