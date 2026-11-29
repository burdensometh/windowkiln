# WindowKiln

WindowKiln is a C++20 columnar window operator for one immutable local input and one window specification. The engine binds physical columns, builds a stable total order for each partition, writes typed result vectors, and publishes one complete partition at a time. It serves embedded C++ callers and the `wk` command-line driver.

## Build and run

Use Linux with CMake 3.22+, a C++20 compiler that supports signed 128-bit integers, and OpenSSL 3 development headers.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
ctest --test-dir build --output-on-failure

mkdir -p var
build/wk_fixture var/input.wkcb
build/wk bind --input var/input.wkcb --spec config/demo.wks
build/wk run --input var/input.wkcb --spec config/demo.wks --job var/job
build/wk inspect --job var/job --verify --partitions
build/wk export --job var/job --output var/result.csv --require-complete
```

A job directory holds the durable ordering and result data. Keep the input available and immutable until the job is complete. `resume` takes the same three required arguments as `run` and matches the full input SHA-256 and normalized bound specification before reusing any published data. Memory and fan-in can be changed on a retry. The page row count is fixed when a job is created.

## Window specification

```ini
partition=p
order=k
direction=desc
nulls=last
frame=range,preceding:2,following:3
project=amount,weight
functions=sum:amount:total,count:amount:present,count_all:physical,row_number:rn,rank:rnk,dense_rank:dense
```

`partition`, `order`, `frame`, and `functions` are required. Direction defaults to `asc`, and NULL order defaults to `last`. Names are case-sensitive ASCII identifiers of up to 63 bytes. The input schema has 1–64 `int64` columns, each declared nullable or required. `project` selects up to 64 input columns for output. The specification supports at most 64 functions. Projection names, function aliases, and built-in receipt names must be distinct.

Partitions sort by key ascending, with a single NULL partition at the front. A partition sorts by its declared direction and NULL placement. Original 64-bit row ordinals break ties. Peer equality uses only the sort key, including two NULL keys. Empty input batches assign no ordinals.

- `ROWS` offsets are partition-relative. The engine computes both logical endpoints in a wide integer and intersects the resulting half-open interval with the partition. An interval entirely outside the partition is empty.
- `RANGE` uses the sort-direction-normalized signed 128-bit axis. Finite endpoints include matching threshold values and search the non-NULL run of keys. For a NULL anchor, finite endpoints select the corresponding edge of its NULL peer span. `current` selects the corresponding peer edge for all keys. Unbounded endpoints select the entire partition edge.
- The start and end spellings are `unbounded_preceding`, `preceding:N`, `current`, `following:N`, and `unbounded_following`. `N` is an unsigned 64-bit integer. Zero offsets normalize to `current`. Reversed bounds and unbounded directions on the wrong side fail during binding.
- `SUM` carries a signed 128-bit value and has NULL validity when its frame contains no valid inputs. `COUNT(value)` counts valid values. `COUNT(*)` counts physical members. Both return zero for an empty frame. `ROW_NUMBER`, `RANK`, and `DENSE_RANK` start at one and use the partition position or peer membership.

The receipt columns precede projections and functions. They are `partition_key`, `order_key`, `row_ordinal`, `partition_ordinal`, `frame_begin`, `frame_end`, `peer_begin`, and `peer_end`. Frame and peer receipts are partition-local half-open intervals. CSV writes NULL as an empty field and SUM in exact decimal. Its SHA-256 covers the header and all rows, so identical results have identical hashes across job plans and page sizes.

## Budget, state, and inspection

`--memory-bytes` defaults to 32 MiB. `--page-rows` accepts 1–4096 and defaults to 128. `--fan-in` accepts 2–32 and otherwise selects a width based on memory. `bind` reports the working sets, minimum memory for at least two merge inputs, and initial chunk and resident-sort capacities. `bind --batches` adds each input batch's ordinal and physical payload coordinates.

The operator's shared allocation account covers projected scan buffers, sort references, merge sources and heap, page vectors, catalog buffers, result buffers and fixed I/O workspace. The metrics describe the operator account. Process runtime, filesystem page cache, bounded schema metadata, and callers' own allocations are outside that account. A low budget fails before writing a run. Runs are bounded to at most 1,048,576 rows per initial chunk. When the complete input fits the resident plan, the sorted chunk goes directly to the ordered file. Other inputs use columnar runs and bounded merge groups. The largest partition may exceed memory.

A job initially publishes `PREPARING`. Once both ordered files are durable and verified, it publishes `ORDERED` at generation 1. Each completed partition adds exactly one generation and advances the visible prefix by one partition ordinal. The final partition switches the phase to `COMPLETE`. A zero-row job goes directly to `COMPLETE` at generation 1. An exclusive Linux advisory lock serializes writers. Readers pin one manifest generation and look up immutable files referenced by its prefix. Restarting before order publication rebuilds from the same input. Restarting after publication verifies the published order and result prefix and resumes at its first missing partition.

## Derived windows

A job whose ordered data is published can spawn an independent derived window that applies a new frame, projection and function set to the same sorted rows. A derivation accepts only the original input identity, the same total order and columns the source ordered data can supply. The partition column, order column, direction and NULL placement must match, so the comparator SHA-256 is identical; a different order, direction or an unprojected source column fails during binding before the target job directory exists.

```sh
build/wk derive --source var/job --spec config/other.wks --job var/derived
build/wk derive --resume --source var/job --spec config/other.wks --job var/derived
```

The derived job hard-links the source `rows.wko` and `partitions.wko` (copying byte-for-byte across devices) and records the source identity, digests, page capacity and physical scan-slot mapping in `link.wkl`. It never rescans the original input and creates no sort runs: its run, merge and comparison metrics stay at zero and its order phase time is zero. The derived manifest, normalized specification, prefix journal and result segments use the derived specification identity, so a derived result is byte-for-byte identical to an independent fresh `run` of the same specification, regardless of page size. Derivations can be chained; each link resolves back to the original ordered pages.

A derived job has its own commit prefixes, segment names and resume identity. Stopping, resuming, inspecting and exporting it only reads the source ordered files through the linkage identity and never takes the source job's writer lock or advances its generation. The source job remains independently inspectable and resumable.

`inspect --verify` validates the referenced pages, checksums, ordering and result receipts. `--partitions` lists the catalog, visible generations and segment hashes. `--pages` walks the published page indexes and emits page locations and CRCs. To verify an archived or unpublished WKR1 with the associated job's comparator and slot mapping, use `wk inspect --job DIR --run FILE [--pages]`. These extended forms emit newline-delimited JSON with a final summary. A prefix export includes precisely the committed rows. Use `--require-complete` to require the suffix, and write CSV outside the job directory.

The metrics include resident rows, run and merge counts, comparator calls, page and index reads, frame members visited, retries, I/O bytes, phase times, and memory and temporary-disk watermarks. Current and peak temporary bytes measure logical file lengths under the job directory. A live read-side disk count is an observation during the directory walk.

## Samples, recovery, and benchmarks

```sh
bash tools/demo.sh build var/demo
bash tools/verify-v1.sh build var/sample-reopen
build/wk_bench var/bench
```

The demo recreates the sample through the public batch writer and execution driver. It compares resident and spilled output, stops immediately after the first run is durable, and interrupts the second partition before and after publication. It checks generations and visible prefixes, resumes, and compares the final CSV byte for byte. Each injected process stop exits 86. CLI errors use 2 for invalid options or bindings, 3 for format or identity mismatches, 4 for budget failures, and 5 for other I/O or runtime errors.

The checked-in v1 sample has 641 rows, non-byte-aligned batches, empty batches, peers split across input batches, nullable keys, and a partition whose amount is entirely NULL. It contains a native WKR1, native ordered files, and a job with a native first result segment and three partitions pending. The verifier checks file hashes, uses the native run reader, reads the published prefix, and resumes a copy to completion. [V1 samples](samples/v1)

The benchmark uses fixed workloads for cross-page peers, a skewed partition, repeated wide RANGE scans, many runs under a small budget, and mostly sorted input with inversions. Each workload compares its CSV SHA-256 with an alternate plan. The recovery probe compares an advised-cold read with an immediate repeated read and records actual page residency for the job files. It also compares resumed output with uninterrupted output.

## C++ entry points

Link `windowkiln` and include `execute/engine.hpp`. Generate inputs with `BatchWriter`, bind with `prepare_window`, and execute or recover with `run_or_resume`. `visit_committed` supplies verified result pages and `ResultBatchView::column<T>` gives a typed nullable slice using `int64_t`, `uint64_t`, or `wk::Wide`. The view and its slices are borrowed for the callback. Ordered column windows are also borrowed for the duration of their callback.

```cpp
#include "execute/engine.hpp"

auto spec = wk::read_spec("config/demo.wks");
wk::RunOptions plan;
plan.page_rows = 7;
plan.memory_bytes = 15400;
plan.fan_in = 2;
auto result = wk::run_or_resume("var/input.wkcb", "var/job", spec, plan);
wk::visit_committed("var/job", plan, [](const wk::ResultBatchView& batch) {
    auto ids = batch.column<std::uint64_t>(2);
    for (std::size_t row = 0; row < ids.size(); ++row) {
        auto input_row = ids.value(row).value();
        // Use input_row to address the original row.
        (void)input_row;
    }
});
```

`derive_or_resume` creates an independent derived window from a job with published ordered data and then resumes it with the same call. It reuses the ordered pages without rescanning the input or creating sort runs, and its result is identical to `run_or_resume` over the same derived specification.

```cpp
wk::RunOptions derived_plan;
derived_plan.page_rows = 11;
auto derived = wk::derive_or_resume("var/job", "var/derived", other_spec, derived_plan, false);
auto resumed = wk::derive_or_resume("var/job", "var/derived", other_spec, derived_plan, true);
```

`Hooks` supplies deterministic I/O directives and durable-event callbacks for integration tests. See the format reference for the files that carry each part of a job's identity. [V1 format](docs/format-v1.md)
