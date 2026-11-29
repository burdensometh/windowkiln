#!/usr/bin/env bash
# End-to-end check for stable-id binding (WKCB2 + WKB2). It builds two physically different
# inputs over the same logical column ids: the second reorders and renames every column.
# Both jobs must resolve the same ids, publish identical data rows, and keep independent
# input identities so neither file can resume the other's job.
set -euo pipefail

if (( $# != 2 )); then
    printf 'usage: bash tools/verify-v2.sh BUILD_DIRECTORY NEW_WORK_DIRECTORY\n' >&2
    exit 2
fi
build=$(realpath "$1")
wk="$build/wk"
mkdir -- "$2"
work=$(realpath "$2")

cat > "$work/fixture.cpp" <<'CPP'
#include "batch/file.hpp"
#include <filesystem>
#include <iostream>

using namespace wk;

namespace {
Schema schema_a() {
    return {{"amount", ColumnType::int64, true, 100},
            {"k", ColumnType::int64, true, 200},
            {"unused", ColumnType::int64, false, 300},
            {"p", ColumnType::int64, true, 400},
            {"weight", ColumnType::int64, true, 500}};
}

Schema schema_b() {
    return {{"region", ColumnType::int64, true, 400},
            {"mass", ColumnType::int64, true, 100},
            {"load", ColumnType::int64, true, 500},
            {"seq", ColumnType::int64, true, 200},
            {"reserved", ColumnType::int64, false, 300}};
}

void write(const fs::path& path, const Schema& schema, bool flipped, std::size_t rows) {
    BatchWriter writer(path, schema);
    for (std::size_t first = 0; first < rows;) {
        const auto count = static_cast<std::uint32_t>(std::min<std::size_t>(rows - first, 37));
        ColumnBatch batch(5, count, first);
        for (std::uint32_t r = 0; r < count; ++r) {
            const auto ordinal = first + r;
            Cell p = ordinal % 7 == 0 ? Cell{} : Cell(static_cast<std::int64_t>(ordinal % 3));
            Cell k = ordinal % 11 == 0 ? Cell{} : Cell(static_cast<std::int64_t>(ordinal % 13) - 6);
            Cell amount = ordinal % 5 == 0 ? Cell{} : Cell(static_cast<std::int64_t>(ordinal * 2));
            Cell weight = ordinal % 6 == 0 ? Cell{} : Cell(static_cast<std::int64_t>(ordinal - 3));
            Cell unused = Cell(static_cast<std::int64_t>(700 + ordinal));
            if (!flipped) {
                batch.column(0).put(r, amount);
                batch.column(1).put(r, k);
                batch.column(2).put(r, unused);
                batch.column(3).put(r, p);
                batch.column(4).put(r, weight);
            } else {
                batch.column(0).put(r, p);
                batch.column(1).put(r, amount);
                batch.column(2).put(r, weight);
                batch.column(3).put(r, k);
                batch.column(4).put(r, unused);
            }
        }
        writer.append(batch);
        first += count;
    }
    writer.finish();
}
} // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        return 2;
    }
    const fs::path dir(argv[1]);
    write(dir / "layout-a.wkcb", schema_a(), false, 257);
    write(dir / "layout-b.wkcb", schema_b(), true, 257);
    return 0;
}
CPP

cat > "$work/window-id.wks" <<'WKS'
binding=id
partition=400
order=200
direction=asc
nulls=last
frame=range,preceding:2,following:3
project=500,100
functions=sum:100:total,count:100:present,count_all:physical,row_number:rn,rank:rnk,dense_rank:dense,sum:500:weight_total
WKS

g++ -std=c++20 -I"$(dirname -- "$0")/.." "$work/fixture.cpp" "$build/libwindowkiln.a" -lcrypto \
    -o "$work/v2fixture"
"$work/v2fixture" "$work"

tight=(--page-rows 7 --memory-bytes 20000 --fan-in 2)

"$wk" bind --input "$work/layout-a.wkcb" --spec "$work/window-id.wks" "${tight[@]}" > "$work/bind-a.json"
"$wk" bind --input "$work/layout-b.wkcb" --spec "$work/window-id.wks" "${tight[@]}" > "$work/bind-b.json"

extract() { python3 -c "import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])" "$1" "$2"; }
comparator_a=$(extract "$work/bind-a.json" comparator_sha256)
comparator_b=$(extract "$work/bind-b.json" comparator_sha256)
input_a=$(extract "$work/bind-a.json" input_sha256)
input_b=$(extract "$work/bind-b.json" input_sha256)
[[ "$comparator_a" == "$comparator_b" ]]
[[ "$input_a" != "$input_b" ]]
[[ "$(extract "$work/bind-a.json" binding)" == id ]]
[[ "$(extract "$work/bind-a.json" partition_physical)" == 3 ]]
[[ "$(extract "$work/bind-b.json" partition_physical)" == 0 ]]

"$wk" run --input "$work/layout-a.wkcb" --spec "$work/window-id.wks" --job "$work/job-a" "${tight[@]}" >/dev/null
"$wk" run --input "$work/layout-b.wkcb" --spec "$work/window-id.wks" --job "$work/job-b" "${tight[@]}" >/dev/null
"$wk" export --job "$work/job-a" --output "$work/a.csv" --require-complete >/dev/null
"$wk" export --job "$work/job-b" --output "$work/b.csv" --require-complete >/dev/null

head -1 "$work/a.csv" | grep -q weight
head -1 "$work/b.csv" | grep -q load
tail -n +2 "$work/a.csv" > "$work/a.body"
tail -n +2 "$work/b.csv" > "$work/b.body"
cmp -- "$work/a.body" "$work/b.body"
[[ "$(wc -l < "$work/a.body")" == 257 ]]
head -1 "$work/job-a/bound.wkb" | grep -qx WKB2

# A different physical layout cannot resume the job; the original file can, without new progress.
set +e
"$wk" resume --input "$work/layout-b.wkcb" --spec "$work/window-id.wks" --job "$work/job-a" \
    "${tight[@]}" >/dev/null 2>"$work/wrong.err"
status=$?
set -e
[[ "$status" == 3 ]]
grep -q "input content identity differs" "$work/wrong.err"
generation_before=$("$wk" inspect --job "$work/job-a" | python3 -c "import json,sys; print(json.load(sys.stdin)['job']['generation'])")
"$wk" resume --input "$work/layout-a.wkcb" --spec "$work/window-id.wks" --job "$work/job-a" \
    "${tight[@]}" >/dev/null
generation_after=$("$wk" inspect --job "$work/job-a" | python3 -c "import json,sys; print(json.load(sys.stdin)['job']['generation'])")
[[ "$generation_before" == "$generation_after" ]]
"$wk" inspect --job "$work/job-a" --verify >/dev/null

printf 'verify-v2 OK comparator=%s inputs=%s,%s data_rows=257\n' \
    "$comparator_a" "${input_a:0:12}" "${input_b:0:12}"
