#!/usr/bin/env bash
set -euo pipefail

if (( $# != 2 )); then
    printf 'usage: bash tools/demo.sh BUILD_DIRECTORY NEW_WORK_DIRECTORY\n' >&2
    exit 2
fi
build=$(realpath "$1")
source_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
mkdir -- "$2"
work=$(realpath "$2")
wk="$build/wk"
input="$work/input.wkcb"
spec="$source_dir/config/demo.wks"
native=(--input "$input" --spec "$spec")
tight=(--page-rows 7 --memory-bytes 15400 --fan-in 2)

stop_at() {
    local status=0
    "$@" || status=$?
    printf 'checkpoint_exit=%s\n' "$status"
    if [[ "$status" != 86 ]]; then
        printf 'expected the checkpoint to exit 86\n' >&2
        return 1
    fi
}

"$build/wk_fixture" "$input"
"$wk" bind "${native[@]}" "${tight[@]}" | tee "$work/bind.json"
"$wk" run --job "$work/high" "${native[@]}" | tee "$work/high-run.json"
grep -q '"in_memory_rows":641' "$work/high-run.json"
"$wk" run --job "$work/spill" "${native[@]}" "${tight[@]}" | tee "$work/spill-run.json"
grep -Eq '"merge_rounds":[2-9][0-9]*' "$work/spill-run.json"
"$wk" export --job "$work/high" --output "$work/high.csv" --require-complete | tee "$work/high-export.json"
"$wk" export --job "$work/spill" --output "$work/spill.csv" --require-complete |
    tee "$work/spill-export.json"
cmp -- "$work/high.csv" "$work/spill.csv"

stop_at "$wk" run --job "$work/before-order" "${native[@]}" "${tight[@]}" --stop-after initial-run:0
"$wk" inspect --job "$work/before-order" --verify | tee "$work/before-order.json"
grep -q '"phase":"PREPARING","generation":0' "$work/before-order.json"
"$wk" inspect --job "$work/before-order" --run "$work/before-order/runs/0-0.wkr" --pages \
    > "$work/initial-run-pages.ndjson"
tail -n 1 "$work/initial-run-pages.ndjson"

stop_at "$wk" run --job "$work/recovery" "${native[@]}" "${tight[@]}" --stop-after output:1
"$wk" inspect --job "$work/recovery" --verify --partitions | tee "$work/before-replace.ndjson"
grep -q '"phase":"ORDERED","generation":2' "$work/before-replace.ndjson"
grep -q '"committed":1,' "$work/before-replace.ndjson"
"$wk" export --job "$work/recovery" --output "$work/prefix-one.csv" | tee "$work/prefix-one.json"

sample="$work/v1"
mkdir -p -- "$sample/partial/segments"
cp -- "$input" "$sample/input.wkcb"
cp -- "$spec" "$sample/window.wks"
cp -- "$work/before-order/runs/0-0.wkr" "$sample/initial.wkr"
cp -- "$work/recovery/"{.lock,bound.wkb,manifest.wkm,prefix.wkj,rows.wko,partitions.wko} "$sample/partial/"
cp -- "$work/recovery/segments/part-0-g2.wkout" "$sample/partial/segments/"
cp -- "$work/spill.csv" "$sample/complete.csv"
cp -- "$work/prefix-one.csv" "$sample/prefix.csv"
(
    cd -- "$sample"
    find . -type f -print0 | LC_ALL=C sort -z | xargs -0 sha256sum > "$work/v1-SHA256SUMS"
    cp -- "$work/v1-SHA256SUMS" SHA256SUMS
    sha256sum -c SHA256SUMS
)

stop_at "$wk" resume --job "$work/recovery" "${native[@]}" "${tight[@]}" --stop-after manifest:1
"$wk" inspect --job "$work/recovery" --verify --partitions --pages > "$work/after-replace.ndjson"
tail -n 1 "$work/after-replace.ndjson"
grep -q '"phase":"ORDERED","generation":3' "$work/after-replace.ndjson"
grep -q '"committed":2,' "$work/after-replace.ndjson"
"$wk" export --job "$work/recovery" --output "$work/prefix-two.csv" | tee "$work/prefix-two.json"
awk 'NR==FNR {a[NR]=$0; n=NR; next} FNR<=n && a[FNR]!=$0 {exit 1} END {if (FNR<=n) exit 1}' \
    "$work/prefix-one.csv" "$work/prefix-two.csv"

"$wk" resume --job "$work/recovery" "${native[@]}" "${tight[@]}" | tee "$work/resume.json"
grep -q '"resume_partition":2' "$work/resume.json"
"$wk" export --job "$work/recovery" --output "$work/resumed.csv" --require-complete |
    tee "$work/resumed-export.json"
cmp -- "$work/spill.csv" "$work/resumed.csv"
sha256sum "$work/high.csv" "$work/spill.csv" "$work/resumed.csv"

# Derive an independent window from the published order with a new frame and
# function set. It creates no sort runs and must match an independent fresh run.
cat > "$work/derived.wks" <<'EOF'
partition=p
order=k
frame=rows,preceding:1,following:2
project=amount
functions=row_number:rn,rank:r,count:weight:cw,sum:weight:sw,count_all:n
EOF
"$wk" derive --source "$work/spill" --spec "$work/derived.wks" --job "$work/derived" \
    "${tight[@]}" | tee "$work/derive.json"
grep -q '"initial_runs":0,"merge_rounds":0,"merged_runs":0' "$work/derive.json"
test -f "$work/derived/link.wkl"
"$wk" run --input "$input" --spec "$work/derived.wks" --job "$work/derived-ref" \
    --page-rows 5 --memory-bytes 200000 --fan-in 3 > "$work/derived-ref.json"
"$wk" export --job "$work/derived" --output "$work/derived.csv" --require-complete > /dev/null
"$wk" export --job "$work/derived-ref" --output "$work/derived-ref.csv" --require-complete > /dev/null
cmp -- "$work/derived.csv" "$work/derived-ref.csv"
"$wk" inspect --job "$work/derived" --verify --pages > "$work/derived-inspect.ndjson"
# Stopping and resuming the derived job leaves the source job's generation untouched.
src_before=$("$wk" inspect --job "$work/spill" | sed 's/.*"generation":\([0-9]*\).*/\1/')
stop_at "$wk" derive --source "$work/spill" --spec "$work/derived.wks" --job "$work/derived-stop" \
    "${tight[@]}" --stop-after output:1
"$wk" derive --resume --source "$work/spill" --spec "$work/derived.wks" \
    --job "$work/derived-stop" "${tight[@]}" > "$work/derived-resume.json"
grep -q '"resume_partition":1' "$work/derived-resume.json"
"$wk" export --job "$work/derived-stop" --output "$work/derived-stop.csv" --require-complete > /dev/null
cmp -- "$work/derived.csv" "$work/derived-stop.csv"
src_after=$("$wk" inspect --job "$work/spill" | sed 's/.*"generation":\([0-9]*\).*/\1/')
test "$src_before" = "$src_after"
echo "derived windows verified against independent runs without advancing the source"
