#!/usr/bin/env bash
set -euo pipefail

if (( $# < 2 || $# > 3 )); then
    printf 'usage: bash tools/verify-v1.sh BUILD_DIRECTORY NEW_WORK_DIRECTORY [SAMPLE_DIR]\n' >&2
    exit 2
fi
build=$(realpath "$1")
source_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
sample=$(realpath "${3:-"$source_dir/samples/v1"}")
mkdir -- "$2"
work=$(realpath "$2")
wk="$build/wk"

(cd -- "$sample" && sha256sum -c SHA256SUMS)
cp -a -- "$sample/partial" "$work/job"
"$wk" inspect --job "$work/job" --run "$sample/initial.wkr" > "$work/run.json"
cat "$work/run.json"
"$wk" inspect --job "$work/job" --verify --partitions > "$work/before.ndjson"
cat "$work/before.ndjson"
grep -q '"committed":1,' "$work/before.ndjson"
"$wk" export --job "$work/job" --output "$work/prefix.csv"
cmp -- "$sample/prefix.csv" "$work/prefix.csv"
"$wk" resume --input "$sample/input.wkcb" --spec "$sample/window.wks" --job "$work/job"
"$wk" export --job "$work/job" --output "$work/complete.csv" --require-complete
cmp -- "$sample/complete.csv" "$work/complete.csv"
sha256sum "$work/complete.csv"
