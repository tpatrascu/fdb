#!/usr/bin/env bash
# Build and run the A1.2 benchmark against one fdb tree.
#   run.sh <label> <tree> [runs]
# Copies this harness to $WORK/<label>, points its `fdb` dependency at <tree>, reuses <tree>'s
# Cargo.lock, builds in release, and appends TSV lines to $WORK/results.tsv.
set -euo pipefail
label=$1 tree=$(realpath "$2") runs=${3:-5}
here=$(dirname "$(realpath "$0")")
work=${WORK:-/tmp/fdb_a1_2_bench_work}
mkdir -p "$work/$label/src"
cp "$here/src/main.rs" "$work/$label/src/main.rs"
sed "s|path = \"../../..\"|path = \"$tree\"|" "$here/Cargo.toml" > "$work/$label/Cargo.toml"
cp "$tree/Cargo.lock" "$work/$label/Cargo.lock"
cd "$work/$label"
CARGO_TARGET_DIR="$work/target_$label" cargo build --release --offline --quiet
FDB_BENCH_DIR="$work/db" CARGO_TARGET_DIR="$work/target_$label" \
  cargo run --release --offline --quiet -- "$label" "$runs" | tee -a "$work/results.tsv"
