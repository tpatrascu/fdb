#!/usr/bin/env bash
# Run one fuzz target, see docs/CONTRIBUTING.md.
set -euo pipefail
targets='frame sql wal catalog leaf cdc view open'
if [[ $# -ne 2 || " $targets " != *" $1 "* || ! $2 =~ ^[1-9][0-9]*$ ]]; then
    echo "usage: run.sh <target> <seconds>, with one of the targets: $targets" >&2
    exit 2
fi
target=$1
cd "$(dirname "$0")"

files=${TMPDIR:-/var/tmp}
case "$(stat -f -c %T "$files")" in
    tmpfs | ramfs | nfs*) echo "$files is in memory or on NFS. Set TMPDIR to a local disk." >&2; exit 2 ;;
esac

# What `cargo fuzz` does, which needs a nightly compiler.
host=$(rustc -vV | sed -n 's/^host: //p')
flags=(--cfg fuzzing -Cpasses=sancov-module)
for option in level=4 inline-8bit-counters pc-table trace-compares; do
    flags+=("-Cllvm-args=-sanitizer-coverage-$option")
done
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$PWD/target}
RUSTC_BOOTSTRAP=1 RUSTFLAGS="${flags[*]}" \
    cargo build --locked --target "$host" --bin "$target"

scratch=$(mktemp -d "$files/fdb-fuzz-$target.XXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
corpus=${FDB_FUZZ_CORPUS:-$PWD/corpus}/$target
mkdir -p "$corpus" "artifacts/$target"
# The seeds are written here at the start, and libFuzzer reads both directories. Inputs that take 5 s
# are kept, but only 60 s are a failure: these are not seconds of the processor, and a disk can stall.
mkdir "$scratch/seeds"
FDB_FUZZ_SEEDS=$scratch/seeds TMPDIR=$scratch "$CARGO_TARGET_DIR/$host/debug/$target" \
    -max_total_time="$2" -max_len=65536 -report_slow_units=5 -timeout=60 -rss_limit_mb=2048 \
    -artifact_prefix="artifacts/$target/" "$corpus" "$scratch/seeds"
