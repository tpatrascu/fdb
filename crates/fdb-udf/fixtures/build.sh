#!/bin/sh
# Build from source into an explicit directory, independent of Cargo's target layout.
set -eu
out=$1
cpu=${2:-x86-64}
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
mkdir -p "$out"
rustc=${RUSTC:-rustc}
"$rustc" --edition=2024 --crate-name fdb_udf --crate-type rlib -O -C panic=abort \
    "$root/src/lib.rs" -o "$out/libfdb_udf.rlib"
"$rustc" --edition=2024 --crate-type cdylib -O -C panic=abort -C target-cpu="$cpu" \
    -C link-args="-nostdlib -Wl,-Bsymbolic,-z,defs" \
    --extern fdb_udf="$out/libfdb_udf.rlib" "$root/fixtures/functions.rs" -o "$out/rust.so"
"${CC:-cc}" -std=c11 -O3 -march="$cpu" -ffreestanding -fPIC -shared -nostdlib \
    -Wl,-Bsymbolic,-z,defs -I"$root/include" "$root/fixtures/functions.c" -o "$out/c.so"
