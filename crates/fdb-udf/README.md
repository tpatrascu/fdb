# Native scalar functions for fdb

This crate defines the V1 author ABI for Linux x86-64. Native scalar functions
run inside the [isolated worker](../fdb-udf-worker/README.md) and are registered
and called from SQL and Rust in `fdb` (see [SQL.md](../../docs/SQL.md#native-scalar-functions),
[RUST_API.md](../../docs/RUST_API.md#native-scalar-functions), and
[CONFIGURATION.md](../../docs/CONFIGURATION.md#udfconfig-native-scalar-functions)).

## Writing a Rust function

Use `#![no_std]` and invoke `fdb_udf::runtime!();` once per shared library.
Each invocation of `scalar!` or `batch!` exports a function under its Rust
identifier. The registered signature must match the export exactly.

```ignore
#![no_std]
use fdb_udf::Failed;
fdb_udf::runtime!();

fdb_udf::scalar!(gross(net: i64, percent: i64) -> i64 {
    net.wrapping_add(net.wrapping_mul(percent) / 100)
});

fdb_udf::batch!(scale(values: &[f64], factor: &[f64], out: &mut [f64]) -> Result<(), Failed> {
    for i in 0..out.len() {
        out[i] = values[i] * factor[i];
    }
    Ok(())
});
```

| SQL | Scalar Rust | Batch input |
| --- | --- | --- |
| BOOL | `bool` | `&[bool]` |
| INT | `i32` | `&[i32]` |
| BIGINT, TIMESTAMP (microseconds) | `i64` | `&[i64]` |
| UINT64 | `u64` | `&[u64]` |
| REAL, DOUBLE | `f32`, `f64` | `&[f32]`, `&[f64]` |
| TEXT, BYTES | `&str`, `&[u8]` | `VarColumn` |

- A scalar can return `Option<T>` for NULL or `Result<T, ()>` to fail at
  the current row. A borrowed result is copied before the next row.
- A batch takes exactly one output parameter. Use `&mut [T]` or
  `Nullable<T>` for fixed-width values. Use `VarOutput` for TEXT or BYTES
  and append once per row with `output.push(Some(bytes))?` or
  `output.push(None)?`. TEXT must contain UTF-8. Return `Err(Failed(i))`
  for a failure at zero-based row `i` of this part.
- At most eight input pointer entries are available. Each TEXT or BYTES
  consumes two. Every argument is a dense column without NULLs. A part
  contains at most 512 rows. Input variable data together and output
  variable data separately allow up to 4 MiB each, excluding offsets and
  fixed-width buffers. The supplied output capacity can be smaller.
  Exceeding it fails at the first row that cannot fit. A failure discards
  the result. The host must never repeat a call to grow the buffer.
- `fdb_udf_init` is reserved for startup after confinement. The runtime
  uses the supplied scratch region as a bump allocator and resets it at
  the start of each part. Use fallible allocation such as `try_reserve`
  to handle exhaustion. A panic aborts the worker. Never keep allocations
  or references across calls, reenter an export or call one from another.

The macros reject signatures that use too many entries at compile time.

```compile_fail
fdb_udf::scalar!(too_many(a: &str, b: &str, c: &[u8], d: &[u8], e: i32) -> i32 { e });
```

## Building Rust and C files

From the repository root, run `crates/fdb-udf/fixtures/build.sh /path/to/output`.
It builds `rust.so` and `c.so` directly from the sources in `fixtures/`.
Use the optional second argument `x86-64-v3` for a newer CPU baseline.
Only run an artifact on CPUs supporting its instructions. `RUSTC` and
`CC` can select compilers. The script shows the complete invocations.

- Rust uses edition 2024, `--crate-type cdylib -O -C panic=abort
  -C target-cpu=x86-64 -C link-args="-nostdlib -Wl,-Bsymbolic,-z,defs"`.
- C uses `-std=c11 -O3 -march=x86-64 -ffreestanding -fPIC -shared
  -nostdlib -Wl,-Bsymbolic,-z,defs`. See `include/fdb_udf.h` for the
  layout, alignment, scratch lifetime and return convention.

## Worker installation

Build with `cargo build --locked --release --bin fdb-udf-worker` and
install the matching executable next to the host in a trusted directory.
Depending on the worker library alone does not install it. Installed hosts
resolve the sibling of their own executable. Integration tests in the
worker package use Cargo's `CARGO_BIN_EXE_fdb-udf-worker`. Use the worker
for both validation and execution. Only the two trusted repository
examples may be linked into the standalone fixture test program.
