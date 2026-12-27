# Native scalar functions — implementation results

The [plan](native_udfs_plan.md) starts at `2cdef81`. N1 is based on
`01b7d7d`, which adds the plan. N2–N9 and milestones M1–M5 remain open.

## N1 — V1 contracts and author tooling

The workspace now builds the [author library](../crates/fdb-udf/README.md)
and [worker package](../crates/fdb-udf-worker/) by default. The executable
refuses all launches. There is no loader, channel, SQL registration or query
execution of native code yet. FRT and storage formats are unchanged.

- The [query interface](../crates/fdb-query/src/exec/udf.rs) validates
  signatures independently of the worker package. It carries a stable ID,
  authorized callable, result type, immutability, logical row count,
  columns or constants and active rows. The recording provider exercises
  sparse selections and original row numbers. The expression evaluator
  will intersect selections with argument validity in N5.
- Typed [failures](../crates/fdb-query/src/error.rs) survive error context
  and asynchronous view delivery. Native failures evict in-memory views.
  Cancellation remains separate. Ingest does not retry these errors and
  user sessions withhold them.
- The [C header](../crates/fdb-udf/include/fdb_udf.h) and Rust descriptor
  agree on 104 bytes, alignment 8 and all six offsets. The worker library
  computes offsets relative to the payload, with natural alignment and
  separate limits of 512 rows and 4 MiB of variable data in each direction.
  Fixed buffers, offsets, padding and NULL bytes are extra. The byte limit
  is an N1 design choice. N2 must split input before publication and N3
  must charge the complete mappings. Exceeding output capacity reports
  the first affected row without retrying.
- The optional reserved startup export `fdb_udf_init` takes the scratch
  base and length once after confinement. Rust files invoke `runtime!`
  once to provide that export, the allocator, the panic handler and memory
  routines. This keeps the batch layout from §4.1 and allows several
  exports in one file. Every macro entry resets the arena.
- The [fixture test](../crates/fdb-udf/tests/fixtures.rs) builds Rust and C
  files for x86-64 and x86-64-v3. A separate C test program links only the
  trusted baseline examples. It exercises zero and one row, mixed inputs
  using all eight entries, empty and multibyte text, arbitrary bytes,
  fixed and variable NULL results, row errors, exact capacity, overflow
  and scratch reuse. These tests establish ABI agreement only. Worker
  isolation and CPU instruction failure tests require N2–N3.

## Verification

The N1 cases are deterministic and use no random seeds. Build output and
test databases use a private directory on local ext4 under `/var/tmp`.
No query or commit hot path acquired a UDF call. The matched release
performance baseline remains due before changing those paths.

Passed on Linux x86-64 with Rust 1.100.1 and the system C compiler:

- `cargo fmt --all -- --check` and a separate rustfmt check of the Rust fixture
- `cargo build --locked` and `cargo build --locked --release --bin fdb-udf-worker`
- `cargo clippy --locked` and `cargo clippy --locked --all-targets`
- `cargo test --locked -p fdb-udf -p fdb-udf-worker`, including compile-time
  rejection of a ninth entry. The freestanding example is built by the
  fixture script outside the standard documentation harness.
- `cargo tree --locked -p fdb-udf` showed only the author crate.
- Focused query, view error, rights masking, ingest retry, layer, documentation
  and SQL refusal checks. Direct calls and view definitions over both a
  table and an ordinary view remain unavailable.

The worker package and its author dependency also passed a compile-only
check for `aarch64-unknown-linux-gnu` using Cargo's `-Z build-std` with
the installed Rust sources. No AArch64 code was executed.

The full `cargo test --locked --all-targets --no-fail-fast` run passed,
including permission comparison, recovery, view recovery, step limits and
the local sandbox. The two new packages were rerun with `--all-targets`
after the final status and discovery tests landed. All 36 tests in
`cargo test --locked --release --test concurrency_tests` passed.
