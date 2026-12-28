# Native scalar functions — implementation results

The [plan](native_udfs_plan.md) starts at `2cdef81`. N1 is based on
`01b7d7d`, which adds the plan. N2 builds on `70f2900`. N3 builds on
`55497a8` (after `8ff592a` added NU-28). N4 builds on `d774b61`. N5–N9
and milestones M2–M5 remain open.

## N1 — V1 contracts and author tooling

N1 added default workspace builds for the [author library](../crates/fdb-udf/README.md)
and [worker package](../crates/fdb-udf-worker/) at the contract stage.
The N1 executable refused all launches. FRT and storage formats are unchanged.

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

### N1 verification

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

## N2 — One worker and the channel

The [worker package](../crates/fdb-udf-worker/README.md) runs one export
on Linux x86-64. The host supplies dense columns. No SQL, catalog, pool,
query execution, FRT or storage changes in this phase.

- The [launcher](../crates/fdb-udf-worker/src/linux/process.rs) uses
  `posix_spawn` with an empty environment. It duplicates all three sources
  above descriptor 2 before remapping and closing the rest. The actual
  spawner supplies its PID and thread ID. The worker checks both after
  arming the [parent-death signal](https://man7.org/linux/man-pages/man2/PR_SET_PDEATHSIG.2const.html).
  Startup defaults to two seconds, including the handshake. The launcher
  and cancellation callback are trusted and must return promptly.
- The host maps arguments before adding
  [F_SEAL_FUTURE_WRITE](https://man7.org/linux/man-pages/man2/F_GET_SEALS.2const.html).
  Both rings have sealed lengths. The file is sealed against writes.
  The worker closes the descriptors, checks parent and dump protections,
  disables CPU clock reads, requests both speculation controls and installs
  the first [seccomp filter](https://man7.org/linux/man-pages/man2/seccomp.2.html).
  This permits only mapping, protection changes, filter installation and
  plain futex wait and wake. Missing protections fail startup.
- Only the [executable](../crates/fdb-udf-worker/src/worker/elf.rs)
  examines ELF metadata. The accepted subset requires section headers
  agreeing with the dynamic segment, at most 64 program headers, 4096
  sections and 16 disjoint page-aligned load regions. Defined global
  function names are limited to 255 bytes. Only `R_X86_64_RELATIVE`
  relocations targeting writable segments are supported. The rounded
  image span and scratch share the 16 MiB default. After final permissions
  the second filter permits only futex wait and wake. Validation stops
  before the first foreign instruction, including `fdb_udf_init`.
- The [channel](../crates/fdb-udf-worker/src/wire.rs) starts near u32
  wrap. Each 64-byte aligned slot has a 16-byte header. Small input
  offsets fit in the header. Mixed single rows can be repacked by
  alignment to fit 48 data bytes. At most four parts are outstanding.
  The host checks input lengths and individual rows before publication,
  splits by both bytes and rows, and retires in order. It retains the
  counts, dense positions and deadlines privately. A zero-row command
  pre-wakes the worker. Last use on the final part skips the next poll.
  Sleepers announce, recheck and use a shared
  [futex](https://man7.org/linux/man-pages/man2/FUTEX_WAIT.2const.html).
  The host checks for cancellation and exit at most 1 ms apart while
  waiting, shortening each wait to the oldest outstanding deadline.
- The [host decoder](../crates/fdb-udf-worker/src/linux/memory.rs)
  loads each required response field atomically into private storage,
  checks status, NULLs, Boolean values, offsets and UTF-8, removes NULL
  payload and canonicalizes NaNs. A well-formed copy can still be an
  arbitrary answer. No failed batch returns a prefix. In-flight errors,
  unwinding and drop terminate and reap the worker. Pooling, accounting,
  independent supervision of idle workers and M1 remain in N3.

### N2 checks

The [deterministic peer](../crates/fdb-udf-worker/src/linux/tests.rs)
publishes in reverse order without wakes and tests failure, cancellation,
timeout, malformed responses, wrap, reuse, private copies and reaping.
A separate threaded test wakes early and publishes without a wake.
The [executable tests](../crates/fdb-udf-worker/tests/channel.rs) build
C and Rust fixtures from source and exercise the real filters, a separate
spawning thread, parent thread loss, closed standard descriptors, missing
executable and export, rejected ELF features and validation without init.
They cover both poll settings, mixed signatures, byte and row boundaries,
NULLs, NaNs, signed zero, scratch reuse and failure or cancellation with
four published parts. No randomized N2 tests or seeds.

Checks passed on Linux x86-64, Rust 1.100.1, with build and test data in
a private local ext4 directory under `/var/tmp`.

- `cargo fmt --all -- --check`, `cargo build --locked` and both
  `cargo clippy --locked` and `cargo clippy --locked --all-targets`.
- `cargo test --locked --all-targets` across the workspace, split into
  the worker package and the remaining three packages. In total 2,002
  passed and 13 were ignored, including the two measurements run separately
  below. The three-package run used lld. The author and worker packages
  also passed their documentation tests.
- Release worker build and all-target tests with the normal release profile.
  All 36 release concurrency tests passed with LTO disabled for that run.
- Compile-only Linux AArch64 check of the unsupported stub with Cargo
  `-Z build-std=std,panic_abort` and the installed Rust sources.

### Channel measurements

KVM guest, Intel Core i7-1165G7, seven virtual CPUs, Linux 7.0.0-56.
After the workspace tests finished, run from `crates/fdb-udf-worker`
with `taskset -c 4,5 cargo test --locked --release -- --ignored --nocapture
--test-threads=1`. The timing test pins the host to CPU 4 and worker to
CPU 5. It calls the Rust `gross` fixture repeatedly with two BIGINT inputs,
checks the first output and drops the owned result. Five runs per case,
10,000 calls for one row or 1,000 calls for 4,096 rows. Startup excluded.
These are medians and ranges of the five run averages.

| Poll target | One row, µs/call | 4,096 rows, ns/row |
| --- | --- | --- |
| 0 | 9.054 (8.249–9.385) | 5.83 (5.43–6.64) |
| 10 µs | 0.379 (0.314–0.547) | 4.13 (4.09–4.22) |

The host times nine loops of 256 PAUSE instructions and uses the upper
quartile with a fourfold safety margin. Both sides use the resulting
finite count. Zero skips the loop. The confined worker cannot read the
clock. A read-only observer times the interval between seeing a pre-wake
reply and the worker announcing sleep on the next slot. This includes
host observation jitter and can miss the beginning of a poll. A separate
test times the same loop in the host, calibrated to 69 pauses in this run.
The CPU samples include the clock overhead. Each series has 10,000 samples.

| Interval, µs | Min | Median | p99 | Max | Over 10 µs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Worker, poll disabled | 0.040 | 0.045 | 0.051 | 18.154 | 1 |
| Worker, 10 µs target | 0.071 | 2.573 | 4.414 | 790.424 | 33 |
| Host loop, elapsed | 2.158 | 2.481 | 2.721 | 89.652 | 12 |
| Host loop, thread CPU | 2.343 | 2.697 | 3.117 | 89.958 | 20 |

**The strict 10 µs bound remains unverified.** Under concurrent workspace
tests 61 worker samples exceeded 10 µs with polling enabled and five with
it disabled. Even the quieter run above has outliers. The instruction
count bounds spin work but cannot guarantee elapsed time across
descheduling. These measurements do not separate scheduling, clock cost
and loop variation. Keep the host deadlines independent of worker
progress and revisit the bound before accepting NU-5. These channel
measurements do not establish M5.

## N3 — Per-open opt-in, lazy worker pool, limits and M1

N3 integrated `fdb-udf-worker` into `fdb` under [`src/udf/`](../src/udf/),
added `DbConfig.udf: UdfConfig` (default `enabled = false`, never persisted),
added `DatabaseStats.udf: UdfStats`, added `UdfUnavailableReason::Disabled`,
and added `Worker::is_alive` plus deadline-bounded `start_until`/`validate_until`/`call_until`
helpers in `crates/fdb-udf-worker`.

- **Per-open opt-in and zero activity (NU-28):** `UdfRuntime` checks
  `config.udf.enabled` and live definition identity before any executable
  discovery, memory reservation, shared mapping, pool thread creation, timer,
  or launcher call. `validate()` counts against `config.udf.workers` directly
  on the creating thread without constructing pool threads.
- **Lazy pool and isolation keys (NU-1, NU-4, NU-6):** Pooled workers are
  partitioned by `WorkerKey` (`instance_id`, `function_id`, `effective`,
  `invoker`, `rights_generation`). Background launcher and idle-reaper threads
  start lazily on the first pooled worker launch and stop cleanly on
  `shutdown_pool()` / `Database::drop` after reaping every worker without
  holding `PoolInner` across worker drops or thread joins.
- **Limits, accounting and cancellation (NU-4, NU-5, NU-12, §8):** Worker
  function memory, both shared rings (`MAPPING_BYTES`), page-rounded code,
  and host staging/output buffers are reserved in `MemoryManager` before launch
  and released on disposal or error. Incompatible idle workers are evicted when
  at worker capacity or under memory pressure. Waiters queue in strict FIFO
  order with `stop::link` / `stop::check` cancellation across queue waits,
  crash-throttle backoff, startup, and transfer. Single-part `Error::Failed(row)`
  with no abandoned in-flight work preserves the healthy worker without
  counting a crash; crashes, timeouts, invalid output, cancellation, and
  multi-part errors retire and reap the process. Three consecutive crashes on
  a `WorkerKey` throttle starts to at most one per second (resetting on
  success) without blocking other functions.
- **Stats definitions:** `calls` counts logical UDF batch attempts submitted
  to a worker (independent of 512-row part splitting; empty/all-NULL batches
  and disabled refusals are excluded); `rows` counts active input rows across
  those attempts; `starts` counts launched workers; `crashes` counts observed
  worker crashes; `wait_time` accumulates pool-queue and crash-throttle wait
  durations including cancelled waits.
- **Trust boundary note on racing results (NU-12):** Concurrent worker writes
  that still leave a well-formed private copy are indistinguishable from an
  arbitrary valid function result; M1 verifies bounded atomic decoding, safe
  rejection of malformed private copies (`InvalidOutput`), and immunity of
  returned owned Arrow arrays to post-reply shared-memory overwrites.

### N3 / M1 verification

Tested on Linux 7.0.0-56 x86-64 (KVM guest, 16 vCPUs, AMD Ryzen 7 1700X, no
AVX-512), Rust 1.100.1, with build artifacts and test databases on local ext4
under `/var/tmp`.

- **M1 isolation & confinement ([`tests/udf_isolation_tests.rs`](../tests/udf_isolation_tests.rs) and [`sandbox.rs`](../crates/fdb-udf-worker/src/worker/sandbox.rs)):**
  - Exhaustive BPF evaluator verifies both `loading=true` and `loading=false`
    seccomp filters across syscalls `0..=1024`, x32 aliases (`0x4000_0000 | nr`),
    non-x86-64 architectures, and futex operations `0..=512`.
  - Isolated subprocess sweep over syscalls `0..=450` (excluding `SYS_futex`)
    plus 9 disallowed `SYS_futex` operations in the real confined worker. Note:
    on Linux 7.0, `__NR_uprobe` (336) is intercepted by the kernel entry
    trampoline before seccomp and rejected with `-EPROTO` outside `[uprobes]`;
    all other tested syscalls and disallowed futex ops terminated with `Crash`
    (`SIGSYS`), and the BPF filter itself denies 336.
  - Hostile fixtures exercised read-only argument writes, read-only code writes,
    `rdtsc` and `rdtscp` (`PR_SET_TSC`), stack exhaustion, null dereference,
    `ud2`, unsupported AVX-512 (`vpxord zmm0, zmm0, zmm0`), and non-return
    infinite loop timeout; a known-good `gross` call succeeded after each.
  - Seeded ELF damage fuzzing (160 mutated copies from `rust.so` and `c.so`,
    xorshift64\* seed `0x5eed_f00d_2026_1228`), plus empty and `MAX_FILE + 1`
    rejections before launch.
  - Racing result writer (`RacingLauncher`) confirmed safe decoding, rejection
    of malformed private copies, and immutable owned Arrow results.
  - Abrupt `SIGKILL` of a disposable host confirmed the live worker exited via
    `PR_SET_PDEATHSIG` with no orphan remaining.
  - Lifecycle checks covered 1-worker capacity eviction, nested 1-worker calls,
    crash throttling and reset, cancellation across pool wait / throttle /
    in-flight execution, idle retirement via host deadline, startup and memory
    failures, `FunctionSpec` memory/timeout overrides, fake replacement
    launcher, concurrent `shutdown_pool` and lazy recreation, and NU-28
    zero-activity counters across disabled-empty, disabled-with-definitions,
    enabled-empty, and validate-only paths.
- **Repository gates passed:** `cargo fmt --all -- --check`, `cargo build --locked`,
  `cargo clippy --locked -- -D warnings`, `cargo clippy --locked --all-targets -- -D warnings`,
  `cargo test --locked --all-targets` (note: `db::tests::size_limit::dropping_a_view_makes_room`
  timed tightly under full parallel load once and passed on immediate re-run),
  `cargo build --locked --release --bin fdb-udf-worker`, and all 36 tests in
  `cargo test --locked --release --test concurrency_tests`.
  Non-Linux / non-x86-64 execution was not run on this machine (Linux x86-64
  host only).

## N4 — Durable function catalog and host administration

N4 added durable storage and host-only administration for native scalar
functions without enabling SQL expression calls or materialized view bindings
yet (still gated for N5–N8).

- **Hidden system table (`TableId::FUNCTIONS = TableId(TEMP_ID_BIT - 3)`):**
  Extended `TableId::is_system`, lowered the permanent ID ceiling in
  `take_permanent_id` (and updated its boundary test in `src/db/tests.rs`),
  and wired metadata-only inspection into `pax-inspect` (`describe_function_row`,
  never emitting ELF bytes). Function table writes stay excluded from public
  schema lookup, `SHOW TABLES`, and CDC frames.
- **Durable catalog (`src/udf/store.rs`):** Created `fdb_functions` lazily on
  first `CREATE FUNCTION` with a durable `NextId` row (`kind = 0`) and one row
  per live definition (`kind = 1`) storing normalized name, export, typed
  parameter tags, return type, immutability, optional memory/timeout limits,
  and opaque ELF `VarBytes` (using PAX overflow pages transparently up to
  4 MiB even on 8 KiB pages). `Database::load_functions()` runs in
  `Database::open` before `load_rights`, `validate_ordinary_views`, and
  `recover_views`, builds an immutable `FunctionCatalogSnapshot` without
  inspecting ELF bytes or starting any UDF runtime machinery, never
  reconstructs `next_id` from live rows alone, and fails closed on damaged
  metadata or ambiguous identities.
- **Two-phase creation and drop coordination:** Implemented
  `Database::create_function(&FunctionSpec, &[u8])`, `Database::drop_function`,
  and `Database::list_functions`, shared with SQL. Creation checks enablement,
  platform, built-in name collisions (via a single shared
  `is_builtin_function_name` registry in `crates/fdb-query`), signature,
  limits, export, and file size first; stages the definition privately in an
  uncommitted system transaction; runs a disposable validator on the creating
  thread (counted against `udf.workers` without constructing pool threads) and
  reaps it outside the publication lock; then serializes publication, rechecks
  names/IDs, commits definition and monotonic `NextId` together under
  `stop::shield`, syncs WAL, and publishes. `DROP FUNCTION` keeps `NextId`
  intact, releases catalog locks before retiring workers by ID, and tears down
  the worker pool and background threads before returning on last drop.
- **SQL administration (`src/sql/statement/`):** Added strict binding for
  `CREATE FUNCTION ... LANGUAGE native [IMMUTABLE] AS '<hex>' [, '<export>']`,
  `DROP FUNCTION [IF EXISTS] name`, and metadata-only `SHOW FUNCTIONS` using
  `sqlparser` 0.64. Rejects overloading, built-in names/aliases, replacement,
  extra options, invalid signatures, and malformed/oversized hex. Enforces
  host-only administration before lookup (`user.rs`), `StatementKind::Admin` /
  `StatementKind::Show` allowlists, explicit transaction rejection, and
  execution-time rechecks. Wrapped ELF payloads in `OpaqueBytes` so file bytes
  never appear in diagnostics, `Debug`, or `EXPLAIN` output.

### N4 verification

Passed on Linux 7.0.0-56 x86-64, Rust 1.100.1, with build artifacts and test
databases on local ext4 under `/var/tmp` (all N4 tests deterministic; no
random seeds):

- `cargo fmt --all -- --check`, `cargo build --locked`,
  `cargo clippy --locked -- -D warnings`, and
  `cargo clippy --locked --all-targets -- -D warnings`.
- Whitebox unit tests (`udf::store::tests`): staging before validation,
  injected failure between validation and publication (clean rollback, no ghost
  rows), refusal at `MAX_FUNCTION_ID` before launch, interrupted sync
  fail-closed behavior and recovery on reopen, and fail-closed open on missing
  `NextId`, duplicate name, and corrupt metadata rows.
- End-to-end catalog and SQL suite ([`tests/udf_catalog_tests.rs`](../tests/udf_catalog_tests.rs)):
  Rust and SQL parity across all nine scalar types, 0-arg and 8-entry
  signatures, exact 4 MiB overflow storage and `4 MiB + 1` rejection on 8 KiB
  pages, rejection of overloading/built-ins/extra options/malformed hex,
  allowlists, host-only enforcement, explicit transaction rejection, `EXPLAIN`
  and `SHOW FUNCTIONS` byte exclusion, open without worker executable, disabled
  metadata/drop/refusal behavior, concurrent same-name and distinct-name
  creates, active-lease drop race, last-drop pool teardown, reopen with only
  the `NextId` row, monotonic IDs across recreation, and `pax-inspect` verify
  and summary checks.
- Regression suites passed: `db::tests::permanent_table_and_index_ids_stop_below_the_reserved_ones`,
  `sql::statement::user::tests`, all `fdb-query`/`fdb-udf`/`fdb-udf-worker`
  crate tests, `udf_isolation_tests`, `cancel_tests` (covering `CreateFunction`,
  `DropFunction`, and `ShowFunctions`), `permission_read_tests` (52 statement
  forms), `permission_comparison_tests`, `recovery_tests` (43 tests),
  `sql_tests` (27 tests), `layer_tests`, `docs_tests`, and release
  `concurrency_tests` (36 tests). Non-Linux / non-x86-64 execution was not run
  on this machine.
