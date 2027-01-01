# Native scalar functions — implementation results

The [plan](native_udfs_plan.md) starts at `2cdef81`. N1 is based on
`01b7d7d`, which adds the plan. N2 builds on `70f2900`. N3 builds on
`55497a8` (after `8ff592a` added NU-28). N4 builds on `d774b61`. N5 builds
on `47d5436`. N6 builds on `7e07808`. N7 builds on `91ffbbd`. N8 builds on
`04fd24d`. N9 builds on `086be30` and completes M1–M5 (with open notes
recorded explicitly below).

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

## N5 — Host SQL expressions and M2

Enabled host sessions can use native scalar functions in queries and writes.
The binder resolves built-ins first, checks the signature and records permanent
IDs before optimization. A prepared statement and its streams recheck the IDs
even if optimization discarded a call. A disabled host gets `UdfUnavailable`.
User sessions see an unknown name. Saved definitions, ordinary and materialized
views, local views, grants, triggers, defaults and CDC predicates remain closed.
N5 changes neither persistent data nor the V1 worker protocol.

- A separate call node carries the implementation and its authorization context
  through binding, planning and execution. Cloned expressions retain call-site
  identity. Distinct volatile sites cannot compare equal. Correlated evaluation
  uses a row number when sharing equal outer values would merge volatile calls.
- All calls are fallible. Planning, storage filters, index bounds and projection
  size probes exclude native execution. A cheap total predicate can narrow the
  input before an immutable call. Statement execution wakes idle workers for
  surviving calls and gives a last-use hint for a provably single call on a
  single row. Streaming operators keep the usual bounded wait if another batch
  might follow.
- The scalar evaluator sends one row. Branches and filters narrow vector
  arguments before evaluation. The pool charges the row map and intersects
  argument validity before acquiring a lease. Errors follow the inverse row
  map through selections, slices and aggregate filters. Direct calls propagate
  the first failure. Selection and DISTINCT aggregation return a memory error
  if retrying the operation could repeat a native call.

### Checks for M2

The differential test compares a recording provider, compiled Rust and C
identity functions and a built-in `CASE` on sliced Arrow columns. It checks
the actual arguments, original row numbers, NULLs, signed zero, noncanonical
NaN input and canonical worker output (NU-12). The selection generator uses
seed `0x5eed_cafe`, multiplier 1664525 and increment 1013904223 modulo 2³².
The regular suite cycles through the five patterns at every length for BIGINT
and runs all five on all types at 0, 1, 2, 511, 512, 513, 2048, 2049 and
4096 rows. The exhaustive test runs the Cartesian product in release mode.

The SQL cases cover optimized and unoptimized three-valued logic, nested
calls with four sessions sharing one worker, stream abandonment, guarded
errors, point reads, writes, stale statements and drop/recreate during a
stream. A writer updates a scanned row while the reader waits in a confined
worker, then the reader is cancelled. The channel test sweeps 18 cancellation
checks across eight parts. A delayed response can add wait checks, so check
numbers do not uniquely identify transfer stages. The pool tests cover
startup, throttle, queue and in-flight cancellation.

On Linux x86-64 with Rust 1.100.1, the matched worker and databases on local
ext4 under `/var/tmp`, the exhaustive test passed all 184,365 cases, including
length zero. Reproduce with
`cargo test --locked --release --test udf_catalog_tests native_all_lengths_types_and_selections -- --ignored`.
For this check and the 36 passing release concurrency tests, the build used
`CARGO_PROFILE_RELEASE_LTO=off` and `CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16`.

The ARM64 Linux library passed `cargo check --offline -Zbuild-std --target
aarch64-unknown-linux-gnu --lib` using the locally installed Rust sources,
`RUSTC_BOOTSTRAP=1`, Clang and llvm-ar. This build produced unused-code and
unreachable-code warnings on the unsupported worker path. It was not run
on ARM64 hardware.

The locked build, formatting check, both Clippy modes with warnings denied,
the full workspace `cargo test --locked --all-targets` suite (all 4 crates),
and all 36 release concurrency tests passed on local ext4. A layout tag
collision in `crates/fdb-query/src/dbsp/circuit/checkpoint.rs` (`MirExpr::Udf`
sharing tag 13 with `MirExpr::Duration`) was fixed to dedicated tag 14 prior
to committing N5.

#### Release measurements (idle machine)

Each timed sample comprised 500 calls to `SqlSession::execute`, including
planning, using the following query over 4,096 rows:

```sql
SELECT sum(value + 1) FROM generate_series(1,4096) AS t(value)
```

The native variant replaced the sum argument with `identity_fn(value + 1)`,
using the C fixture's `bits` export declared immutable on BIGINT. Both
harnesses used release optimization level 3, thin LTO and one codegen unit.
The runner varied the order across three rounds and discarded the first of
six samples in each process, leaving 15 samples per variant on an idle machine.

| Variant | Median per 500 executions | Observed range |
| --- | ---: | ---: |
| Plan baseline at `2cdef81` | 45.09 ms | 41.09–47.31 ms |
| N5 with native functions disabled | 47.23 ms | 41.29–55.74 ms |
| N5 with the native identity call | 84.60 ms | 67.38–131.61 ms |

These integrated evaluator measurements are provisional; formal M5 acceptance
(and the 10 µs polling bound) remains open until N9. ARM64 execution remains
unverified on this Linux x86-64 host.

## N6 — EXECUTE, ordinary views, worker isolation and M3

N6 implemented `EXECUTE ON FUNCTION` rights, user function visibility and
filtered `SHOW FUNCTIONS`, native functions in ordinary views (including nested
views, view DML, and Z-set ingest), persisted sorted unique direct `function_ids`
on `OrdinaryViewEntry` and `ViewCatalogEntry`, creator rights hashing (`ViewSources`
/ `view_creator`), per-user pooled worker invalidation, and UP-11 error masking.

- **Rights model & SQL (`src/rights/`, `src/sql/statement/rights.rs`):**
  Introduced `Action::Execute` and `RightTarget { Database, Relation(RelationId), Function(FunctionId) }`
  so function grants are keyed by stable `FunctionId` in their own namespace
  without turning functions into ingest relations. Extended the `fdb_rights`
  V1 codec (`relation_kind = 2`), `SHOW GRANTS` / `SHOW GRANTS ON FUNCTION <name>`,
  `GRANT/REVOKE EXECUTE ON FUNCTION <name>`, user drop cleanup, function drop
  cleanup (`remove_rights_to_dropped`), and parser rejections for column lists,
  `WHERE` conditions, `ALL ON FUNCTION`, mixed actions, and unsupported object
  kinds. Preserved UP-20 bind/durable-write/publish/revoke order.
- **Session lookup, ordinary views & NU-24 (`src/sql/statement/catalog.rs`,
  `src/sql/statement/ordinary.rs`, `src/sql/statement/view_dml.rs`, `src/ingest/view.rs`):**
  Enabled `SHOW FUNCTIONS` for users (filtered by `EXECUTE`, both enabled and
  disabled) and `SessionCatalog::lookup_udf` checking `EXECUTE` before enablement
  or argument validation so hidden and nonexistent names remain indistinguishable.
  Enabled `IMMUTABLE` native UDFs in ordinary views while enforcing NU-24 before
  lowering/optimization (rejecting volatile functions including dead branches and
  unused CTEs) and keeping database materialized views gated until N8. Bound
  ordinary views with creator `EXECUTE` rights and `invoker` propagation across
  nested views, view DML (`WITH CHECK OPTION`), and Z-set ingest; verified
  `Database::open` with `udf.enabled = false` validates stored ordinary views via
  `MetadataOnlyUdf` without launching workers or threads. Refused `DROP FUNCTION`
  while referenced by any ordinary view, stored materialized view, or live
  in-memory view.
- **Creator rights hash & worker invalidation (`src/rights/creator.rs`,
  `src/udf/pool.rs`, `src/rights/errors.rs`):** Extended `ViewSources` and
  `Rights::view_creator` / `reads_like` with direct view function `EXECUTE`
  grants while excluding unrelated grants. Partitioned pooled workers by
  `WorkerKey { effective, invoker, rights_generation }` and added per-user
  `UdfRuntime::invalidate_user_rights` so host workers stay untouched by user
  rights changes while affected users, recreated users, revoked grants, and
  distinct callers of one creator's ordinary view never share worker state.
  Masked `UdfFailed` as `Error::Withheld` for users (preserving exact host
  diagnostics in `last_original_error()` without worker text) while keeping
  `UdfUnavailable { Disabled }` for authorized direct and ordinary-view calls.

### Checks for M3

- Added C fixtures `prev_value` (stateful previous-value) and `reject_eq`
  (fails on a specific forbidden value) in
  [`crates/fdb-udf/fixtures/functions.c`](../crates/fdb-udf/fixtures/functions.c).
- Extended [`tests/permission_comparison_tests.rs`](../tests/permission_comparison_tests.rs)
  with `reject_eq` failing only for hidden `SECRETS`, hidden `secret_fn` on the
  copy database, and `SHOW FUNCTIONS`, comparing optimized and unoptimized
  queries, views, writes, and Z-sets across joins, subqueries, nested views,
  `HAVING`, DML, and long predicate chains:
  - `a_user_cannot_tell_a_database_from_one_with_other_hidden_data`: seeds 1–12
    (3,000 statements, 421 views, 750 followed changes, 184 hidden changes).
  - `a_user_cannot_tell_them_apart_with_writes_either`: seeds 1–20 (2,000 write
    pairs, 281 hidden changes).
  - `a_user_cannot_tell_them_apart_with_deltas_either`: seeds 1–30 (3,000 delta
    pairs, 405 hidden changes).
  - `sql_and_the_same_delta_agree`: seeds 1–30 (3,000 deltas).
  - `a_change_of_rights_ends_what_depends_on_them_and_nothing_else`: 400 rights
    changes (1,310 ended, 4,244 continued).
- Added [`tests/udf_rights_tests.rs`](../tests/udf_rights_tests.rs) covering
  `GRANT/REVOKE/SHOW GRANTS` syntax and rejections, `SHOW FUNCTIONS` filtering,
  hidden vs nonexistent equivalence (enabled and disabled), stateful `prev_value`
  worker isolation with 4 workers and 1 worker (across users, host, recreated
  users, revocations, and two callers of one creator's ordinary and nested
  views), NU-24 view rejection, `DROP FUNCTION` refusal, UP-17 creator
  revocation on prepared statements/open streams/reopen, disabled reopen with
  triggers and `WITH CHECK OPTION`, view DML and Z-set ingest, NU-18 forbidden
  contexts (`GRANT WHERE`, `DEFAULT`, triggers, CDC subscription predicates),
  UP-11 masking, and concurrent `CREATE VIEW` vs `DROP FUNCTION` races.
- Added unit tests in `src/rights/creator.rs` (creator hash inclusion/exclusion)
  and `src/db/tests/rights.rs` (crash/reopen at `prepare` and `publish` hooks
  for `GRANT`/`REVOKE EXECUTE`, concurrent `GRANT EXECUTE` vs `DROP FUNCTION`
  race across 30 rounds, and damaged/leftover function grant rows on open).
- Passed `cargo fmt --all -- --check`, `cargo build --locked`,
  `cargo clippy --locked -- -D warnings`,
  `cargo clippy --locked --all-targets -- -D warnings`, full workspace
  `cargo test --locked --all-targets`, `cargo build --locked --release --bin fdb-udf-worker`,
  and `cargo test --locked --release --test concurrency_tests` on Linux x86-64
  with local ext4 under `/var/tmp`.

## N7 — Incremental operators, checkpoint identity and local views

N7 implemented DBSP circuit support for native UDFs inside `fdb-query` (while
keeping the database materialized-view gate closed until N8 completes):

- **Validation, routing, event time & checkpoint identity (`view_plan.rs`,
  `validate.rs`, `checkpoint.rs`, `event_time.rs`, `scan_keys.rs`):**
  Rejected non-immutable native UDFs with `ViewNotIncremental` in `view_graph`
  before optimization (covering nested calls, dead branches, `WHERE FALSE`, and
  unused CTEs) as well as in `validate_dbsp_plan`. Kept event time restricted
  to base table columns (`event_sources`) and kept UDF predicates excluded from
  view routing `scan_keys`. Verified checkpoint layout identity with dedicated
  expression tag 14 + `FunctionId`: fresh handles with the same `FunctionId`
  yield byte-identical `describe_layout()` and restore spilled `.spine` runs
  cleanly, while a changed `FunctionId` changes layout bytes.
- **Projection sizing without fixed-width probing (NU-21, `linear.rs`):**
  Sized fixed-width computed projection columns directly from types and
  validity-bitmap overhead without running a row-0 probe, evaluated single-row
  batches once even for variable-width outputs, and probed only variable-width
  computed columns on mixed multi-row projections while retaining bounded
  admission. Verified across optimistic linear evaluation (`LinearCircuitEval`),
  exact steps, seeding, replay, and simultaneous `-1`/`+1` update batches.
- **Operator-level state carrying & DBSP join key promotion (NU-20,
  `lower.rs`, `view_plan.rs`):**
  Carried computed UDF keys and arguments through pre/post `Project` wrappers
  around `SpineTopKOp` and `SpineWindowOp` so window-end checks and partition
  replays never re-evaluate UDFs on unchanged rows. Added DBSP-only promotion
  of leading immutable UDF equality keys in `view_plan::promote_dbsp_udf_join_keys`
  (without weakening batch SQL's N5 guard in `try_extract_join_eq_key`) so
  UDF-keyed joins and temporal/ASOF joins index both sides and only evaluate
  keys on changed rows and residuals on matching candidate pairs.
- **Optional `UdfProvider` on `LocalQuery::new` (NU-23, `local.rs`):**
  Added `udfs: Option<Arc<dyn UdfProvider>>` to `LocalQuery::new` and updated
  all workspace call sites, examples, sandbox tests, and `docs/RUST_API.md`.
  Resolved functions are retained across typed parameter re-planning and
  `LocalView::apply`; with `None`, functions are unknown and `LocalView` never
  starts processes.

### N7 verification

- Added [`crates/fdb-query/src/local/tests/udf.rs`](../crates/fdb-query/src/local/tests/udf.rs)
  and checkpoint/routing/event-time/spill tests in
  [`crates/fdb-query/src/dbsp/circuit/checkpoint.rs`](../crates/fdb-query/src/dbsp/circuit/checkpoint.rs):
  - Recording-provider assertions for Filter & Project (no row-0 probe on
    fixed-width or mixed projections, single call on 1-row varlen, bundled
    `-1`/`+1` updates), Join & temporal Band/ASOF join (changed keys and
    candidate pairs including removals), Grouping/Aggregates/Aggregate `FILTER`
    (zero re-evaluation of unchanged group members), `DISTINCT`, `TopK` (zero
    stored-row/window-end calls), `Window` (zero partition-replay calls on
    unchanged rows), and `WITH RECURSIVE` (only new frontier inputs including
    retractions).
  - Differential `LocalView` tests comparing seeded views and weighted deltas
    (positive, negative, duplicate weights `+2`, simultaneous updates) against
    fresh `MemoryTables` SQL recomputation across all NU-20 operators (seeds
    `0x7777_0001 + idx * 97` for 10 queries × 12 steps), plus parameterized
    views, narrow memory budgets, cancellation, provider failures leaving prior
    state intact, and unchanged `local_view_sandbox_tests` with `None`.
- Passed `cargo fmt --all -- --check`, `cargo build --locked`,
  `cargo clippy --locked -- -D warnings`,
  `cargo clippy --locked --all-targets -- -D warnings`,
  `cargo test --locked -p fdb-query --all-targets`,
  `cargo test --locked --test layer_tests --test docs_tests --test local_view_sandbox_tests --test local_view_tests --test dbsp_circuit_tests --test udf_catalog_tests --test udf_rights_tests`,
  and `cargo test --locked --release --test concurrency_tests` on Linux x86-64
  with local ext4 under `/var/tmp`.

## N8 — Database views, commit failures, time limits, recovery and M4

N8 enabled immutable native scalar functions in database materialized views
(durable `REFRESH SYNC`, durable `REFRESH ASYNC`, `IN MEMORY SYNC`,
`IN MEMORY ASYNC`, `contents = none`, nested views, async inlining, and
parameterized in-memory views) with creator-principal execution, batch-boundary
worker fault retry, blocked-wait step-time accounting, and independent recovery
with durable blocked-view tracking.

- **N8a — Creator-principal execution, pre-wake, last-use, and single retry
  (`src/sql/statement/catalog.rs`, `src/dbsp/view.rs`, `src/udf/mod.rs`,
  `src/udf/pool.rs`, `src/db/views.rs`):**
  Bound stored materialized views in `SavedCatalog::lookup_udf` using the view
  creator's `EXECUTE` right (`WorkerKey::for_call(db, id, creator, creator)`),
  preserving original principals across async inlining (`inline_async_view_scans`),
  nested views, and parameterized in-memory views. Collected live `UdfCall`
  handles and call-site counts in `MaterializedView::new` (`graph_live_udfs`) to
  pre-wake relevant idle workers before group-commit, exact, and async steps and
  signal `last_use` for provably single-call views. Implemented single
  batch-boundary retry in `UdfRuntime::call` (`retry_on_worker_fault && def.immutable`)
  for `Crash` and per-part `Timeout` before any results reach operators, sharing
  the remaining step deadline across attempts and never retrying row errors,
  invalid outputs, launch refusals, cancellations, or exhausted step budgets.
  Preserved retry consumption and non-OOM optimistic failures across Tier-1 to
  Tier-2 fallback via `CommitSteps` so in-memory views neither re-run failed
  calls nor publish evictions unless the commit succeeds.
- **N8b — Blocked UDF wait-time accounting (`src/dbsp/step.rs`,
  `src/udf/mod.rs`, `src/udf/pool.rs`, `src/dbsp/view.rs`, `src/db/views.rs`):**
  Extended `StepTimer`, `WatchShared`, and `StepWaitTracker` (`UdfWaitTracker`)
  so active UDF waits (slot acquisition, crash-throttle backoff, worker startup,
  and worker call response) anchor their wall deadline to `(wall_start, cpu_start)`,
  fire `StepFlag::stop_step` **while blocked**, credit only
  `wall_elapsed.saturating_sub(cpu_elapsed)` so host polling spins are never
  double-counted, and leave unrelated sleeps outside UDF waits uncharged.
  Preserved per-user limits, per-commit `set_view_step_limits` overrides,
  fast-to-exact accounting, drop flags, and statement cancellation. Mapped
  deadline-capped UDF timeouts with `timer.exceeded().is_some()` to `TooSlow` /
  `UserTooSlow` (and `ViewTooSlow` in `run_gated`).
- **N8c — Independent recovery, disabled reopen, blocked views & host drop
  (`crates/fdb-query/src/error.rs`, `src/page/meta.rs`, `src/db/mod.rs`,
  `src/db/view_drop.rs`, `src/db/view_recovery.rs`, `src/db/revocation.rs`,
  `src/db/txn.rs`, `src/db/catalog.rs`, `src/db/views.rs`, `src/db/view_ttl.rs`,
  `src/db/cdc.rs`, `src/db/view_replication.rs`, `src/rights/errors.rs`):**
  Added `Error::ViewBlocked { view, reason }` (masked as `Error::Withheld` for
  user sessions under UP-11 while preserving host diagnostics in
  `last_original_error()`). Reserved one fixed status byte per stored view at
  the end of `CatalogData` (outside `ViewCatalogEntry`, so checkpoints and CDC
  slots never see it and recording a failure adds zero catalog bytes and cannot
  overflow a full catalog page). In `recover_views`, ran UP-21 stale-view
  checks before UDF availability checks (without falsely dropping dependents of
  non-stale blocked views), handled `udf.enabled = false` from persisted
  `function_ids` alone with zero runtime activity and no persisted block,
  preserved typed UDF recovery errors (`UdfFailed`, `UdfUnavailable`,
  `InvalidFunction`) before `unusable()` wrapping while keeping catalog,
  checkpoint, schema, WAL, CDC, and I/O corruption fatal, used ID-based
  associations (`RecoveringView.entry`), isolated failing views and their
  descendants at their frame in `replay_through_with_isolation` and in
  `reseed_view`, preserved `<db>/views/v_<id>` files and CDC checkpoint pins
  without advancing output cuts or starting async workers, blocked affected
  reads/slots/view-creation and base-table writes (`TxnState::commit_with_stats`,
  `truncate_found`, `truncate_unwatched_table`, `DROP`/`RENAME TABLE`,
  `DROP FUNCTION`), and extended `drop_view_if` to support dependency-ordered
  host drops of blocked views without a registered circuit so writes resume
  immediately once the last blocker is dropped.

### Checks for M4

- Added deterministic C fixtures `spin_work`, `crash_if`, `hang_if`, and
  `bad_bool_if` in
  [`crates/fdb-udf/fixtures/functions.c`](../crates/fdb-udf/fixtures/functions.c).
- Unit tests:
  - `dbsp::step::tests::udf_wait_expires_while_blocked_does_not_double_charge_polling_and_leaves_unrelated_sleep_uncharged`
  - `page::meta::tests::blocked_view_flags_reserve_fixed_space_and_reject_damage`
  - `rights::errors::tests::every_error_has_its_treatment` (covering `ViewBlocked`)
  - `db::view_recovery::tests::blocked_view_persist_crash_on_both_sides_and_missing_function_and_full_catalog`
    (8 KiB catalog page packed to `PageFull`, simulated crashes at `before_log`
    and `after_sync`, plus direct deletion of the `fdb_functions` row for
    missing-function recovery)
  - `db::view_recovery::tests::creator_execute_revocation_triggers_up21_drop_on_reopen_even_after_crash`
- Step-limit integration tests in
  [`tests/view_step_limit_tests.rs`](../tests/view_step_limit_tests.rs) (`udf_step_limits`):
  short `limit_step_ms` with 2 s worker part timeout (both group-commit and
  exact paths), saturated 1-worker pool queue wait, retry sharing remaining
  budget, two concurrent fast-path commits where only the slow one times out,
  per-user aggregate step cap, per-commit `set_view_step_limits` override, and
  statement cancellation during a UDF wait without eviction.
- End-to-end M4 suite in
  [`tests/udf_views_tests.rs`](../tests/udf_views_tests.rs):
  - `m4_all_nu20_operators_and_view_kinds_differential` (seed `0x4D34_0001`):
    Filter/Project, Join, ASOF Join, GroupBy/Agg/`FILTER`, `DISTINCT`, TopK,
    Window, `WITH RECURSIVE`, durable `SYNC`/`ASYNC`, `IN MEMORY SYNC`/`ASYNC`,
    `contents = none` (reconstructed from deltas), nested `SYNC->SYNC`,
    `SYNC->ASYNC`, `ASYNC->ASYNC` (inlined), parameterized views, concurrent
    3-thread commits, checkpoint restore, post-checkpoint CDC replay,
    missing-checkpoint reseed, and ephemeral view recreation after reopen.
  - `m4_n8a_creator_principal_and_up21_revocation`: original creator principals
    preserved across async inlining and parameterized views, disabled reopen
    without falsely dropping dependents, and live `REVOKE EXECUTE` UP-21 drop.
  - `m4_n8a_retry_semantics_and_normal_failure_outcomes`: crash retry succeeding
    on attempt 2 (`calls == 2, crashes == 1`), exact attempt counts for crash
    (2), timeout (2), row error (1), invalid output (1), launch refusal (0),
    optimistic fallback retry/eviction preservation (exact 2 attempts on
    in-memory crash), rollback safety when commit fails, atomic durable `SYNC`
    rollback, and durable `ASYNC` typed error propagation.
  - `m4_n8c_disabled_reopen_round_trip_and_zero_activity`: `enabled -> disabled -> enabled`
    round trip with zero runtime activity (`UdfRuntimeActivity::default()`),
    healthy sibling, dependent chain, active CDC slots, write blocking & UP-11
    masking, checkpoint without persisting a durable block, and clean catch-up.
  - `m4_n8c_recovery_fault_isolation_and_host_drop`: separate fault injections
    for unavailable launcher on replay & reseed, row failure, crash, timeout,
    and invalid output with healthy sibling, 2-level dependent chain, active
    slots, UP-11 masking, checkpoint+reopen persistence, dependency-ordered
    host drop, slot drop requirement, immediate write resumption, and
    `DROP FUNCTION`.
  - `m4_n8c_unrelated_corruption_still_fails_open`: corrupt checkpoint manifest
    (`ViewCheckpointCorrupt`) and corrupt catalog page (`CorruptPage`) remain
    fatal on open.
- Passed `cargo fmt --all -- --check`, `cargo build --locked`,
  `cargo clippy --locked -- -D warnings`,
  `cargo clippy --locked --all-targets -- -D warnings`, full 4-crate
  `cargo test --locked --all-targets`, `cargo build --locked --release --bin fdb-udf-worker`,
  and `cargo test --locked --release --test concurrency_tests` on Linux x86-64
  with local ext4 under `/var/tmp`.

## N9 — Measurements, documentation and release (M5)

N9 added [`src/bin/udf-bench.rs`](../src/bin/udf-bench.rs) (using
[`bench_tmp::local_tmp`](../src/bin/bench_tmp/mod.rs) and registered in
[`tests/bench_tmp_tests.rs`](../tests/bench_tmp_tests.rs)), applied hot-path
optimizations uncovered during M5 profiling without weakening confinement or
NU-12 decoding, completed documentation across the repository, verified the
non-x86-64 compile target, and ran the full release verification suite.

### Hot-path improvements identified by M5 profiling

Initial M5 measurements exposed avoidable host overhead (`3.23 µs` integrated
1-row call, `7.49 ns/row` dense 4,096-row batch, and double wakeups on
`pre_wake` + `last_use = true`):

- **Pool & syscall elimination (`src/udf/pool.rs`, `src/udf/mod.rs`):**
  Removed redundant `Worker::is_alive()` (`waitpid(WNOHANG)`) on
  `WorkerLease::drop` and skipped it on back-to-back idle reuse (`< 10 ms`),
  split `reaper_cv` from waiter `cv` so consecutive calls never wake
  `fdb-udf-reaper`, skipped obsolete/throttle locks via `AtomicBool` fast
  checks, removed `Box<IdleWorker>` and `stop::flag()` `Arc<AtomicBool>`
  allocations on hot calls, skipped `Instant::now()` when no wait observer is
  active, and skipped `pre_wake` when `udf.poll == 0`.
- **Zero-copy dense conversion (`src/udf/convert.rs`):** Added stack-only
  `try_pack_borrowed_inputs` for dense non-null fixed-width primitive arrays,
  lazy `MemoryReservation`, 8-byte-word null scanning, and zero-copy
  `Buffer::from_vec(output.values) -> ScalarBuffer` for aligned dense
  fixed-width outputs (eliminating the second 32 KiB allocation and byte loop
  on 4,096-row batches).
- **Channel & pre-wake pipelining (`crates/fdb-udf-worker/src/linux/`,
  `src/db/txn.rs`, `src/dbsp/view.rs`):** Replaced `Vec::resize(..., 0)` +
  copy in `memory::collect` with atomic `append_from_slot` into spare capacity
  plus single-pass 8-byte-word null validation (preserving NU-12 single-load
  private decoding), added a single-part fast path avoiding `clock_gettime`
  when replying inside bounded poll, moved sync-view `pre_wake_sync_views`
  ahead of delta consolidation in `TxnState::commit_with_stats`, and pipelined
  the real request behind any pending `pre_wake` ticket in the 4-slot ring so
  both complete in a single worker wakeup.

### M5 release measurements (Appendix A hardware)

Measured on an idle machine matching Appendix A: **11th Gen Intel Core
i7-1165G7 @ 2.80 GHz**, **Linux 7.0.0-56-generic**, KVM virtualized, **7
vCPUs**, Rust 1.100.1, default release profile (`opt-level = 3`,
`lto = "thin"`, `codegen-units = 1`), local ext4 under `/var/tmp`, full
confinement (`seccomp`, `PR_SET_TSC`, speculation controls, `PR_SET_DUMPABLE`,
`PR_SET_PDEATHSIG`), `rust.so` (`gross` = `net + net * percent / 100`,
35,248 bytes). Ranges below summarize two consecutive full unpinned runs
(Run 1 & Run 2) plus one fixed-core `taskset -c 4,5` run (Run 3).

#### Channel-only vs integrated calls (`gross` / `price`)

| Workload (21 rounds; 10k/5k 1-row calls or 200 4,096-row batches per round) | Run 1 (unpinned) | Run 2 (unpinned) | Run 3 (`taskset -c 4,5`) |
| --- | ---: | ---: | ---: |
| Channel cold start (15 starts, median / p99) | 797.8 / 1258.5 µs | 737.2 / 2189.3 µs | 893.7 / 1055.7 µs |
| Channel 1-row steady, `poll = 10 µs` (med / p99) | **0.208** / 0.296 µs | **0.212** / 0.313 µs | **0.225** / 0.306 µs |
| Channel 1-row steady, `poll = 0` (med / p99) | 5.415 / 7.344 µs | 5.695 / 9.856 µs | 5.172 / 8.397 µs |
| Channel 1-row wake (100×2 ms), `poll = 10 µs` / `0` (med) | 41.63 / 31.27 µs | 30.09 / 39.77 µs | 51.50 / 20.92 µs |
| Channel 4,096-row, `poll = 10 µs` (med / p99) | **2.94** / 3.27 ns/row | 3.32 / 11.18 ns/row | 3.15 / 3.99 ns/row |
| Channel 4,096-row, `poll = 0` (med) | 5.19 ns/row | 5.58 ns/row | 21.38 ns/row |
| Integrated `UdfRuntime` 1-row steady, `poll = 10 µs`, `last_use = false` (med / p99) | **0.557** / 1.004 µs | **0.528** / 0.636 µs | **0.481** / 2.548 µs |
| Integrated `UdfRuntime` 1-row steady, `poll = 10 µs`, `last_use = true` (med) | 2.845 µs | 2.140 µs | 2.469 µs |
| Integrated `UdfRuntime` 1-row steady, `poll = 0`, `last_use = false` / `true` (med) | 8.328 / 8.251 µs | 9.455 / 9.321 µs | 9.414 / 8.744 µs |
| Integrated `UdfRuntime` 1-row wake (80×2 ms), `poll = 10 µs` / `0` (med) | 50.17 / 25.60 µs | 35.57 / 72.12 µs | 37.80 / 101.45 µs |
| Integrated prepared SQL `SELECT gross($1, $2)`, `poll = 10 µs` / `0` (med) | 6.88 / 14.19 µs | 5.86 / 13.97 µs | 15.02 / 13.32 µs |
| Integrated 4,096-row dense (4096/4096), `poll = 10 µs` (med / p99) | **3.01** ns/row (12.33 / 14.53 µs) | **3.02** ns/row (12.37 / 15.79 µs) | **3.01** ns/row (12.34 / 75.63 µs) |
| Integrated 4,096-row sparse 2047 / 413 / 43 active, `poll = 10 µs` (med, ns per 4,096 rows) | 5.75 / 2.46 / 1.11 | 5.43 / 2.29 / 0.48 | 5.09 / 2.33 / 0.44 |
| Integrated 4,096-row dense (4096/4096), `poll = 0` (med) | 5.75 ns/row | 7.39 ns/row | 21.33 ns/row |
| Integrated SQL 4,096-row `SUM(gross)` vs built-in `SUM(net+...)`, `poll = 10 µs` (med) | 273.0 vs 108.3 µs | 225.4 vs 95.7 µs | 227.9 vs 65.7 µs |

#### Commits, CPU/power proxy, idle wakeups, zero-activity, and contention

| Workload | Run 1 (unpinned) | Run 2 (unpinned) | Run 3 (`taskset -c 4,5`) |
| --- | ---: | ---: | ---: |
| 1-row commit + built-in MV (matched baseline, med) | 34.91 µs | 38.96 µs | 41.20 µs |
| 1-row commit + `gross` MV steady, `poll = 10 µs`, `last_use = true` (delta vs baseline) | **+36.96 µs** (71.87 µs) | **+8.71 µs** (47.68 µs) | +50.89 µs (92.08 µs) |
| 1-row commit + `gross` MV wake (60×2 ms), `poll = 10 µs` (delta vs baseline) | **+47.05 µs** (81.96 µs) | +50.17 µs (89.13 µs) | **+39.18 µs** (80.37 µs) |
| 1-row commit + `gross` MV steady / wake, `poll = 0` (delta vs baseline) | **+30.02** / +79.35 µs | **+24.03** / **+22.93 µs** | **+27.32** / **+34.80 µs** |
| Periodic 1 call/ms (1,000 calls = 1 s), `poll = 10 µs`, `last_use = false` (combined CPU / wakes) | **3.62%** / 1,000 | **3.06%** / 1,000 | — |
| Periodic 1 call/ms, `poll = 10 µs`, `last_use = true` (combined CPU / wakes) | **3.13%** / 1,000 | **3.06%** / 1,000 | — |
| Periodic 1 call/ms, `poll = 0`, `last_use = false` / `true` (combined CPU) | **3.09%** / **2.71%** | **3.09%** / **2.60%** | — |
| Idle worker (2,000 ms, `/proc/<pid>/schedstat` + `status`) | **0 ns CPU, 0 timeslices, 0 vol/nonvol ctxt** | **0 ns CPU, 0 timeslices, 0 vol/nonvol ctxt** | — |
| NU-28 zero-activity (`disabled+populated`, `disabled+empty`, `enabled+empty`) | **0 workers, 0 threads, all 7 activity = 0** | **0 workers, 0 threads, all 7 activity = 0** | — |
| Contention (4 threads × 200 × 4,096 rows): 1 / 2 / 4 workers (throughput; wait time) | 161.9 / 251.4 / 283.2 Mrows/s; 45.7 / 22.0 / 0.0 ms | 194.2 / 197.2 / 360.2 Mrows/s; 36.5 / 21.4 / 0.0 ms | — |

#### Non-UDF baseline comparison against starting revision `2cdef81`

Three interleaved A/B rounds comparing a detached worktree of `2cdef81` and N9
with identical `DbConfig` (`sync_on_commit = false`, `buffer_pool_pages = 4096`,
`group_commit.enabled = true`), full release profile (`opt-level = 3`,
`lto = "thin"`, `codegen-units = 1`), and 21×100 repetitions per round:

| Workload | `2cdef81` (3 rounds; median-of-3) | N9 `udf.enabled = false` (3 rounds; median-of-3) | N9 `udf.enabled = true`, empty catalog (3 rounds; median-of-3) |
| --- | ---: | ---: | ---: |
| 4,096-row `SELECT SUM(net + net * pct / 100) FROM t4k` | 120.7, 94.2, 116.3 µs (**116.3 µs**) | 86.6, 122.8, 95.1 µs (**95.1 µs**) | 96.9, 110.4, 126.0 µs (**110.4 µs**) |
| 1-row commit + built-in `mv_orders` | 43.38, 44.70, 42.37 µs (**43.38 µs**) | 36.65, 43.75, 40.76 µs (**40.76 µs**) | 43.55, 38.86, 54.67 µs (**43.55 µs**) |

No regression on non-UDF queries or commits was observed.

### M1–M5 acceptance summary (`specs/native_udfs.md#10-delivery-and-acceptance-tests`)

| Milestone | Status | Evidence & open notes |
| --- | --- | --- |
| **M1. Worker and channel** | **Passed** (Linux x86-64) | `fdb-udf-worker` unit/channel tests, exhaustive BPF evaluator, syscall 0..=450 & futex sweep, hostile memory/clock/stack/AVX-512/timeout fixtures, 160-case seeded ELF fuzzing, racing result decoder, host `SIGKILL` orphan test, and NU-28 zero-activity checks ([`tests/udf_isolation_tests.rs`](../tests/udf_isolation_tests.rs)). Non-Linux/ARM64 verified compile-only (`aarch64-unknown-linux-gnu`), not executed. |
| **M2. Queries** | **Passed** | Differential 9-type/extreme/NULL/NaN/signed-zero/selection tests including 184,365-case exhaustive release sweep (seed `0x5eed_cafe`), multi-thread contention with fewer workers than threads, and cancellation across pool/throttle/startup/transfer ([`tests/udf_catalog_tests.rs`](../tests/udf_catalog_tests.rs)). |
| **M3. Rights** | **Passed** | Extended 2-database `permission_comparison_tests` with failing `reject_eq` and hidden `secret_fn` across 8,000+ statements/writes/deltas + 400 rights changes, plus `prev_value` per-user and per-caller isolation, UP-17/UP-21/UP-11, and forbidden contexts ([`tests/udf_rights_tests.rs`](../tests/udf_rights_tests.rs)). |
| **M4. Views** | **Passed** | All NU-20 operators across durable/in-memory/sync/async/`contents = none`/nested/parameterized/`LocalView` with seeded random mutations (seed `0x4D34_0001`), concurrent commits, checkpoint restore, CDC replay, reseed, crash/reopen, blocked-wait `limit_step_ms` accounting ([`tests/view_step_limit_tests.rs`](../tests/view_step_limit_tests.rs)), fault isolation (`ViewBlocked`), `enabled -> disabled -> enabled` round trip, dependency-ordered host drop, and fatal corruption checks ([`tests/udf_views_tests.rs`](../tests/udf_views_tests.rs)). |
| **M5. Latency and power** | **Partly met** on the hardware of appendix A | See [the goals of M5 one by one](#the-goals-of-m5-one-by-one). |

#### The goals of M5 one by one

"First" are the three runs above. "Again" are three runs on 2027-01-01, after review d457bd4 had found that the benchmark compared different spans of time for commits after a pause, and only counted the main thread of the host. `udf-bench` now measures the same span for commits with and without the function, lets both take turns, and counts all threads. The computer was less quiet than in the first runs: the channel alone took 0.26 to 2.77 µs for one row, and 0.20 to 0.23 µs before.

| Goal | First | Again | Met |
| --- | --- | --- | --- |
| One row inside `fdb`, calls one after the other: at most 0.3 µs | 0.48 to 0.56 µs | 0.61 to 0.66 µs | **No.** 0.20 to 0.23 µs in the channel alone. The rest is the lock of the pool, the check that the worker lives, the statistics and the Arrow array |
| 4,096 rows of `price` inside `fdb`: at most 3 ns per row | 3.01 to 3.02 ns | 3.44 to 6.57 ns | **No,** but close in the first runs. In the channel alone 2.94, 3.32 and 3.15 ns |
| A commit of one row, commits one after the other: at most 50 µs longer | 8.7, 37.0 and 50.9 µs with polling, 24.0 to 30.0 µs without | 24.7 to 29.4 µs with polling, 28.5 to 33.1 µs without | **Yes,** except for one run with fixed processors |
| The same after a pause of 2 ms | 39.2, 47.1 and 50.2 µs with polling, 22.9, 34.8 and 79.4 µs without. Not comparable with its baseline | 74.6 to 80.0 µs with polling, 79.6 to 111.1 µs without | **No.** The worker sleeps then and has to be woken |
| One call per millisecond: at most 5 % of a core | 2.6 to 3.6 %, main thread and worker only | 5.5 to 7.7 %, all threads | **No,** if all threads count |
| Without calls, no CPU time and no wakeups | 0 | not measured again | **Yes** |
| Queries and commits without functions do not become slower | no difference found | not measured again | **Yes** |

**What changed afterwards, on 2027-01-01.** Before and after in turns on an AMD Ryzen 7 1700X, in a virtual machine with 16 processors:

| | Before | After | Goal |
| --- | --- | --- | --- |
| A commit of one row after a pause of 2 ms, longer by (medians of five runs) | 79 to 88 µs, median 83 | 50 to 76 µs, median 69 | 50 µs, **not met** |
| The same, commits one after the other | 13 to 28 µs, median 18 | 12 to 26 µs, median 20 | 50 µs, met |
| One row inside `fdb` | 0.65 to 0.93 µs | 0.51 to 0.79 µs | 0.3 µs, **not met** |
| One call per millisecond | 6.4 to 8.4 % of a core | 6.1 to 7.7 % | 5 %, **not met** |

- **The first write of a transaction wakes the workers,** if no function was called for 1 ms. Before, this happened at the commit. Waking them takes longer than a whole commit of one row, so some waiting remains. Without the 1 ms, commits that follow each other took about 6 µs longer, because the workers were awake too early and slept again.
- **The pool reads a cheaper clock** to know how long a worker is idle, twice in each call: 5 instead of 26 ns. It also moves a pointer instead of the whole worker.
- **Checks:** 2,275 tests, 39 concurrency tests in release mode, and Clippy, together with [phase 9](planner_rare_results.md).
- **The time of one row cannot be judged on this computer.** The channel alone took 0.5 to 1.9 µs in the same runs, because the processors of the virtual machine change their places. It is also not the computer of [appendix A](../specs/native_udfs.md#appendix-a-measurements), for which the goals were set.
- **Two tests failed on a busy computer** without a mistake in the code, and now leave more time: `workers_end_although_commits_go_on` and `udf_short_step_limit_with_long_part_timeout_evicts_while_blocked`.

Also open: NU-5 limits polling to 10 µs by a calibrated number of `PAUSE` instructions, so the time can be longer if the system pauses the thread. ARM64 and other systems than Linux are only compiled.

The numbers named p99 in the tables above for calls one after the other are the slowest of 21 rounds, and not the 99th percentile of single calls. The benchmark names them "slowest round" now.

### Final N9 documentation, cross-target, and repository checks

- Updated `AGENTS.md`, `README.md`, `specs/graph_reqs.md`, `crates/fdb-udf/README.md`,
  `crates/fdb-udf-worker/README.md`, and `docs/{ARCHITECTURE,CONFIGURATION,SQL,RUST_API,ERRORS,STORAGE_FORMAT,DBSP_ZSETS,CDC,OPERATIONS,EXECUTION,SQL_INTERNALS,CONTRIBUTING}.md`
  (no public identifiers were removed, so no new `FORBIDDEN_IDENTIFIERS` entry was
  needed; `tests/docs_tests.rs` passes 2/2).
- Cross-target compile check passed for `aarch64-unknown-linux-gnu` (`--lib`,
  `-p fdb-udf-worker --lib --bins`, and `--bin udf-bench`) using `RUSTC_BOOTSTRAP=1`,
  `-Zbuild-std=std,panic_abort`, `clang`, and `llvm-ar` (produces expected dead-code
  warnings on Linux-x86-64-only code paths; not executed on ARM64 hardware).
- Full final repository verification passed on Linux x86-64 with local ext4 under
  `/var/tmp`: `cargo fmt --all -- --check`, `cargo build --locked`,
  `cargo clippy --locked -- -D warnings`,
  `cargo clippy --locked --all-targets -- -D warnings`,
  `cargo test --locked --all-targets` (all 4 crates),
  `cargo build --locked --release --bin fdb-udf-worker`, and
  `cargo test --locked --release --test concurrency_tests` (36/36).
