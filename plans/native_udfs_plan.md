# Implementation plan for native scalar functions

- **Specification** — [Native UDFs](../specs/native_udfs.md), D1–D14, NU-1–NU-28 and M1–M5
- **Starting point** — `2cdef81` (the specification on top of `77c7afb`)
- **Status** — N1–N9 and M1–M4 are implemented and verified. M5 is implemented, but only some of its
  goals are met: [the results](native_udfs_results.md#the-goals-of-m5-one-by-one) list each of them. Missed
  are those for a single row, for the time per row, for commits after a pause, and for the CPU time of
  one call per millisecond.

## 1. Delivery order

| Phase | Deliverable | Requirements | Depends on |
| --- | --- | --- | --- |
| N1 | V1 batch contract, author crate and query interfaces | §4.1, NU-7, 9, 10, 23, §8 | — |
| N2 | Isolated worker, loader and channel for one worker | NU-2–5, 8–13 | N1 |
| N3 | Per-open opt-in, lazy worker pool, cancellation, accounting and isolation tests | NU-1, 4–6, 12–13, 28, §8, **M1** | N2 |
| N4 | Durable function catalog, host API and SQL administration | NU-3, 14–15, 28 | N3 |
| N5 | Binding, optimizer rules and vectorized query execution | NU-5, 7–10, 12, 15, 17–18, 28, **M2** | N1, N4 |
| N6 | EXECUTE, creator rights, ordinary views and invalidation | NU-1, 15–18, 24, **M3** | N5 |
| N7 | Incremental operators, checkpoint identity and local views | NU-19–24 | N5 |
| N8 | Database views, commit failure, time limits and recovery | NU-5, 15–16, 19–22, 24–28, **M4** | N6, N7 |
| N9 | Latency, idle cost, documentation and release checks | NU-5, 8–9, 22, 28, §§8–11, **M5** | N8 |

Keep each phase buildable and split large phases at their numbered steps. N5 exposes calls
only to the host. N6 enables authorized users and ordinary views. Keep UDFs out of database
materialized views until **both** commit and reopen semantics pass N8. Exercise N7 through
`fdb-query`, a test provider and `LocalView` while that gate is closed. Test refusal in each
intermediate build, including indirect calls through other views.

Measure the channel at N2, the integrated evaluator at N5 and commits at N8. Record a
release baseline without UDFs at the starting revision before changing hot paths. Appendix A
reports prototypes. Only the integrated measurements in N9 establish M5.

## 2. Boundaries and decisions to settle early

Keep the decisions in [§2](../specs/native_udfs.md#2-decisions). The following are proposed
implementation choices where the spec leaves details open. Validate them in the named phase.

| Question | Proposed resolution and test |
| --- | --- |
| How do variable-length values fit? (N1–N2) | Specify byte capacities separately from the 512-row ceiling. Bound and charge both directions. Split on input bytes as well as rows, support a single large value within the documented budget and reject overflow before publication. Define the output-capacity failure in both author interfaces. Never replay a volatile call to grow a buffer. |
| How does the worker know when to sleep? (N2) | CPU clock reads are disabled. Calibrate a conservative, finite `PAUSE` count before confinement, pass it in trusted startup data and measure the actual poll interval and its spread. Zero skips the loop. The host owns elapsed-time enforcement independent of worker progress. Test the 10 µs bound on the target machine before accepting this design. |
| What identifies a worker? (N3, N6) | Include the database instance, permanent function ID, effective principal and rights generation. Separate host and user. For creator-bound ordinary views also partition by invoking principal so two callers cannot exchange remembered arguments via one creator. Retire obsolete workers and their mappings. A grant after revocation starts fresh. |
| Which calls can be retried? (N5, N8) | Carry an explicit execution context. For immutable view maintenance retry the entire failed logical batch once on crash or part timeout, in a fresh worker. Direct SQL gets the first failure. Never retry a reported row, invalid output, cancellation, exhausted step budget or launch refusal. Test exact attempt counts, including fast-path fallback. |
| How long does a failed recovered view stay blocked? (N8) | Follow NU-27’s “until the host drops it” across reopens. Persist a blocked root by view ID, derive its dependents from the catalog, and remove its marker with the drop. Test a second open with the worker available. Do not silently drop a definition or redirect it to a new function with the same name. |

**Trust boundary.** Only a worker may interpret the ELF file. A successful response proves
neither purity nor that the worker has gone to sleep. Test confinement, bounded resource
use and host memory safety separately from the correctness of output. A concurrent change
that leaves a well-formed private copy is indistinguishable from an arbitrary valid result.
For that case assert safe decoding and bounded work. Require rejection for malformed
copies. Document this distinction in the M1 results. Keep the spec’s residual risks about
CPU side effects, result disclosure and false `IMMUTABLE` promises.

## 3. N1 — V1 contracts and author tooling

1. Add `crates/fdb-udf` and `crates/fdb-udf-worker` to the workspace and default members in
   [Cargo.toml](../Cargo.toml). Update the lockfile. The worker package has a host library
   and the `fdb-udf-worker` binary. Keep loading and confinement in binary-only modules.
   The library takes plain column buffers, process handles and callbacks. The root crate
   adapts them to query types, cancellation and memory reservations. No dependency from
   `fdb-query` to either crate or to `fdb`. Keep FRT unchanged.
2. In `crates/fdb-query/src/exec/udf.rs` define the host-supplied lookup and batch call
   interfaces. A resolved function carries a stable ID, signature, result type, immutability
   and an `Arc` to a thread-safe implementation. Pass row count, typed arguments and active
   rows explicitly, including for constant arguments. Return an owned nullable result.
   Keep the interface usable by an in-process test provider without a database or OS calls.
   Add a recording provider that can report a chosen row and count calls and input lanes.
3. Add `UdfFailed`, `InvalidFunction` and `UdfUnavailable` in
   [error.rs](../crates/fdb-query/src/error.rs). Keep machine-readable failure categories
   through retry, recovery and cancellation. Render only host-derived names, fixed reasons
   and checked numbers. Update exhaustive matches in [rights errors](../src/rights/errors.rs),
   [ingest retries](../src/ingest/retry.rs) and [view errors](../src/dbsp/view.rs).
4. Write the C header and matching Rust `repr(C)` contract from §4.1. Use eight **pointer
   entries**, two per TEXT or BYTES argument. Specify alignment, offsets, lengths, null
   bytes, scratch lifetime, export selection, result capacity and the signed row status.
   Host and worker exchange offsets in the channel. Construct pointers only inside the
   worker. Reject lists and excess entries before launch.
5. Implement the dependency-free `no_std` author crate with `scalar!`, `batch!`, startup
   glue, resettable allocator and required memory routines. Build small Rust and C fixtures
   with the documented flags. Include fixed-width, text, bytes, nullable output, row failure
   and CPU variants. Make fixture and worker discovery deterministic in tests and installed
   builds. A library dependency alone does not install a sibling executable.

**Exit check.** Assert sizes, offsets and alignments on both sides. Test eight versus nine
entries, mixed signatures, allocator reset and exhaustion, empty strings, zero rows and
one row. Build the examples from source. Add `exec/udf.rs` and later `udf/` to
[the layer test](../tests/layer_tests.rs) as the files land. Keep its query dependency list
unchanged. Check that the author crate has no dependencies.

## 4. N2 — One worker and the channel

1. Implement `WorkerLauncher`, `WorkerHandles` and a process interface for observing exit,
   terminating and reaping. The default launcher runs the trusted sibling binary with
   `posix_spawn`, empty environment, only the three specified handles and no inherited
   database handles. Handle descriptor collisions, partial setup, failed startup and
   parent loss. Gate the implementation on Linux x86-64. Elsewhere build a stub returning
   `UdfUnavailable` while ordinary databases continue to work.
2. Follow NU-2 in order. Establish the host write mapping and `F_SEAL_FUTURE_WRITE`,
   map arguments read-only, map results and code, close handles, set `PR_SET_PDEATHSIG`
   and dump protections, disable CPU clock reads, request both speculation controls,
   then install the first seccomp filter. Check the parent-death setup race.
   Refuse startup if a required protection
   cannot be established. Bound the startup handshake as well as the call.
3. Only now parse the at-most-4-MiB ELF inside the worker. Validate architecture, all
   ranges, segments, permissions, relative relocations and the requested defined export.
   Reject dependencies, unsupported symbols and relocations, TLS, initializers and any
   writable executable mapping. Reserve function memory, finalize permissions and install
   the futex-only filter before any foreign instruction. Support a validation-only launch
   for creation. Report fixed statuses. A malformed file and a missing worker must
   produce distinct errors.
4. Implement four aligned slots in each of two mappings. Document the slot sequence,
   ownership, publish/observe ordering, wraparound and reuse. Keep row maps, counts,
   bounds and deadlines on the host. Pipeline up to four parts of at most 512 rows and
   retire in order. Fit the one-row header and up to 48 payload bytes in a cache line.
   Keep final-part and final-use hints distinct.
5. Treat every worker-writable byte as untrusted, including status and wake flags. Load
   atomically into private storage once, validate that copy and build owned columns.
   Check status and error indices, null and Boolean bytes, offset origins, monotonicity,
   bounds and UTF-8. Canonicalize result NaNs, preserve signed zero and leave the engine’s
   general float ordering alone. Ignore payload behind NULL. Document each unsafe block’s
   alignment, lifetime and NU-12 invariants. Never expose a borrowed result mapping.
6. Implement bounded polling followed by shared futex wait and wake on both sides.
   Recheck the sequence around sleep, tolerate spurious wakes, and bound host waits by
   the earliest outstanding deadline even when no wake arrives. Test immediate sleep
   after the last batch, pre-wake without evaluating a function and `poll = 0`.

**Exit check.** Run the same protocol tests against a deterministic channel peer and the
real worker. Force out-of-order observations, slot reuse, missing wakes, counter wrap,
cancellation and failure with four parts outstanding. Verify private results survive later
writes. Confirm invalid files never enter host parsing and no partial result escapes.

## 5. N3 — Lifecycle, limits and M1

1. Add `pub udf: UdfConfig` to [DbConfig](../src/db/mod.rs). Use `config.udf.enabled`
   as the sole switch, default `false`, fixed for that open. Keep it out of persisted
   metadata. Default to half the available cores, minimum one, 10 µs polling, 16 MiB
   function memory and 100 ms per part. Allow the last two overrides on `FunctionSpec`.
   In `src/udf/`, defer pool creation until an authorized use of a live definition.
   Check enablement and the definition ID before discovery, reservation or launch.
   Start the launcher thread with the pool and keep it alive until its workers are
   reaped. Make shutdown and later lazy recreation safe under concurrent requests.
   Use test definitions for M1 until N4 supplies the catalog.
2. Reserve function memory and shared mappings with `MemoryManager` before launch.
   Account for host staging and retained buffers. Keep charges until disposal. Bound
   concurrent starts and leases globally within the database, including validation.
   Reuse only a matching idle worker. Retire an incompatible idle worker when at capacity,
   or a one-worker pool can wait forever. Queue cancellable waiters fairly. Evaluate nested
   arguments before borrowing and release after one batch, including all error paths.
3. Integrate [stop.rs](../crates/fdb-query/src/exec/stop.rs) with pool waits, startup,
   backoff, packing, result collection and shutdown. On timeout, crash or abandoned
   in-flight work, discard partial data and retire the process before any reuse. Handle
   unsupported CPU instructions as `UdfFailed`. After three consecutive crashes throttle
   starts to at most one per second. Reap workers after one idle minute using a host
   deadline. Shut down and join without holding pool or catalog locks.
4. Extend `DatabaseStats` with calls, rows, starts, crashes and free-worker wait time.
   Define logical batch versus part and retry accounting. Verify conservation on errors
   and worker replacement. Keep process supervision independent of worker-written claims
   about idleness and progress.

**M1 exit check.** Use bounded subprocess tests on a supported local machine. Cover the
NU-2 syscall policy with exhaustive filter checks and isolated denial tests. Exercise
argument and code write protection, clock denial, stack exhaustion, non-return, damaged
files and racing results per §10. Verify the host can execute a known-good call after
each failure. Kill a disposable host and verify no child remains. Check resource release,
throttling, idle retirement, startup failure and a fake replacement launcher. Record any
unsupported protection as a missing test prerequisite, never a successful isolation run.
Test disabled with and without definitions, and enabled with none. Instrument discovery,
pool creation, threads, timers, mappings, memory reservations and launcher calls. Assert
zero activity in all three cases, including during ordinary queries, commits and close.

## 6. N4 — Durable catalog and host administration

1. Read [STORAGE_FORMAT.md](../docs/STORAGE_FORMAT.md) before editing persistence.
   Add `TableId::FUNCTIONS = TableId(TEMP_ID_BIT - 3)` to
   [types.rs](../crates/fdb-query/src/types.rs), extend `is_system`, lower the ceiling in
   [take_permanent_id](../src/db/catalog.rs) and update its boundary test. Check WAL
   recovery, vacuum, schema enumeration, CDC, inspection, subscriptions and ingest for
   assumptions about the two older tables. Keep function data hidden.
2. Follow [the rights store](../src/rights/store.rs). Create the table lazily, store a
   durable next-ID row and one definition per function with normalized name, typed
   parameters, return type, export, immutability, limits and opaque `VarBytes`. Use existing
   overflow storage for large files. Validate sizes and metadata without interpreting
   code. Never reconstruct the next ID from live rows alone. Refuse ambiguous identities
   and fail closed on damaged metadata.
3. Build an immutable lookup snapshot before [open](../src/db/mod.rs) calls
   `load_rights`, `validate_ordinary_views` and `recover_views`. Count live definitions,
   excluding the next-ID row. Keep metadata available while disabled. Reading it must
   work without worker discovery or runtime setup on every platform. Avoid a strong ownership
   cycle from the database through a stored plan and its callable back to the database.
4. Implement `Database::create_function(&FunctionSpec, &[u8])` and share validation and
   publication with SQL. Check authorization, enablement and metadata first. Stage the
   definition privately in a system transaction before starting a disposable validator
   on the creating thread. Count it against the worker limit without constructing an
   execution pool. Reap it outside the DDL critical section. Roll back on failure.
   Serialize publication, recheck names, IDs and dependencies under the DDL gate,
   commit the definition and next ID together, sync WAL, then publish. Coordinate
   drop, rights cleanup and retirement by ID. On last drop prevent stale acquisitions,
   drain or cancel leases and tear down the pool before returning. Release locks
   before waiting or joining. Document lock order alongside the rights store.
5. The locked `sqlparser` 0.64 PostgreSQL dialect accepts all five §6 forms, including
   the optional export. Bind only the specified subset in
   [statement handling](../src/sql/statement/). Reject overloading, built-in names and
   aliases, replacement, extra options, invalid signatures and malformed or oversized
   hex. Default the export to the function name. Add `DROP FUNCTION [IF EXISTS]` and
   metadata-only `SHOW FUNCTIONS`. Check host-only administration before lookup,
   `StatementKind::Admin`, statement allowlists, explicit transaction rejection and
   execution-time rechecks. Keep file bytes out of diagnostics and plan displays.

**Exit check.** Test Rust and SQL parity, including a 4 MiB file and one byte over,
smallest page size, refusal at the ID limit, concurrent creates and failure between
validation and publication. Reopen after normal shutdown and injected crashes around WAL
sync, drop and recreation. Verify monotone IDs, no ghost definitions or public CDC rows,
and successful open without the worker executable. Exercise first create, failed validation,
last drop and recreation, including races with leases and concurrent DDL. Verify the
validator starts only after staging and leaves no resources. Reopen with only the next-ID
row. While disabled, check creation fails before launch and metadata inspection and
dependency-checked drop still work.

## 7. N5 — Expressions, execution and M2

1. Add required lookup to [RelationCatalog](../crates/fdb-query/src/sql/binder/catalog.rs).
   Update `Database`, `SessionCatalog`, `SavedCatalog`, `OrdinaryCatalog`, local `Tables`,
   `MemoryTables` and test catalogs explicitly. At this stage only enabled host query
   contexts receive an executable handle. Keep metadata lookup separate so disabled
   databases can validate saved bindings. Use the same built-in registry for collision checking
   and lookup. A malformed built-in call must retain its own error.
2. Handle the two scalar resolution paths in [expr.rs](../crates/fdb-query/src/sql/binder/expr.rs)
   and [aggregate.rs](../crates/fdb-query/src/sql/binder/aggregate.rs). Today
   `bind_scalar_expr` passes no binder context. Thread lookup explicitly into allowed
   scalar paths in `dml.rs`, `merge.rs` and `view_dml.rs`, including `VALUES`, assignments,
   predicates and `RETURNING`. Keep a closed context for grant conditions, triggers,
   defaults and subscription predicates. Reject indirect calls in those contexts before
   execution. Test typed parameters, casts, arity, nullability and all nine scalar types.
3. Add a dedicated call variant to `HirExpr`, `MirExpr`, `BoundExpr` and `VecExpr`.
   Keep `ScalarFunc` copyable. Cover walkers, stack guards, column remapping, type inference,
   parameter substitution, lowering, equality, explain and expression costing. Use stable
   function identity and distinguish security contexts. Preserve distinct volatile call
   sites. Record dependencies in `QueryBindings` before pruning. Extend plan and
   [prepared statement and stream stamps](../src/sql/executor.rs) to validate function
   IDs, including scalar-only statements and statements prepared by the host.
4. Audit [rewrite.rs](../crates/fdb-query/src/sql/opt/rewrite.rs), access paths, join
   ordering, decorrelation, CTE reuse, statistics and [storage scans](../src/exec/storage/).
   Classify every UDF as fallible and non-immutable calls as non-deterministic.
   Keep calls out of constant folding, planning-time evaluation, scan filters, index
   bounds and page-latched code. Keep caller predicates outside rights boundaries.
   Prefer cheaper safe filters first where ordering permits. Prevent volatile call
   movement, merging, duplication or accidental evaluation of inactive branches.
   Check wildcard matches as well as compiler-reported matches.
5. Use [selection.rs](../crates/fdb-query/src/exec/selection.rs) and
   [active branch evaluation](../crates/fdb-query/src/exec/vec_expr/branches.rs) to
   intersect selected rows with argument validity. Skip empty selections. Pack selected
   lanes directly, bulk-copy dense columns where representations match, expand scalar
   inputs, unpack Boolean bits and rebuild variable-width offsets. Never send excluded
   payloads or unused Arrow backing bytes. Scatter owned values, NULLs and error indices
   through the host row map. Send a batch of one from `eval_expr`, including point reads.
6. Carry pre-wake and last-use hints from statement execution to the pool. Check NU-28
   before pre-wake and execution, including prepared, nested and indirect calls. Return
   `UdfUnavailable` when an authorized caller requests a disabled function and preserve
   masking for hidden names. Pre-wake only live authorized calls, without reserving workers
   across operators. When another batch may follow, use the normal bounded wait. Clean up after early
   stream drop, limits, errors and cancellation.

**M2 exit check.** Differentially compare the recording provider, compiled worker and
built-in reference for 1 through 4,096 rows. Include 511/512/513, a full ring and its
wrap, dense, empty, alternating, sparse and random selections, sliced Arrow arrays,
three-valued Boolean logic, nested calls, extreme values, NULL results, NaNs, signed zero,
empty and multibyte text and arbitrary bytes. Assert exact arguments received on skipped
branches and row numbers after packing. Run serially and with more threads than workers,
including nested calls with one worker. Cancel at each wait and transfer stage. Check
optimizer plans, stale prepared statements and streams after drop/recreate, and a
concurrent writer while the worker is paused to detect a retained page latch.

## 8. N6 — EXECUTE, ordinary views and M3

1. [RightKey](../src/rights/mod.rs) currently uses `Option<RelationId>` for database and
   relation rights. Introduce a distinct function target keyed by ID without making
   functions ingest relations. Extend the rights row codec, change API, `SHOW GRANTS`,
   user removal, versioning and cleanup. [rights.rs](../src/sql/statement/rights.rs)
   intercepts GRANT and REVOKE before ordinary AST binding. Extend that parser for
   `EXECUTE ON FUNCTION` and reject column lists, conditions and other object kinds.
   Apply the existing bind, durable write, publish and revoke order of
   [UP-20](../specs/users_permissions.md#8-changing-rights).
2. Enable session lookup and filtered `SHOW FUNCTIONS` through both gates in
   [user.rs](../src/sql/statement/user.rs). Hidden and nonexistent functions give the
   same result even with wrong argument types. Check rights before returning a callable.
   Bind ordinary view definitions as their creator and retain the creator stamp through
   expansion, prepared statements and streams. Apply NU-24 at definition time. Preserve
   existing UP-17 behavior when ordinary view rights change.
3. Store sorted, unique function IDs with direct bindings in `OrdinaryViewEntry` and
   `ViewCatalogEntry` in [meta.rs](../src/page/meta.rs). Carry them in live in-memory
   definitions too. Check them during creation, rebind, drop and concurrent DDL. Keep
   direct references distinct from inlined upstream plans. Update V1 encoders, bounded
   decoders, catalog size checks, checkpoint and slot definition comparisons together.
   A function referenced by any live or blocked view cannot be dropped.
4. Extend [ViewSources and view_creator](../src/rights/creator.rs) with the effective
   EXECUTE grants for the functions that view uses. Keep unrelated grants out of the
   hash. Update the live and saved source builders in [views.rs](../src/db/views.rs),
   [revocation](../src/db/revocation.rs), same-read checks and reader invalidation. In N8
   verify that a creator’s loss of EXECUTE triggers UP-21 even after a crash. Reading a
   published view still requires only the appropriate rights on that view.
5. Invalidate pooled workers across principal or rights changes. Preserve UP-11 error
   masking for failures that could reveal hidden names or values. Do not copy worker text
   into private diagnostics either.

**M3 exit check.** Extend [permission_comparison_tests.rs](../tests/permission_comparison_tests.rs)
with a function that fails only for a hidden value. Compare outputs and errors for joins,
subqueries, nested views, `HAVING`, DML and long predicate chains. A stateful previous-value
fixture must never cross users, host, recreated users, revoked grants or two callers of
one creator’s ordinary view. Repeat with one worker. Test grant/drop races, prepared
plans, open streams, forbidden contexts and crash/reopen at each publication step.

## 9. N7 — Circuits and local views

1. In [validation](../crates/fdb-query/src/dbsp/circuit/validate.rs) propagate
   `is_non_deterministic` through every argument and reject non-immutable definitions with
   `ViewNotIncremental`, including nested calls and expressions optimization could erase.
   Keep event time a base column. A UDF predicate cannot establish an equality for view
   routing. In [checkpoint.rs](../crates/fdb-query/src/dbsp/circuit/checkpoint.rs) encode
   a dedicated expression tag, stable function ID and child expressions. Verify a fresh
   handle for the same ID yields the same layout and a changed ID cannot restore it.
2. In [linear.rs](../crates/fdb-query/src/dbsp/circuit/linear.rs) computed projections
   currently evaluate row zero to estimate allocation and then evaluate it again.
   Size fixed-width outputs from types and validity buffers. For mixed projections avoid
   probing fixed-width UDFs and retain bounded admission for variable output. Check
   fused filter/project, exact steps, optimistic steps, seeding and replay. Feed both
   sides of an update together within existing memory bounds. Keep Z-set weights outside
   the ABI. A change batch can still span several channel parts.
3. Instrument the [operators](../crates/fdb-query/src/dbsp/ops/) with the recording
   provider. Compare the rows reaching a function as well as the final multiset.

   | Operator | Required observation |
   | --- | --- |
   | Filter and projection | Only selected changed rows, no extra fixed-width probe |
   | Join and temporal join | Changed keys and affected candidate pairs for residuals, including removals |
   | Grouping, aggregates and aggregate FILTER | Keys and filtered arguments on changes, no reevaluation of unchanged group members |
   | DISTINCT, top-k and windows | Compute UDF columns and sort keys on changes. Carry computed keys through state where partition rereads would rerun them |
   | Recursion | Only the new inputs of each round, including retractions where supported |

4. Add the optional provider to [LocalQuery::new](../crates/fdb-query/src/local.rs).
   Update all call sites, examples and sandbox tests. Resolve via the local catalog and
   retain the resolved functions across typed parameter binding and `LocalView::apply`.
   With no provider the function is unknown. A local circuit never starts a process.

**Exit check.** Compare seeded local circuits and each subsequent weighted delta with
recomputation for every operator. Cover negative and duplicate weights, spill, narrow
budgets, parameterized views, cancellation and provider failure. Verify unchanged local
sandbox behavior without a provider.

## 10. N8 — Commits, failed views and M4

### N8a. Execute in the right context

1. Bind with creator rights in `SavedCatalog` and preserve the original principal through
   async inlining, parameterized in-memory views and views over views. Check the stored
   IDs before using a checkpoint or reseeding. Run UP-21 checks before deciding whether
   a view has a UDF availability problem. Revocation and operational failure have
   different remedies.
2. Pre-wake the relevant workers before computing views of a commit and signal last use
   per view when known. Cover [group preparation and exact steps](../src/dbsp/view.rs)
   as well as [commit publication](../src/db/commit.rs). Parallel commits may lease
   separate workers. No lease spans a wait for another worker or a publication barrier.
3. Put the single retry at the batch boundary before any results reach the operator.
   Discard all parts on failure. Preserve the retry decision through optimistic fallback,
   distinguish a step cancellation from a worker timeout and share the remaining time
   across attempts. Verify no partial state, output delta or subscriber notification
   survives a failed step.

| Final failure during normal operation | Required outcome |
| --- | --- |
| Stored REFRESH SYNC | Fail the whole commit before durable publication. Base rows and all views retain the prior state |
| IN MEMORY | Use the existing prepared eviction path. Publish eviction only with a successful commit |
| Stored REFRESH ASYNC | Stop its maintenance thread and surface its terminal error to readers |
| LocalView | Return the failure with the previous state intact |

### N8b. Account for time while waiting

[step.rs](../src/dbsp/step.rs) watches thread CPU time. Extend `StepTimer`, the watcher and
`CommitSteps` so an active UDF wait can exhaust a limit **while blocked**. Pass the earliest
remaining step, user and part deadline to acquisition, startup, backoff and response waits.
Charge elapsed UDF waiting time that the thread clock did not already count. Avoid double
charging polling and keep unrelated sleeps uncharged. Preserve per-commit overrides,
per-user totals, fast-to-exact accounting, drop flags and statement cancellation.
Test a short step budget with a long part timeout, a saturated pool, retry and two
concurrent commits where only one times out. Extend
[view_step_limit_tests.rs](../tests/view_step_limit_tests.rs).

### N8c. Recover healthy views independently

After catalog and rights checks, handle disabled UDFs from stored bindings alone.
For this open, block affected views, descendants and writes to affected base tables
without launching workers or writing new failure markers. Preserve existing durable
blocks. Test enabled → disabled → enabled reopens with a healthy sibling and ensure
the temporarily unavailable views can catch up again. Apply the persistent failure
path below to actual recovery failures.

1. [recover_views](../src/db/view_recovery.rs) orders by ID, registers planned views,
   checks slots, restores checkpoints, replays synchronous views together, reseeds and
   starts workers. `replan_view` wraps most errors as `InvalidSchema`. Preserve the failing
   view ID and typed UDF cause before that conversion. Distinguish an unavailable saved
   function from catalog, schema, checkpoint, WAL, CDC and I/O errors. Keep the existing
   hard failures for unrelated damage.
2. Track blocked roots, dependent views and affected base tables from persisted bindings
   even when planning produces no circuit. Handle missing code, startup refusal and UDF
   failure at binding, replay or reseed. In shared `replay_through`, isolate the failing
   view at its frame, exclude its descendants before processing them and continue healthy
   branches exactly once. Preserve the error behavior of other callers such as repair.
   Use ID-based associations when skipping entries so view/entry pairs cannot shift.
3. Reserve space for a blocked flag per stored view at creation so recording failure
   cannot overflow a full catalog page. Keep this mutable status out of the definition
   bytes that checkpoints and slots compare. Persist the flag via `CatalogChange` and
   the catalog WAL path. Test crashes on both sides of that write.
4. Make blocked views and their dependents unreadable across SQL, Rust readers, slots
   and view creation. Never advertise a successful cut for them or start their async
   workers. Preserve catalog entries and required files during sweeps. Define retention
   pin handling so blocked views neither lose required history nor silently acknowledge
   output. Checkpoint and reopen again with the same blocked set.
5. Reject affected writes by table ID before the commit becomes durable, including
   operations that bypass ordinary SQL and cases with no live circuit. Identify the
   blocking view in host errors and apply normal user masking. Keep unrelated reads,
   writes and DDL available. Extend [view_drop.rs](../src/db/view_drop.rs) to allow
   dependency-ordered host drop even without a registered circuit. Clean up slots, pins,
   markers and dependency checks. Verify writes resume when the last blocker is gone.

**M4 exit check.** Run each NU-20 operator across supported combinations of durable,
in-memory, sync, async, `contents = none`, nested and local views. Use seeded random
inserts, updates and deletes. Compare with a fresh query at a common cut, reconstructing
from deltas for views without contents. Repeat under concurrent commits, checkpoint
restore, CDC replay, missing-history reseed and crash/reopen. For ephemeral views recreate
and compare after reopen. Inject a row failure, crash, timeout, invalid result, missing
function and unavailable launcher separately. Include a healthy sibling and a dependent
chain, active slots, creator revocation and host drop. Verify that unrelated corruption
still prevents opening. Enable database materialized view calls only after these checks.

## 11. N9 — Measurements, documentation and release

Add `udf-bench` under `src/bin/` with [bench_tmp::local_tmp](../src/bin/bench_tmp/mod.rs)
and register it in [bench_tmp_tests.rs](../tests/bench_tmp_tests.rs). Use bounded data
sizes, a local disk and release builds. Compare the same workloads, hardware, affinity,
build flags and security controls with the baseline. Record the CPU, kernel, VM, worker
count, run lengths, repetitions, median, tail latency, combined host and worker CPU time,
and worker wake counts. Separate cold start, wake from sleep and steady state. Report
channel-only numbers separately from integrated execution.

| M5 workload on the Appendix A machine | Acceptance |
| --- | --- |
| Consecutive one-row calls inside fdb | ≤ 0.3 µs per call |
| `price`, 4,096 rows | ≤ 3 ns per row including copies |
| One-row commit with one such view | ≤ 50 µs added versus the matched baseline |
| One call per millisecond | ≤ 5% of one core, both processes combined |
| No calls | Zero worker CPU and spontaneous wakeups until host retirement |
| Disabled, or enabled with no definitions | Zero UDF processes, threads, timers, pool, mappings and runtime reservations from open through close |
| Queries and commits without functions | No measured regression against the starting revision |

Repeat dense and sparse selections with `poll = 0` and the default, one and several workers,
and fewer workers than query threads. Include the first call of a commit and the last-use
hint. If the reference machine is unavailable report the local numbers and leave target
acceptance open. CPU time is the specified proxy for power.

Update [AGENTS.md](../AGENTS.md), [README](../README.md), the procedural languages line in
[graph_reqs.md](../specs/graph_reqs.md) and the relevant [docs](../docs/). Cover installation
of the worker, compiling and registering a Rust and C function, platform and CPU limits,
SQL and Rust APIs, [configuration](../docs/CONFIGURATION.md) including the per-open
`DbConfig.udf.enabled` opt-in and empty-catalog behavior, statistics, execution, security
and rights, DBSP failures, recovery and host drop, CDC and V1 storage changes.
Explain why violating `IMMUTABLE` can
leave incorrect retractions and requires recreating affected views. Keep V1 formats and
APIs current without compatibility shims. Register removed public names in
[docs_tests.rs](../tests/docs_tests.rs).

### Verification per milestone

Use a local filesystem for data and `TMPDIR`, outside tmpfs and NFS. Follow
[repository checks](../AGENTS.md) at every milestone. Build the matching worker binary
before integration tests. Run a non-Linux or non-x86-64 build for the unavailable path
and the supported Linux tests with the actual worker. Record skipped environments and
unmet gates explicitly.

```sh
cargo fmt --all -- --check
cargo build --locked
cargo test --locked --all-targets
cargo clippy --locked
cargo clippy --locked --all-targets
cargo build --locked --release --bin fdb-udf-worker
cargo test --locked --release --test concurrency_tests
```

Include the focused recovery, permission comparison, view recovery, step limit, local
sandbox, layer and documentation suites when changing those paths. Record M1–M5 against
the [specification’s acceptance table](../specs/native_udfs.md#10-delivery-and-acceptance-tests).
Keep FRT integration, lists, aggregates as UDFs, table UDFs and zero-copy result sharing
outside V1.
