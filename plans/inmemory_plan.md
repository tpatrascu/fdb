# Implementation Plan: In-Memory DBSP Views and View TTL

**Specification:** [specs/inmemory.md](../specs/inmemory.md)
**Status:** Implemented, all phases. Measurements are in [inmemory_results.md](inmemory_results.md). Section 13 lists where the code differs from this plan.
**Baseline:** `d5c07db`. Line numbers below refer to that commit.
**Scope:** All requirements, `IMV-1` to `IMV-39` and `TTL-1` to `TTL-16`, in seven phases.

The plan was written from reading the code, before anything was built. Section 2 lists places where the code contradicts the spec, and what this plan does instead.

---

## 1. Overview

```mermaid
flowchart LR
    S0["S0: Shared groundwork"] --> M1["M1: RAM-only spines"]
    M1 --> M2["M2: SYNC views"]
    M2 --> M3["M3: Eviction"]
    M3 --> M4["M4: ASYNC, statistics, benchmark"]
    S0 --> T1["T1: TTL, durable views"]
    M3 --> T2["T2: TTL, in-memory views"]
    T1 --> T2
```

| Phase | Result for users | Main risk |
| :--- | :--- | :--- |
| **S0** | None. Prepares code that both features change | Low: mechanical |
| **M1** | None. Spines can run without a disk | High: many code paths, wrong results if one is missed |
| **M2** | `IN MEMORY` views with `REFRESH SYNC`, switched off by default | Medium |
| **M3** | A full view is evicted and the commit succeeds. Feature switched on | High: commit path and concurrency |
| **M4** | `REFRESH ASYNC`, statistics, measured defaults | Medium |
| **T1** | `ttl_secs` for durable views | High: deletes user data |
| **T2** | `ttl_secs` for in-memory views | Low |

**Order.** S0 comes first. After that, T1 and M1 to M4 are independent, except that both edit `src/dbsp/view.rs` and `src/db/views.rs`. T1 is the shorter path to something usable. If only one person works on this, do S0, T1, M1, M2, M3, M4, T2.

**Assumed answers to the open questions of the spec (§13).** The plan follows the recommendations. A different answer changes only the phase named here:

| Question | Assumed | Affects |
| :--- | :--- | :--- |
| Q1 Temporary files during creation | Allowed | M2.4 |
| Q2 Option to fail the commit instead of evicting | Not in v1 | M3 |
| Q3 Event-time floors on in-memory views | Not in v1 | M2.3 |
| Q4 Defaults of 256 MiB and 64 MiB | Provisional until measured | M4.3 |

---

## 2. Corrections to the Spec

Update the spec together with the phase that implements each correction.

| # | The spec says | The code shows | This plan |
| :--- | :--- | :--- | :--- |
| **C1** | An on-disk input delta "happens only during creation" (IMV-13) | It also happens in live commits. A durable `SYNC` upstream may spill its output delta, and an identity `ViewScan` passes the upstream's runs on without copying (`dbsp/circuit/mod.rs:475`). These runs would become state of the in-memory view, on disk and charged to the wrong pool | Copy at the `ViewScan`, and again as a safeguard where state is installed (M1.3) |
| **C2** | A failed drop is tried again, and the view stays usable (TTL-15, §11) | True only until the drop is queued in the WAL. After that, `finish_view_drop` has already unregistered the view, and the next open decides whether it still exists | Retry only failures from before that point. Report later ones like `DROP` does (T1.5) |
| **C3** | TTL tests go to `tests/view_ttl_tests.rs` with an injected clock | Test hooks are `#[cfg(test)] pub(crate)`, so integration tests cannot reach them. The same holds for `refuse_nth_admission` | Tests that need hooks go to `src/db/tests/`. `tests/` covers public behaviour |
| **C4** | Not specified: which pool pays for CDC frames during catch-up | `replay_view_seed_tail` charges the shared pool | Keep it. The frames are input, not state (D5). Only the circuit step uses the view's pool, which makes IMV-33 exact |

### Facts in the code that are easy to miss

1. **An eviction must not use the view's cancel flag.** `commit_deltas_with_publish` and `prepare_for_group_commit` turn a cancelled view that is not being dropped into `Err(Error::Cancelled)` (`dbsp/view.rs:3245`, `:3336`). Every later commit would fail.
2. **`mem_budget_bytes` limits each spine to 32 MiB by default**, independently of the pool. `compact_runs_to_mem` returns `MemoryLimitExceeded` when it is reached. A RAM-only spine must use the pool limit instead.
3. **`EXPLAIN` and `CREATE MATERIALIZED VIEW` statements carry view stamps too.** Counting use inside `validate_stamps` would let `EXPLAIN` keep a view alive.
4. **Streams check their stamps again before every batch.** Use must start once, when the statement starts.
5. **`publish_view` replaces the seed pin with a checkpoint pin.** That pin is what makes later commits write CDC frames.

---

## 3. Rules for Every Phase

- Formats stay V1, changed in place without migration. Update `docs/STORAGE_FORMAT.md` in the same patch.
- **Lock order** (existing): `checkpoint_gate`, `commit_ddl_gate`, `catalog_persist_lock`, registry, then the locks of one view as listed at `dbsp/view.rs:867`. New code adds no lock to this chain.
- **Stage 3** must not fail and must not allocate. Whatever it needs is built before the WAL write.
- Shared code defaults to today's behaviour. `ColumnarSpine` is also used by queries (`keyed_state.rs`, `join/temporal.rs`), which must keep spilling.
- Tests use small limits (1 to 8 MiB) on a local disk, not tmpfs or NFS.

**Checks at the end of every phase:**

```
cargo test --locked --all-targets
cargo clippy --locked --all-targets
cargo fmt --all -- --check
cargo test --locked --release --test concurrency_tests    # M2, M3, M4, T1, T2
```

---

## 4. Phase S0: Shared Groundwork

No change in behaviour. Doing this first keeps the two features from editing the same lines later.

### S0.1 Fallible output snapshots (prepares IMV-29, TTL-4)
**Files:** `src/dbsp/view.rs`, all callers (`exec/pipeline/scan.rs:804`, `db/views.rs:902`, `db/view_replication.rs:129`)

1. Change `snapshot_output` to `Result<SpineSnapshot>`. It is the entry point for **users**.
2. Add `pub(crate) fn snapshot_for_maintenance() -> Result<SpineSnapshot>` for the engine: seeding, dependent views, replication.
3. Do the same split for `open_cdc_subscription_with_snapshot`, which `CREATE` uses on upstream views.

About 100 places call `snapshot_output()` or `materialize_rows()`, most of them in tests. Only the `snapshot_output()` calls need a change.

### S0.2 Shared catalog state (TTL-13)
**Files:** `src/db/mod.rs`, `src/db/catalog.rs`, `src/db/cdc.rs`, `src/db/views.rs`

1. Change the fields to `catalog: Arc<RwLock<CatalogState>>`, `catalog_persist_lock: Arc<Mutex<()>>` and `published_frontier_cv: Arc<Condvar>`. Existing uses compile unchanged through `Deref`.
2. Turn `catalog_page_for`, `log_catalog_image` and `install_logged_catalog_image` into functions of a small `CatalogWriter` that holds `Arc`s (catalog, WAL, buffer pool, page size). `Database` keeps thin wrappers.
3. Move `begin_view_drop` and `finish_view_drop` into `ViewDropper` (new file `src/db/view_drop.rs`), built from `Arc`s only. `Database::drop_view` calls it.

### S0.3 Option list for `CREATE MATERIALIZED VIEW` (IMV-1)
**File:** `src/sql/binder/preprocess.rs:788`

1. Replace the single `REFRESH` check with a loop over header clauses up to `AS`, in any order. A repeated clause is an error.
2. Return a `CreateMvOptions { refresh, storage, ttl }` instead of `(ViewRefreshMode, String)`, and a list of token ranges to remove.
3. Only `REFRESH` is accepted for now. `IN MEMORY` and `WITH` are added by M2 and T1.

The loop ends at the first `AS`, so a `WITH` that starts the query (`AS WITH cte AS ...`) is not affected.

**Done when:** all existing tests pass, and the parser tests cover repeated and unknown clauses.

---

## 5. Phase M1: RAM-Only Spines

**Requirements:** IMV-10, IMV-13 to IMV-19. No user-visible change.

### M1.1 Placement
**Files:** `src/dbsp/ops/mod.rs`, `src/exec/spill/spine/{mod,run}.rs`

1. Add `enum SpinePlacement { Spillable, RamOnly }` to `ColumnarSpine`. The default is `Spillable`.
2. Give `SpineFactory` two resource sets, **state** and **workspace**, each with placement, `MemoryManager` and `SpillManager`. `create_spine` uses state. `create_temp_spine`, `create_temp_consolidator` and `op_context` use workspace.
3. Add `SpineFactory::ram_only(pool)`: both sets `RamOnly`, on a `MemoryManager::new(limit, 1.0)`. With ratio 1.0, `should_spill()` is never true (IMV-10).
4. For `RamOnly`, set `mem_budget_bytes` to the pool limit (fact 2).

### M1.2 Backstop first (IMV-15)
**File:** `src/exec/spill/manager.rs`

1. Add `SpillManager::refusing(fd_pool)`. The three file-creating functions a view can reach (`create_spill_file`, `create_spine_file`, `create_index_file`) return `MemoryLimitExceeded` before touching the directory.
2. In debug builds they also panic, naming the caller.

Build this before M1.3. It then finds the write sites by itself, and the table in the spec serves as a cross-check.

### M1.3 One entry point for state (IMV-13, C1)
**Files:** `src/exec/spill/spine/mod.rs:921`, `src/dbsp/circuit/mod.rs:475`

1. `prepare_from_staged_runs_inner` is where staged runs become state. For `RamOnly`, first **adopt** each run: keep it if it is in memory and its reservation belongs to this spine's pool, otherwise copy its rows into new RAM runs. This covers runs on disk and runs of another pool.
2. The other two paths that install runs, `compact_prepared_update` and `apply_optimistic_l0_run`, only receive runs built in the view's own pool. Assert this in debug builds.
3. In a live `RamOnly` circuit, the identity `ViewScan` copies its input instead of cloning it. Otherwise `last_delta` and subscriber queues would hold the upstream's runs.
4. Add `SpineSnapshot::with_memory(pool)`, so that scanning an upstream delta charges the reader's pool (needed by IMV-21 and IMV-22).

### M1.4 RAM paths for each write site (IMV-14)

| Site | Change for `RamOnly` |
| :--- | :--- |
| `prepare_from_staged_runs_inner` | Use the level policy of M1.5 instead of the flush |
| `compact_prepared_update` (`spine/mod.rs:1148`) | Merge in RAM. If refused, keep the runs unmerged |
| `stage_unkeyed_batch`, `stage_incoming_keyed_batch` (`:1298`, `:1353`) | Return the refusal instead of calling `spill_oversized_batch` |
| `SpineRunStager::push`, `finish` (`spine/stager.rs`) | At `LEVEL_FANOUT` runs, merge in RAM |
| `DeltaConsolidator`: `finish`, `finish_with_wide_runs`, `stage_wide_chunk`, `package_sorted_consolidated_ram` (`dbsp/ops/mod.rs`) | Merge from RAM sources whatever the run count. Return refusals |
| Right-count builder (`dbsp/ops/join.rs:823`) | As the stager |
| `temp_sort_spine` (`dbsp/ops/agg.rs:1440`) | Create it with `factory.create_temp_spine` |
| `WindowPartition` (`dbsp/ops/window.rs:244`) | Pass "no spill" to `ExecContext::for_spill_eval`, and return the refusal |
| `flush_all_to_disk` (`spine/mod.rs:1093`) | Merge into one RAM run. Rename the circuit and view functions to `compact_all_spines` |

### M1.5 Compaction in RAM (IMV-16 to IMV-19)
**Files:** `src/exec/spill/spine/{mod,compact}.rs`

1. All levels stay in RAM. A level with `LEVEL_FANOUT` runs merges into the next one.
2. If the runs above the largest run exceed `RAM_FULL_MERGE_RATIO` (0.5) of its size, merge everything.
3. If a merge is refused, install the runs unmerged and return success. With more than `RAM_MAX_RUNS` (32) runs, return `MemoryLimitExceeded`.
4. Let `compact_runs_to_mem` write into buffers sized from the input runs, so that it never holds two copies of the output. An upper bound is known, because a merge only removes rows. Shrink the reservation afterwards.

Keep `next_levels[0]` with `LEVEL_FANOUT` spare capacity. The optimistic path depends on it.

### Tests
- `src/exec/spill/spine/tests.rs`: RAM-only and spillable spines give the same rows for random insert, update and delete sequences.
- One test per row of M1.4 that reached the disk before, using the refusing `SpillManager`.
- A small spine updated many thousand times stays within the space bound of §5.3 of the spec.
- Every operator, with each allocation refused in turn (`refuse_nth_admission`): success or a clean error, and live state unchanged.
- Adoption: runs on disk, runs of a foreign pool, and own runs. After adoption, dropping the source frees all of its charge.

**Done when:** every operator in `src/dbsp/ops/` runs with the refusing manager, and the existing suites pass unchanged.

---

## 6. Phase M2: `SYNC` Views

**Requirements:** IMV-1 to IMV-9, IMV-11, IMV-12, IMV-20 to IMV-22, IMV-31 to IMV-34, IMV-38, IMV-39.

Until M3, a full view fails the commit. M2 therefore ships with `in_memory_view_budget_bytes = 0`, which disables the feature. Tests set it explicitly. M3 changes the default.

### M2.1 Configuration, budget and errors
**Files:** `src/exec/mod.rs`, `src/exec/spill/memory.rs`, `src/error.rs`, `src/db/mod.rs`

1. Add the two configuration fields and validate them. The default limit must be from 1 MiB to 4 GiB.
2. Add `ViewMemoryBudget` (an atomic sum of claims) to `Database`. `claim(bytes)` returns an RAII `BudgetClaim`.
3. Store the claim **inside** the view's `MemoryManager`. It is returned when the last reservation holder is gone, including readers that outlast `DROP` (IMV-11).
4. Add `ViewMemoryExceeded` now, and `ViewEvicted` in M3.

### M2.2 SQL and Rust API
**Files:** `src/sql/binder/{preprocess,mod,hir}.rs`, `src/sql/planner.rs:272`, `src/sql/executor.rs:1337`, `src/sql/views.rs`, `src/db/views.rs`

1. Parse `IN MEMORY [(limit_bytes = N)]` in the option loop from S0.3 (IMV-1, IMV-2).
2. Carry `ViewStorage` through `BoundStatement`, `PhysicalPlan` and `create_materialized_view_from_graph`.
3. Add `create_in_memory_view`, `MaterializedView::storage()` and `view_memory_stats`.
4. `SHOW TABLES` prints the new type, and `EXPLAIN DBSP` prints the storage line (IMV-4).

### M2.3 Identity, registration and drop (IMV-7 to IMV-9)
**Files:** `src/types.rs:65`, `src/db/views.rs`, `src/db/view_drop.rs`, `src/dbsp/view.rs`, `src/db/view_checkpoint.rs`

1. Add `ViewId::is_in_memory()` and an in-process counter that starts at `TEMP_ID_BIT`.
2. Split `publish_view`. The in-memory variant takes `catalog_persist_lock`, checks the name again and registers. It does no catalog, WAL, store or pin work.
3. `ViewDropper` skips its catalog, WAL and store phases for these views.
4. `BoundViewPlan::bind` rejects a durable view over an in-memory one. It needs the storage of the new view as a parameter. `EXPLAIN DBSP` uses the same check.
5. Reject the operations in §4.3 of the spec: durable slots, `ALTER ... CDC RETENTION`, `checkpoint_view`, `advance_view_event_time`.
6. Add `durable_sync_closure`, and use it in `checkpoint_sync` and `initial_output`. Make `sync_children` skip views without a store there. `run_due` must not treat in-memory views as checkpoint work.

### M2.4 Creation (IMV-31 to IMV-34, D5)
**File:** `src/db/views.rs:347`

1. Claim the budget **before** the scan.
2. Skip `plan_saved_view`, the catalog page check, `write_initial` and `ensure_running`.
3. For `bootstrap_from_snapshot`, use workspace = `Spillable` on the shared pool and state = `RamOnly` on the view's pool. Afterwards, call `circuit.seal_ram_only()`, which switches workspace to `RamOnly` and installs the refusing `SpillManager`. A debug check confirms that no spine holds a run on disk.
4. Tell the pools apart. During bootstrap, compare the refusal count of the view's pool before and after. After sealing, `circuit.prepare_step` only uses the view's pool, so map its `MemoryLimitExceeded` to `ViewMemoryExceeded` there.
5. `ViewMemoryExceeded` leaves the function at once: no pressure wait, no second snapshot, no scan under the gate. The fallbacks for real history gaps stay.
6. After registration, call `cdc.release_view(id)` while `commit_ddl_gate` is still held for writing. No commit can then have decided to record and find the pin gone.

### M2.5 Pools of readers and steps (IMV-12, IMV-20 to IMV-22)
**File:** `src/dbsp/view.rs`

1. The published output snapshot carries the **database's** manager (`with_memory`). Its runs keep their own reservations.
2. A step reads upstream deltas through snapshots bound to its own pool.
3. The view's `ViewCdcHub` uses the view's pool.

### Tests
- Extend `tests/differential_matrix_tests.rs`: each query shape as an in-memory view, compared with its durable twin and a batch query.
- New `tests/in_memory_view_tests.rs`: SQL and API, budget, rejected operations, restart, and I/O. After thousands of commits, `views/` does not exist, `total_files_created()` is unchanged, CDC bytes are unchanged, and WAL growth equals a run without the view.
- Creation: `COUNT(*)` over a table much larger than the limit works. A view that does not fit fails without a gated scan (`view_seeds` counters), returns its claim and leaves no files.
- A `SYNC` cascade over a durable view whose output delta is on disk (C1).
- `CHECKPOINT` with an in-memory view over a durable one.
- `CREATE TABLE x` racing `CREATE MATERIALIZED VIEW x IN MEMORY`: exactly one succeeds.

**Docs:** `SQL.md`, `CONFIGURATION.md`, `ERRORS.md`, `RUST_API.md`, `DBSP_ZSETS.md`.

---

## 7. Phase M3: Eviction

**Requirements:** IMV-23 to IMV-30.

### M3.1 State of a view
**File:** `src/dbsp/view.rs:845`

1. `output_snapshot: RwLock<OutputState>` with `Live(SpineSnapshot)` or `Evicted(Arc<EvictionInfo>)`. Check and clone happen under one read lock, so no reader can see an empty table (IMV-29).
2. `CircuitState.circuit` becomes `Option<DbspCircuit>`. All accessors handle `None`: `spine_stats`, `explain_dbsp`, `event_stats`, `last_delta`, `capture`.
3. Add an `evicted: AtomicBool` as a hint for the commit path. It is separate from `cancel` (fact 1). The state under the locks decides.

### M3.2 Exact commit path (IMV-23 to IMV-26, IMV-30)
**File:** `src/dbsp/view.rs:3287`

For each affected view, in the existing topological order:

```
skip if evicted                      (checked again under the fallback lock)
if an upstream is evicted by this commit: record eviction, continue
attempt = prepare_exact
if out of memory and the view is in-memory:
    compact_all_spines, smallest first; attempt = prepare_exact
    if still out of memory: record eviction, continue
```

1. `PreparedEviction` holds the same `ExactInProgress` marker as a prepared step, so no other step or compaction runs until it is applied or dropped. It also holds the prebuilt `Arc<EvictionInfo>`. Reserve its slot in `RetiredViewResources` before the WAL write.
2. The `commit_ts` is unknown before the WAL write. `EvictionInfo` therefore stores it in an `AtomicU64` that Stage 3 sets before publishing.
3. In Stage 3, `apply` swaps the output to `Evicted`, takes the circuit out and moves both into `RetiredViewResources`. It fails subscribers through `ViewCdcHub::fail` (`:543`). That function clones the error text today, which allocates. Change it to take a prebuilt `Arc`.
4. If the commit fails, dropping `PreparedEviction` clears the marker, and the view stays live.
5. Compaction must run **after** the failed step was dropped, because it waits for the marker which that step held.
6. Do not take the `AsyncStepGate` pause for these views.
7. Only `ViewMemoryExceeded` evicts. All other errors fail the commit as before (IMV-25).

### M3.3 Everything else that meets an evicted view (IMV-27 to IMV-29)
1. `prepare_for_group_commit` skips evicted views. A refusal there leads to the exact path, as today.
2. `has_sync_dependents` ignores evicted views.
3. `wait_for_view_commit_ts` and `view_applied_commit_ts` check the view before the global frontier. A waiter is also woken by an eviction, through the publication that follows it.
4. `DROP`, `SHOW TABLES` and `DESCRIBE` keep working.

### M3.4 Switch the feature on
Set the default budget to 256 MiB. Document the eviction, the sizing rule and recovery in `OPERATIONS.md`.

### Tests
- `src/db/tests/view_eviction.rs` (needs hooks): each allocation of a step refused in turn, WAL failure after a prepared eviction, a commit racing an eviction under the fallback lock, and Stage 3 without allocations (`test_stage3_view_allocs`).
- `tests/in_memory_view_tests.rs`: the commit survives a reopen, downstream views are evicted at the same `commit_ts`, other views stay correct, `SUM` overflow still fails the commit, and a query that uses up `memory_limit_bytes` evicts nothing.
- `tests/concurrency_tests.rs`: readers during evictions get correct rows or `ViewEvicted`, never an empty or partial result.
- `CHECKPOINT` with an evicted view over a durable one.

**Done when:** no test can make a commit fail because an in-memory view is full.

---

## 8. Phase M4: `ASYNC`, Statistics, Benchmark

**Requirements:** IMV-35 to IMV-37.

### M4.1 Worker
**File:** `src/dbsp/view.rs` (`async_view_worker_loop`)

1. Register only a position pin (`update_view_watermark`), never a checkpoint pin. A position pin alone keeps the tables recorded.
2. CDC frames in the worker are charged to the view's pool (IMV-12).
3. Out of memory: reduce the burst to one commit, compact and retry, as today. If readers hold old runs, wait for them. When only the view's own memory is left, evict instead of calling `record_async_error`.
4. A frame that can never fit (`PermanentlyOversized`) also evicts.
5. On **any** terminal error, free the state and call `cdc.release_view(id)`. The worker does this itself, after its last `update_view_watermark`, so that the pin cannot come back.
6. The `SpillLimitExceeded` branch cannot be reached for these views. Assert this.

### M4.2 Statistics
`DatabaseStats.in_memory_views`, and `ViewMemoryStats` with peak and eviction time.

### M4.3 Benchmark and defaults
**File:** `src/bin/view-cdc-bench.rs`

1. Add a part `memory`: durable against in-memory, `SYNC` and `ASYNC`. Report commit latency (p50, p99), WAL and CDC bytes, and peak memory.
2. Use it to settle `RAM_FULL_MERGE_RATIO`, `RAM_MAX_RUNS` and the two defaults (Q4).
3. Record the results in `plans/inmemory_results.md`. Set no performance target before that.

### Tests
Equivalence for `ASYNC`, eviction while lagging, a slow reader that delays but does not cause an eviction, no pins left after eviction, failure or `DROP`, and the CDC log being reclaimed afterwards.

---

## 9. Phase T1: TTL for Durable Views

**Requirements:** TTL-1 to TTL-16. This phase **deletes user data automatically**. Its rule for every doubtful case is to keep the view.

### T1.1 Syntax and API (TTL-1 to TTL-3)
**Files:** `src/sql/binder/preprocess.rs` (`:680` for `ALTER`), `hir.rs`, `planner.rs`, `executor.rs:1123`, `src/db/views.rs`

1. Parse `WITH (ttl_secs = N)` in the option loop, and `ALTER MATERIALIZED VIEW ... SET (ttl_secs = N)` and `RESET (ttl_secs)` next to the CDC retention forms.
2. Values: 1 up to `u32::MAX` seconds (about 136 years). `0` is an error that points to `RESET`.
3. Add `set_view_ttl`, `view_ttl` and `ensure_no_open_txn`, as for other DDL.

### T1.2 Storage (TTL-8, TTL-9)
**Files:** `src/page/meta.rs`, `src/db/catalog.rs`, `src/bin/pax-inspect.rs`, `docs/STORAGE_FORMAT.md`

1. Add `view_ttl: BTreeMap<ViewId, u32>` (seconds) to `CatalogData` and `CatalogState`, following `event_time`. Idle time is not stored (D10).
2. Do **not** put it into `ViewCatalogEntry`. Its bytes are compared with every checkpoint and slot on open.
3. On decode, reject duplicate IDs, IDs without a view, and a TTL of 0.
4. `catalog_page_for` drops the entry together with the view, as it does for `event_time`.
5. `ALTER` takes `checkpoint_gate.read()` and `catalog_persist_lock`, logs the image, updates the state and syncs. It does not have to stop commits.

### T1.3 Counting use (TTL-4 to TTL-6)
**Files:** new `src/dbsp/usage.rs`, `src/dbsp/view.rs`, `src/sql/{mod,executor}.rs`, `src/cdc/reader.rs`, `src/db/views.rs`

```rust
pub(crate) struct ViewUsage {
    active: AtomicU64,       // top bit = closing
    last_end: AtomicU64,     // monotonic milliseconds
    clock: Arc<UsageClock>,  // Instant, replaceable in tests
}
pub(crate) struct ViewUse(Arc<ViewUsage>); // Drop: store last_end, then decrement
```

1. `last_end` is written **before** the count goes down. The expiry check reads the count first. It then either sees the view in use or sees the new time.
2. `ViewUse` holds only the counter, not the view, so a forgotten reader does not keep a dropped view's memory.
3. Start a use at these places, and nowhere else:

| Place | Held until |
| :--- | :--- |
| `execute_prepared`, for every view stamp | The call returns |
| `execute_session_stream` | `SqlBatchStream` is dropped |
| `snapshot_output`, `materialize_rows` | The call returns |
| `wait_for_view_commit_ts` | The call returns |
| `open_view_cdc_reader`, `..._with_snapshot` | The `CdcReader` is dropped |
| `ALTER`, `checkpoint_view`, `advance_view_event_time`, slot creation and removal | The call returns |
| `CREATE ... IF NOT EXISTS` that finds the view | The call returns |

4. In SQL, decide by the plan: `Explain`, `ExplainText` and `CreateMaterializedView` do not count, `ExplainAnalyze` does (fact 3). Statements without views must not allocate, because this is the path of every OLTP statement.
5. A failed operation does not count: end the use without updating `last_end`.
6. A durable slot counts as use while it exists. The expiry thread renews `last_end` for each view with a slot, using `cdc.references_view`.
7. A `MaterializedView` handle alone is not use. A direct read through a handle of a closing view still succeeds, as after `DROP` today.

### T1.4 Expiry thread (TTL-7, TTL-10 to TTL-12)
**File:** new `src/db/view_ttl.rs`

1. `ViewTtlSweeper` owns `Arc`s only: registry, `ViewDropper`, `CatalogWriter`, clock and statistics. It starts at the first TTL, on open or through DDL, like `ViewCheckpointer::ensure_running`.
2. It checks every tenth of the smallest TTL, at least 1 s and at most 60 s apart. A change of a TTL wakes it.
3. The idle time of every view starts at zero when the database opens. Nothing has to be loaded, and no grace period is needed.
4. The thread writes nothing except the drop of an expired view (TTL-10).
5. `Database::drop` stops and joins this thread **first**, before `cdc.close()`, because a drop in progress needs the log.

### T1.5 Dropping an expired view (TTL-14 to TTL-16)
**Files:** `src/dbsp/view.rs:2974` (`begin_drop`), `src/db/view_drop.rs`

1. Add `ViewRegistry::begin_expiry(view, ttl)`. Under the registry **write** lock:
   1. The same registration is still there and is not being dropped.
   2. It has no dependents, and `references_view` is false.
   3. Compare-and-swap `active` from 0 to `CLOSING`.
   4. Read `last_end` and the TTL **again**.
   5. Queue the catalog image, then set `dropping` and cancel, as `begin_drop` does.
   6. If any step fails, clear `CLOSING`.
2. A user operation that meets `CLOSING` takes the registry read lock, which waits for the decision, and looks the view up again by name and registration ID.
3. Use `views_in_order()` in reverse, so that dependents go before their sources.
4. **Failures (C2).** Before the image is queued: the view is intact, count the failure and try again at the next check. Afterwards: count it, keep the error, and do not retry, because the view is no longer registered.
5. On success, set `last_expired` and count it.

### Tests
- `src/db/tests/view_ttl.rs`, with the test clock and no sleeps:
  - One test per row of both tables in §10.2 of the spec.
  - Constant writes to the source tables do not keep a view alive (D8).
  - A stream, a subscription and a slot held longer than the TTL each keep it alive.
  - A read between the CAS and the second look at `last_end`, and a read that meets `CLOSING`.
  - Dependents, and WAL failure before and after the image is queued.
  - Between `CREATE` and expiry, the WAL does not grow, with and without reads of the view.
- `tests/view_ttl_tests.rs`: syntax, API, and reopen. The TTL survives it, and the idle time starts at zero again. After expiry and a reopen, the view, its files and its pins are gone. Changing the TTL of a view with a checkpoint and a slot, then reopening, succeeds.
- Decoder tests for damaged `view_ttl` data.
- Release build: readers against expiry, and expiry against `DROP`, `CHECKPOINT`, close and creation of a dependent.

**Docs:** `SQL.md` (with clear warnings that expiry deletes the view permanently, and that a restart starts the TTL again), `STORAGE_FORMAT.md`, `RUST_API.md`, `OPERATIONS.md`, `ARCHITECTURE.md`.

---

## 10. Phase T2: TTL for In-Memory Views

Needs M3 and T1.

1. Accept `IN MEMORY` together with `WITH (ttl_secs = N)`. The TTL stays in RAM and never reaches the catalog map.
2. The sweeper reads the TTL from the view, not from the catalog. It starts for in-memory views as well, although `view_checkpoints` does not.
3. A read of an evicted view fails and does not count as use. The view expires one TTL after its last successful use, and its budget claim returns.
4. A database with only in-memory TTLs writes no catalog images.

**Tests:** run the T1 suite for both kinds of view. Add expiry of an evicted view, the claim being reusable afterwards, and an unchanged WAL.

---

## 11. Requirement Traceability

| Requirement | Phase | Requirement | Phase |
| :--- | :--- | :--- | :--- |
| IMV-1 | S0.3, M2.2 | IMV-33, IMV-34 | M2.4 |
| IMV-2 to IMV-6 | M2.2 | IMV-35 to IMV-37 | M4.1 |
| IMV-7 to IMV-9 | M2.3 | IMV-38, IMV-39 | M2.3, tests in M2 |
| IMV-10 | M1.1 | TTL-1 to TTL-3 | T1.1 |
| IMV-11, IMV-12 | M2.1, M2.5, M4.1 | TTL-4 | S0.1, T1.3 |
| IMV-13 | M1.3 | TTL-5, TTL-6 | T1.3 |
| IMV-14 | M1.4 | TTL-7 | T1.4, T1.5 |
| IMV-15 | M1.2 | TTL-8, TTL-9 | T1.2 |
| IMV-16 to IMV-19 | M1.5 | TTL-10 to TTL-12 | T1.4 |
| IMV-20 to IMV-22 | M1.3, M2.5 | TTL-13 | S0.2 |
| IMV-23 to IMV-26 | M3.2 | TTL-14 to TTL-16 | T1.5 |
| IMV-27 to IMV-30 | M3.1 to M3.3 | §10.5 of the spec | T2 |
| IMV-31, IMV-32 | M2.4 | | |

---

## 12. Main Risks

| Risk | Consequence | Protection |
| :--- | :--- | :--- |
| A disk path is missed in M1 | Debug builds panic. In release builds the view is evicted too early | Backstop first (M1.2), and one test per site |
| A view is expired while in use | **Permanent data loss** | One CAS under the registry lock, a second look at the time, and only one place that starts a drop |
| A new way to read a view is added later and does not count as use | Expiry of a view in use | `snapshot_output` counts, and `snapshot_for_maintenance` is `pub(crate)` with a comment that says why |
| Stage 3 allocates or fails during an eviction | The commit sequencer stalls or panics | Everything is built before the WAL write, checked by the existing allocation counter |
| Full merges in RAM make single commits slow | High p99 latency for `SYNC` views | Measured in M4.3. The ratio is a constant that can be tuned |
| Moving the drop code (S0.2) changes `DROP` | Regressions in recovery | Own patch without other changes. `view_recovery_tests` and `src/db/tests/view_checkpoint.rs` must pass unchanged |

---

## 13. Differences Between Plan and Code

| Where | What was done instead | Why |
| :--- | :--- | :--- |
| Not in the plan (**C5**) | The CDC policy got **feeds**: tables whose changes a transaction keeps until its commit, without recording them | Transactions keep changes only for recorded tables. A `SYNC` in-memory view has no CDC pin, so every later commit would have failed with `CdcConsumerRaced` |
| M1.2 | A refusing `SpillManager` returns `MemoryLimitExceeded` and counts the attempt. It does not assert | With a nearly full pool, trying to spill is a legitimate way to find out that there is no room. Tests with ample memory check that the count stays zero |
| M1.4, last row | `flush_all_spines_to_disk` keeps its name | It is public, and still flushes for all other views |
| M1.5, step 4 | Merges choose the surviving rows first and admit only their size, in `spine/ram.rs`. `compact_runs_to_mem` is unchanged and only copies runs in from elsewhere | With space reserved for the whole input, a pool full of rows that cancel out could not be merged, and the view was evicted |
| M1.5, optimistic path | A commit that would exceed the merge ratio takes the exact path if the spine holds more than 1/16 of the limit | The optimistic path only adds runs. They grew to nine times the live state in a test |
| M2, M3 | Built together. The default budget was 256 MiB from the start | Both change the same code, and nothing was released between them |
| M3.1 | `ViewEvicted` also has `full_view` | The view that needs a larger limit is not always the one that was read |
| M4.1 | The default queue of a change subscriber is a quarter of the limit | The old default of 64 MiB is a whole view limit, so a stalled subscriber would have cost the view |
| Tests | Eviction tests are in `src/db/tests/in_memory_views.rs` | One file for all cases that need hooks |
