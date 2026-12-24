# Specification: In-Memory DBSP Materialized Views and View TTL

**Status:** Implemented as described here, see [the plan](../plans/inmemory_plan.md). The recommendations in §13 were followed.
**Scope:** Two features:
1. A materialized view whose state lives only in RAM, under a hard limit, and which disappears when the database closes (§3 to §9).
2. A TTL option for **all** materialized views, durable and in-memory, that drops a view once users stop using it (§10).

**Baseline:** `d5c07db`. Function names and statements about "today" refer to that commit.

---

## 1. Summary

```sql
CREATE MATERIALIZED VIEW hot_totals IN MEMORY (limit_bytes = 134217728) AS
SELECT account_id, SUM(amount) AS total FROM payments GROUP BY account_id;
```

An in-memory view uses the same optimizer, `DbspCircuit`, commit protocol and lock-free reads as a durable view. Three things differ:

| | Durable view (today) | In-memory view |
| :--- | :--- | :--- |
| After close or crash | Definition, checkpoint and history are restored | Gone. The application creates it again |
| State larger than its RAM budget | Overflows to `tmp_spill/*.spine` | Never written to disk. The view is **evicted** |
| Refused memory during a commit (`SYNC`) | The commit fails | The commit succeeds and the view is evicted |

Any view, of either kind, can also have a TTL:

```sql
CREATE MATERIALIZED VIEW daily_report WITH (ttl_secs = 604800) AS SELECT ...;
```

This view is dropped after 7 days without a user operation on it. Changes to its source tables do not count as use.

### 1.1 Why in-memory views

A durable view has costs that a cache-like view does not need:

- **Checkpoints** rewrite every changed spine in full, and `CHECKPOINT` waits for them.
- **CDC recording.** The checkpoint pin of a view forces every commit on its source tables to write a `LogicalDeltaChunk` to the WAL and a frame to the CDC log, and holds that history until the next checkpoint. This applies even to a `SYNC` view, which never reads the log after creation.
- **Open time.** `SYNC` views are replayed inside `Database::open`.
- **Catalog space.** All view definitions share one catalog page.
- **Disk latency in commits**, when a `SYNC` step compacts to a `.spine` file.

Live state is already temporary today: spines keep recent runs in RAM and overflow to files that are deleted on open. The work is therefore to remove the durable parts, and to make the engine correct when it may not overflow.

### 1.2 Goals

1. No view state on disk, at any time.
2. After creation, a `SYNC` in-memory view adds no WAL, CDC or view-file I/O.
3. An in-memory view never makes a user's commit fail for lack of memory.
4. A reader never gets stale or partial rows from a view that ran out of memory. It gets an error.
5. Same SQL coverage and same results as a durable view.
6. A view of either kind with a TTL is dropped after that time without use, and never while it is in use.

### 1.3 Non-goals

- Session-private views. An in-memory view is visible to every session of the open database.
- Rebuilding an evicted view automatically.
- Keeping the definition across restarts.
- Partial eviction, such as dropping cold groups.
- Durable CDC slots over an in-memory view.

---

## 2. Decisions

| # | Decision | Origin |
| :--- | :--- | :--- |
| D1 | Nothing survives a restart, including the definition | Chosen by the project owner |
| D2 | State is RAM-only with a hard limit per view | Chosen by the project owner |
| D3 | At the limit, a `SYNC` view is evicted and the commit goes on (§6) | Proposed |
| D4 | In-memory views have their own memory budget, separate from `exec.memory_limit_bytes` (§5.1) | Proposed |
| D5 | Creating a view may use `tmp_spill/` for its **input and workspace**, never for its state (§7) | Proposed, see Q1 |
| D6 | Both `REFRESH SYNC` and `REFRESH ASYNC` are supported (§8) | Proposed |
| D7 | Every view, durable or in-memory, can have a TTL after which it is dropped if unused (§10) | Chosen by the project owner |
| D8 | Use means a **user's** read or write on the view itself. Maintenance caused by writes to its source tables is not use | Chosen by the project owner |
| D9 | The TTL is optional. A view without one never expires | Proposed |
| D10 | The TTL is written once, when it is set. Idle time is never stored, so every open starts the full TTL again (§10.3) | Chosen by the project owner: write the state once |

**Reason for D3.** View state does not shrink because a commit was refused. If the commit failed, every later commit on those tables would fail as well, until someone dropped the view. A cache must not be able to stop writes.

**Reason for D4.** In the shared pool, a large query could take the memory a view needs for its next step and so evict it. Separate pools mean a view is evicted only because of its own size. For the views of one user, [FI-6](frt_improvements.md#fi-6-memory-for-views-per-user) chose a common pool: a user can still harm only itself.

---

## 3. User Interface

### 3.1 SQL

```
CREATE MATERIALIZED VIEW [IF NOT EXISTS] name [(col [, ...])]
    [IN MEMORY [(limit_bytes = N)]] [REFRESH SYNC | REFRESH ASYNC]
    [WITH (ttl_secs = N)]
    AS query

ALTER MATERIALIZED VIEW name SET (ttl_secs = N)
ALTER MATERIALIZED VIEW name RESET (ttl_secs)
```

- **IMV-1.** `IN MEMORY`, `REFRESH` and `WITH` may appear in any order, each at most once. `preprocess_create_mv_tokens` strips them, as it does `REFRESH` today. `WITH` and the two `ALTER` forms apply to both kinds of view and are specified in §10.
- **IMV-2.** `limit_bytes` is an integer from 1 MiB to 4 GiB minus one byte. Without it, `exec.in_memory_view_default_limit_bytes` applies. The upper bound exists because `EncodedKeys` uses `u32` offsets, so one run cannot hold more than 4 GiB of keys.
- **IMV-3.** `DROP MATERIALIZED VIEW`, `SELECT`, `DESCRIBE` and joins work as for a durable view. DDL stays forbidden inside an explicit transaction.
- **IMV-4.** `SHOW TABLES` reports the type `IN MEMORY MATERIALIZED VIEW`. `EXPLAIN DBSP CREATE MATERIALIZED VIEW ...` prints `Storage: InMemory(limit_bytes=N)`.
- **IMV-5.** Names share the namespace of tables and views. The name is free again after a restart, so a durable object may take it.
- **IMV-6.** `IF NOT EXISTS` compares names only, as today. It does **not** replace an evicted view.

### 3.2 Rust

```rust
impl Database {
    /// `limit_bytes: None` uses the configured default.
    pub fn create_in_memory_view(
        &self, name: &str, sql_query: &str,
        refresh_mode: ViewRefreshMode, limit_bytes: Option<usize>,
    ) -> Result<Arc<MaterializedView>>;

    /// Error if `name` is not an in-memory view.
    pub fn view_memory_stats(&self, name: &str) -> Result<ViewMemoryStats>;

    /// Any view. `None` removes the TTL.
    pub fn set_view_ttl(&self, name: &str, ttl: Option<Duration>) -> Result<()>;
    /// `None` if the view has no TTL.
    pub fn view_ttl(&self, name: &str) -> Result<Option<ViewTtl>>;
}

pub struct ViewTtl {
    pub ttl: Duration,
    pub idle: Duration, // zero while the view is in use
}

pub enum ViewStorage { Durable, InMemory { limit_bytes: usize } } // MaterializedView::storage()

pub struct ViewMemoryStats {
    pub limit_bytes: usize,
    pub used_bytes: usize,   // everything charged to the view's pool
    pub peak_bytes: usize,
    pub state_bytes: usize,  // current runs of all spines
    pub runs: usize,
    pub evicted_at: Option<u64>, // commit_ts
}
```

`used_bytes - state_bytes` is workspace plus old runs that readers still hold (§5.4). `DatabaseStats` gains `in_memory_views { views, budget_bytes, claimed_bytes, evictions, evicted_out_of_memory, evicted_failed }` and `view_ttl { expired, failures, last_expired, last_error }`.

### 3.3 Configuration (`ExecutionConfig`)

| Field | Proposed default | Meaning |
| :--- | :--- | :--- |
| `in_memory_view_budget_bytes` | 256 MiB | Upper bound for the sum of all view limits. `0` disables the feature |
| `in_memory_view_user_budget_bytes` | 0 | *Added by [FI-6](frt_improvements.md#fi-6-memory-for-views-per-user).* One pool for all views of a user, see IMV-10. `0` gives each view its own |
| `in_memory_view_default_limit_bytes` | 64 MiB | Limit of a view created without `limit_bytes` |
| `in_memory_view_default_limit_step_ms` | 0 | *Added by [FI-2](frt_improvements.md#fi-2-a-time-limit-for-views).* Computing time per commit of a view created without `limit_step_ms`, and the most that a view of a user can get. `0` means no limit |
| `in_memory_view_user_limit_step_ms` | 0 | *Added by FI-2.* The same for all views of a user together |
| `user_views_in_memory_only` | `false` | *Added by [FI-1](frt_improvements.md#fi-1-a-failing-view-must-not-stop-commits).* Whether users can create only in-memory views |

This budget comes **on top of** `exec.memory_limit_bytes` (512 MiB by default). `docs/CONFIGURATION.md` must say so where it covers sizing a process.

### 3.4 Errors

| Error | When |
| :--- | :--- |
| `ViewMemoryExceeded { view, requested, limit }` (new) | `CREATE` could not fit the view into its limit. Nothing is registered |
| `ViewEvicted { view, at_commit_ts, cause, reason }` (new) | Any read, barrier or subscription on an evicted view. `cause` is the view where it started: this one, or one it reads. `reason` is `OutOfMemory { requested, limit }` or `Failed(text)` |
| `InvalidConfig` | `limit_bytes` out of range, or the budget has no room for the claim. The message gives budget, claimed and requested bytes |
| `ViewNotIncremental` | A durable view reads an in-memory view |
| `SqlPlan` | An operation that needs durable state (§4.3) |

---

## 4. Identity and Catalog

### 4.1 Identifiers

**IMV-7.** In-memory views take their `ViewId` from an in-process counter that starts at `TEMP_ID_BIT`, as temporary tables do. `ViewId::is_in_memory()` tests that bit. Durable IDs, `next_view_id` and the meta page stay untouched, so a durable structure can never refer to an in-memory view by accident.

### 4.2 Registration

**IMV-8.** An in-memory view exists only in `ViewRegistry`. It has no `ViewCatalogEntry`, catalog image, WAL record or `ViewStore`, and its catalog page check is skipped.

Creation still ends under `checkpoint_gate.read()` and `commit_ddl_gate.write()`. It must also hold `catalog_persist_lock` while registering: `check_no_view_named` relies on that lock to keep a table and a view from taking the same name.

`begin_view_drop` and `finish_view_drop` skip their catalog, WAL and store phases for these views. They keep the registry, worker and CDC pin phases.

### 4.3 Dependencies and rejected operations

| Case | Result |
| :--- | :--- |
| In-memory view reads permanent tables or durable views | Allowed. `SYNC` over `ASYNC` stays rejected |
| In-memory view reads an in-memory view | Allowed |
| Durable view reads an in-memory view, `SYNC` or `ASYNC` | Rejected in `BoundViewPlan::bind`: its saved text could not be planned after a restart |
| Any view reads a temporary table | Rejected, as today |
| `DROP` or `RENAME` of a source | Rejected while the view exists, even if it is evicted. The error names the view |
| `create_*view_cdc_slot*`, `ALTER MATERIALIZED VIEW ... CDC RETENTION`, `checkpoint_view` | Rejected with `SqlPlan` |
| `advance_view_event_time` | Rejected in v1 (Q3) |
| `open_view_cdc_reader[_with_snapshot]` | Allowed. Subscriptions are in memory already |

**IMV-9.** Durable checkpoints must ignore in-memory views. `checkpoint_sync` and `initial_output` capture every view in `sync_closure`, and `capture` returns an error for a failed view. Without a filter, **an evicted in-memory view would make `CHECKPOINT` of its durable upstream fail**. `sync_closure` and `sync_children` therefore need a variant that returns durable views only.

**Known cost.** A `SYNC` in-memory view over a durable `SYNC` view gives the upstream view a dependent, which moves the upstream's commits from the optimistic group-commit path to the exact path. `has_sync_dependents` must ignore evicted views, so that eviction ends this cost.

---

## 5. Memory Model

### 5.1 One pool per view

**IMV-10.** Each view owns a `MemoryManager::new(limit_bytes, 1.0)` without a parent. With ratio 1.0, `should_spill()` can never be true, so the pressure branches in the spine and consolidator code stay inactive without extra conditions. *Changed on 2026-12-24 by [FI-6](frt_improvements.md#fi-6-memory-for-views-per-user):* if `in_memory_view_user_budget_bytes` is set, the manager of a view that a user created is a child of the pool of this user, also with ratio 1.0. `limit_bytes` is then only an upper bound. Views of the host have no parent.

**IMV-11.** `CREATE` first claims `limit_bytes` from the budget and fails if the sum of claims would exceed it. The claim lives inside the `MemoryManager`, so it is returned when the last reservation holder is gone. A reader that outlasts `DROP` therefore still counts, and the budget stays an upper bound on tracked bytes. *Changed by FI-6:* with a pool per user, the first view of the user claims the size of the pool, and later ones claim nothing. The claim lives inside the pool, which every view and reservation in it keeps alive. If the pool is full, the view that needs more is evicted, although another one may be the reason.

**IMV-12.** The pool is charged for all operator and output spines, the workspace of each step, the async worker's CDC frames, subscriber queues, and old runs held by readers. By default a subscriber may queue at most a quarter of the limit, and is cut off beyond that, so that a stalled one does not cost the view. In the pool of a user, it may also queue at most an eighth of what is left, because many views can have a stalled one.

"Hard limit" refers to **tracked** bytes, with the same accuracy as `exec.memory_limit_bytes` today. Allocator overhead and circuit metadata are not tracked.

### 5.2 RAM-only spines

**IMV-13.** `SpineFactory` gets a placement for **state** and one for **workspace**, each `Spillable` or `RamOnly`. In a live in-memory view, both are `RamOnly`. A `RamOnly` spine never contains `SpineRun::OnDisk`. If its input delta is on disk, the rows are copied into RAM runs. That happens during creation, and also in live commits: a durable upstream view may spill the delta it hands on. The copy is made where the view scans its upstream, so that the delta is charged to the right pool as well.

**IMV-14.** These sites write to disk today and need a RAM path that returns `MemoryLimitExceeded` when memory runs out:

| Site | Why it writes today |
| :--- | :--- |
| `ColumnarSpine::prepare_from_staged_runs_inner` | Budget, or **L0 and L1 full**. The second happens regardless of memory |
| `ColumnarSpine::compact_prepared_update` | Merged run over budget |
| `stage_unkeyed_batch`, `stage_incoming_keyed_batch` | Refused allocation, via `spill_oversized_batch` |
| `SpineRunStager::push`, `finish` | Budget, or **`LEVEL_FANOUT` staged runs** |
| `DeltaConsolidator`: `finish`, `finish_with_wide_runs`, `stage_wide_chunk`, `package_sorted_consolidated_ram` | Budget, refusal, or **more than 8 runs** |
| Right-count builder in `dbsp/ops/join.rs` | Budget, or `LEVEL_FANOUT` runs |
| `temp_sort_spine` in `SpineGroupByOp` | Creates `SpineBacking::ephemeral` directly and bypasses the factory |
| `WindowPartition` in `SpineWindowOp` | Spills through `ExecContext::for_spill_eval` |
| `flush_all_to_disk`, called by the recursion operator, the async worker and `flush_all_spines_to_disk` | Explicit. Must become an in-RAM compaction |

**IMV-15 (backstop).** The factory of a live in-memory view holds a `SpillManager` that refuses to create a file, before the file exists. Reaching it is a bug: debug builds assert, and release builds treat it as memory exhaustion. The guarantee then does not depend on the table above being complete.

### 5.3 Compaction in RAM

Today L0 and L1 are in RAM and L2 and above are on disk. A RAM-only spine keeps all levels in RAM.

- **IMV-16.** When a level reaches `LEVEL_FANOUT` runs, merge it into the next one. *Changed on 2026-12-23 by [FI-10](frt_improvements.md#fi-10-do-not-rewrite-the-whole-view-for-a-few-changes):* a run larger than all others together belongs to no level. The views of a commit share a budget for these merges, and a merge beyond it waits for a later commit. A spine with 24 runs or more does not wait.
- **IMV-17.** When the runs above the largest run exceed half its size, merge everything. Size-tiered levels alone let a small but frequently updated view hold several times its live size in retractions. On disk that is cheap. Under a hard limit it causes eviction. The ratio is a constant to be confirmed by benchmark. The optimistic commit path, which only adds runs, hands over to the exact path when this ratio is exceeded and the spine holds more than 1/16 of the limit. Otherwise runs of changed rows pile up until no merge fits any more. In the pool of a user, 1/16 of what is left counts instead of the limit.
- **IMV-18.** Compaction is optional work. If a merge is refused memory, install the runs unmerged and try again at the next step. A spine with more than 32 runs counts as out of memory, which bounds the cost of reads.
- **IMV-19.** A merge may need at most its inputs plus one copy of its output. `compact_runs_to_mem` currently also holds a second copy of the output while it concatenates, so it must build into pre-sized buffers. The surviving rows are chosen first, and only their size is admitted: a nearly full pool is often full of rows that cancel out.

**Sizing rule for the documentation:** by IMV-17 and IMV-19 a full merge needs up to 1.5 times the largest run as input, plus the output. Plan for a limit of about **2.5 times the live state, plus the largest single commit's delta and workspace**.

### 5.4 Readers

Readers hold `Arc`s to immutable runs, so a slow `SELECT` keeps old runs alive after a merge replaced them.

- **IMV-20.** Those runs stay charged to the view, because they do occupy memory. One reader holds at most one version of the **output** spine. Operator state is never held by readers.
- **IMV-21.** Merge buffers of a reader are charged to the reader. SQL scans already do this. `SpineSnapshot::scan_all`, used by `materialize_rows` and Rust callers, charges the snapshot's own manager. The published snapshot of an in-memory view must therefore carry the **database** manager. Its runs keep their own reservations.
- **IMV-22.** Conversely, a step reads upstream deltas through snapshots bound to **its own** pool. Otherwise pressure in the shared pool could evict the view, which D4 rules out.

---

## 6. Eviction

### 6.1 Handling a refused step

`commit_deltas_with_publish` prepares each view before the WAL write. If the step of an in-memory view runs out of its pool:

1. Drop the step, compact the view's spines in RAM, smallest first, and prepare once more. Compaction does not change the contents, so it is safe whatever the commit's outcome. It coordinates with other writers as `flush_all_spines_to_disk` does today.
2. If that fails too, record an **eviction** for this view in place of a prepared step.
3. Do the same for every `SYNC` view downstream of it, without preparing them: their input is lost. By §4.3 all of these are in-memory views.
4. Go on with the commit.

**IMV-23.** An eviction takes effect in Stage 3, in `commit_ts` order, exactly where the step would have been applied. If the commit aborts, or fails because of some other view, the eviction is discarded and the view stays live and correct.

**IMV-24.** Stage 3 stays infallible and does not allocate. The view's state moves into `RetiredViewResources` and is freed after `commit_publish_state` is released.

**IMV-25.** *Replaced on 2026-12-23 by [FI-1](frt_improvements.md#fi-1-a-failing-view-must-not-stop-commits).* Before, only memory exhaustion evicted, and other errors failed the commit. Now everything that evaluating the query can report evicts, such as `SUM` overflow or a recursion limit. The commit still fails for errors of storage, for a full spill space and for a cancelled step. Merging and preparing again (steps 1 and 2) happens only if memory ran out.

**IMV-26.** The async pause (`AsyncStepGate::pause`) is skipped for these views. Async workers do not use this pool, so pausing them frees nothing here.

**IMV-27.** The optimistic path never evicts. A refusal there leads to the exact path, as today.

### 6.2 State of an evicted view

```mermaid
stateDiagram-v2
    [*] --> Seeding: CREATE
    Seeding --> [*]: does not fit (ViewMemoryExceeded)
    Seeding --> Live: registered
    Live --> Live: commit applied
    Live --> Evicted: memory exhausted or query failed at commit N
    Live --> [*]: DROP or close
    Evicted --> [*]: DROP or close
```

**IMV-28.** An evicted view stays registered, so its name yields a clear error and not "not found". It holds no state and commits skip it.

**IMV-29.** Every consumer gets `ViewEvicted`:

- **New reads.** The check and the snapshot must be one atomic operation. If a reader checks first and takes the snapshot afterwards, an eviction in between makes it return **an empty table as a valid result**. `MaterializedView::snapshot_output` therefore becomes fallible and tests the state under the `output_snapshot` lock.
- **`wait_for_view_commit_ts` and `view_applied_commit_ts`.** For `SYNC` views these use the global frontier, which moves on after an eviction. They must check the view first.
- **Subscriptions.** They deliver what is queued, then the error, through the existing `ViewCdcHub::fail`.

A scan that already holds a snapshot finishes normally. Its data was correct when it started.

**IMV-30.** A commit can collect deltas for a view that another commit evicts before this one takes the view's `fallback_lock`. The state must be checked again under that lock.

**Recovery** is `DROP` and `CREATE`, usually with a larger limit. The budget claim is returned at `DROP`, once the last reader is done.

---

## 7. Creation

The three phases of `create_materialized_view_from_graph` stay: pin a snapshot, scan without blocking writers, then catch up and register. The changes:

**IMV-31.** Skip everything that serves a reopen: `plan_saved_view`, the initial checkpoint, `publish_view`'s store and catalog work, and `view_checkpoints.ensure_running`.

**IMV-32 (D5).** During `bootstrap_from_snapshot`, workspace is `Spillable` on the shared pool and state is `RamOnly` on the view's pool. This is needed because the bootstrap stages the **whole projected input** before any operator runs. With a RAM-only workspace, `SELECT COUNT(*) FROM t` would need memory for all of `t` to compute one row. The spilled files hold a temporary copy of base rows, and are gone before the view is registered. Workspace becomes `RamOnly` before the catch-up replay.

**IMV-33.** If the view's own pool is exhausted during creation, fail at once with `ViewMemoryExceeded`. The current code treats any `MemoryLimitExceeded` in the catch-up as passing pressure and may fall back to a full scan **while blocking all writers**. For a view that does not fit, that stall would be pointless.

The CDC frames read during catch-up are input, not state, and are charged to the shared pool. Only the circuit's steps use the view's pool, which makes this rule exact.

**IMV-34.** Catch-up reads the CDC log, so source tables are recorded while the view is being created. The seed pin is released once the view is registered. After that, a `SYNC` view holds no pin, and tables with no other consumer are no longer recorded.

**IMV-34a.** Transactions keep row changes only for tables that the CDC policy records, and a commit without them fails with `CdcConsumerRaced` if a view needs them. The policy therefore also has **feeds**: tables whose changes a transaction keeps until its commit, without recording them. A `SYNC` in-memory view feeds on its transitive source tables from its registration until it is dropped or evicted. Pin and feed are exchanged while no commit can run.

**Existing behaviour that applications will meet more often:** a transaction that wrote to a source table before `CREATE` and commits after it can fail with `CdcConsumerRaced`. Because in-memory views are created at every start, the documentation should advise creating them before serving writes.

---

## 8. `REFRESH ASYNC`

An async view tails the CDC log, so its source tables are recorded as long as it exists. It avoids checkpoints and spilling, but not CDC I/O. The documentation must say that only `SYNC` achieves goal 2.

- **IMV-35.** The view registers a position pin (`update_view_watermark`) and never a checkpoint pin. Pins are held in memory only, so nothing remains after a restart.
- **IMV-36.** Out of memory, the worker shrinks its batch to one commit, compacts, retries, and then evicts the view. If readers hold old runs, it waits for them first. A `SYNC` view cannot wait like this, because a commit is waiting for it.
- **IMV-37.** Any terminal error of the worker releases the state **and the CDC pin**. A failed durable view keeps its pin on purpose, for a retry after reopening. An in-memory view has no such retry, and keeping the pin would hold history for nothing.

---

## 9. Recovery and Shutdown

**IMV-38.** `Database::open` does nothing for in-memory views, whether or not they had a TTL. There is nothing to find or clean up beyond the existing `tmp_spill/` sweep, which covers a crash during creation.

**IMV-39.** In-memory views change no on-disk format. The TTL of **durable** views adds one map to the catalog page (TTL-9).

---

## 10. TTL for All Views

### 10.1 Option

- **TTL-1.** `ttl_secs` is an integer of at least 1. The option works the same for `SYNC` and `ASYNC`, durable and in-memory views. Without it, a view never expires, so existing behaviour does not change.
- **TTL-2.** `ALTER MATERIALIZED VIEW ... SET` adds or changes the TTL and `RESET` removes it. As with other DDL, neither may run inside an explicit transaction.
- **TTL-3.** Expiry is a real drop with the effect of `DROP MATERIALIZED VIEW`. For a durable view the definition, checkpoints and history are deleted **permanently**. The documentation must say this next to the syntax.

### 10.2 What counts as use

| User operation on the view | Use? |
| :--- | :--- |
| Executing a query, prepared or not, that names the view, including one whose scan the optimizer removes | Yes, from start until the result is closed |
| Rust reads: `snapshot_output`, `materialize_rows` | Yes |
| `wait_for_view_commit_ts` | Yes, while waiting |
| An open view CDC subscription | Yes, while open |
| A durable CDC slot on the view | Yes, while it exists. `DROP` refuses such a view today |
| User writes to the view: `ALTER MATERIALIZED VIEW`, `checkpoint_view`, `advance_view_event_time` | Yes |
| `CREATE ... IF NOT EXISTS` that finds the view | Yes. Otherwise the view could expire between this statement and the first read |

| Not use | Reason |
| :--- | :--- |
| Applying source-table changes, `SYNC` or `ASYNC` | D8 |
| Background and database-wide checkpoints, compaction, recovery | Internal work |
| Reads by the engine to feed or create a dependent view | Internal work. TTL-7 protects the source |
| `SHOW`, `DESCRIBE`, `EXPLAIN` without `ANALYZE`, `PREPARE`, statistics | They inspect the view and do not read its rows. Monitoring would otherwise keep every view alive |
| Operations that fail, such as a read of an evicted view | Nothing was read |

`INSERT`, `UPDATE` and `DELETE` on a view are rejected today. If they are ever supported, they count as user writes.

**TTL-4.** Internal and user reads share `snapshot_output` today. They need separate entry points, so that maintenance never counts as use. This goes together with the change in IMV-29.

### 10.3 Measuring idle time

- **TTL-5.** Each view keeps a count of active uses and the time the last one ended. Starting and ending a use costs atomic operations only: no lock, no I/O and no WAL record on the read path. The view is idle while the count is zero.
- **TTL-6.** Idle time is measured with the monotonic clock. A wall-clock correction must never delete views.
- **TTL-7.** A view that other views read does not expire, because `DROP` would be refused. Its own idle time still runs. Once its last dependent is gone, it expires at the next check if it is past its TTL. A dependent without a TTL therefore keeps its sources alive.
- **TTL-8 (D10).** Idle time is kept in RAM only. Every open starts it at zero, after a crash as well as after a clean close. A view therefore never expires earlier than one full TTL after an open, and time while the database is closed does not count.
- **TTL-9.** For durable views, only the TTL is stored in the catalog, as `view_ttl: BTreeMap<ViewId, ttl_secs>`, next to `event_time`.

  It must **not** be a field of `ViewCatalogEntry`. Its encoding is part of every view checkpoint and durable slot, and is compared byte for byte on open. A changed TTL would make `Database::open` fail with `ViewCheckpointCorrupt` or `CdcCorrupt`.
- **TTL-10.** The TTL is written by `CREATE` (in the catalog image it writes anyway) and by `ALTER` (one image). Using a view, leaving it unused, checking for expiry and closing the database write nothing. Expiry itself writes what `DROP` writes.
- **TTL-11.** Consequence: a view expires only if the database stays open for at least one TTL without anyone using the view. A database that is restarted more often than that never expires it. The documentation must say so next to the syntax.

In-memory views keep their TTL in RAM as well.

### 10.4 Expiry

- **TTL-12.** One thread, `fdb-view-ttl`, starts with the first TTL. It checks every tenth of the smallest TTL, but at least 1 s and at most 60 s apart. A view is dropped **no earlier** than its TTL. It may be dropped later by one interval plus the time the drop takes.
- **TTL-13.** The thread cannot hold a `Database`, whose `Drop` has to stop and join it. `catalog` and `catalog_persist_lock` are owned by `Database` directly, so the state that `begin_view_drop` and `finish_view_drop` need must move behind a shared `Arc`. Both `DROP` and the thread then use the same code. The checkpoint thread is not reused, because a long checkpoint would delay expiry.
- **TTL-14 (race with users).** Expiry must close the view atomically with the check that it is unused:
  1. Under the registry write lock, the thread changes the use count from zero to a "closing" mark with one compare-and-swap, and checks the idle time and dependents again. If any check fails, the view stays.
  2. A user operation that meets the mark waits for the registry lock and looks again. It then either finds the view gone, or proceeds because the drop did not start.

  An operation that has started therefore always finishes, and a view is never dropped under it. An explicit `DROP` behaves as it does today.
- **TTL-15.** Views are dropped one at a time, dependents before their sources. A failed drop is counted in `DatabaseStats`, keeps its error in `last_error`, and does not stop the thread. A drop that failed before it was queued in the WAL left the view as it was, and is tried again at the next check. After that point the view is already gone from memory, and the next open decides whether it still exists, as for a failed `DROP`.
- **TTL-16.** After expiry the name is unknown, like after `DROP`: queries fail with "not found" and prepared statements with "dropped or replaced". `last_expired` holds the name of the latest expired view, so that an operator can tell expiry from `DROP`.

### 10.5 Interaction with eviction

Expiry and eviction are separate. Eviction (§6) happens for lack of memory and leaves the name with an error. Expiry happens for lack of use and removes the view. An evicted view cannot be read, so with a TTL it expires that long after its last successful use, which also returns its budget claim.

---

## 11. Testing

Databases under test use a local disk, not tmpfs or NFS. Limits are small (1 to 8 MiB) to keep the tests cheap. Suites: `tests/in_memory_view_tests.rs` and `tests/view_ttl_tests.rs` for public behaviour, `src/db/tests/in_memory_views.rs` and `src/db/tests/view_ttl.rs` for cases that need a movable clock, refused memory or failed writes.

| Area | Cases |
| :--- | :--- |
| **Equivalence** | Extend `differential_matrix_tests.rs`: every supported query shape gives the same rows as its durable twin and as a batch query, under random inserts, updates and deletes |
| **No disk I/O** | After creation, thousands of commits leave `views/` absent and the spill manager's created-file count unchanged. For `SYNC`, the CDC byte count is unchanged too, and WAL growth equals a run without the view |
| **RAM paths** | Each row of IMV-14 has a test that used to reach the disk path, with the backstop assertion active |
| **Eviction** | The commit succeeds and the base rows survive a reopen. Reads, barriers and subscriptions return `ViewEvicted`. Downstream views are evicted at the same `commit_ts`. Other views stay correct |
| **Eviction is undone by abort** | Inject a WAL failure after the eviction was prepared. The view stays live and matches a batch query |
| **Error separation** | Each kind of error in a query evicts the view and those that read it, on both commit paths. An I/O error while reading a durable view fails the commit and does not evict |
| **Isolation of pools** | A query that exhausts `memory_limit_bytes` never evicts a view |
| **Space** | A small view updated many times stays within the bound of §5.3 |
| **Creation** | `COUNT(*)` over a table far larger than the limit succeeds. A view that does not fit fails without a gated scan, returns its claim and leaves no files |
| **Durable neighbours** | `CHECKPOINT` succeeds with a live and with an evicted in-memory view over a durable one. A durable view over an in-memory one is rejected |
| **Restart** | After close and after a simulated crash the view is gone, its name is free, and no CDC pin remains |
| **Concurrency** (release build) | Readers during evictions see correct rows or `ViewEvicted`, never an empty or partial result. Also: concurrent commits on one view, `DROP` during a step, and a commit racing an eviction (IMV-30) |
| **Memory refusals** | Use the existing `refuse_nth_admission` helper to refuse each allocation of a step in turn. Each run ends in success or a clean eviction |

**TTL** (`tests/view_ttl_tests.rs`, with an injected clock instead of sleeps, for durable and in-memory views):

| Area | Cases |
| :--- | :--- |
| **D8** | Constant writes to the source tables do not keep an unread view alive, `SYNC` or `ASYNC` |
| **Use** | Each row of the first table in §10.2 resets or holds the clock, and no row of the second does |
| **Long operations** | A result stream, subscription or slot held longer than the TTL keeps the view |
| **Dependents** | A source outlives its TTL while a dependent exists, and expires after it |
| **Durable views** | After expiry and a reopen, the view, its files and its CDC pins are gone. The TTL survives a reopen, and the idle time starts at zero after a clean close and after a crash. Apart from `CREATE`, `ALTER` and expiry, a TTL adds no WAL bytes, whether the view is used or not |
| **`ALTER`** | Changing the TTL of a view with a checkpoint and a durable slot, then reopening, succeeds (TTL-9) |
| **Races** (release build) | Reads against expiry either succeed in full or report that the view is gone. Also expiry against `DROP`, `CHECKPOINT`, close, and creation of a dependent |
| **Failure** | An injected WAL failure during expiry leaves the view usable, and the next check drops it |

**Benchmark.** Add an in-memory mode to `view-cdc-bench` and compare commit latency (p50, p99), WAL and CDC bytes, and peak memory with a durable view. Use it to settle the ratio in IMV-17. Set no performance target before a baseline exists.

---

## 12. Phases

| Phase | Contents | Done when |
| :--- | :--- | :--- |
| **M1: RAM-only spines** | IMV-10, 13 to 19. No user-visible change | Operators run with the refusing spill manager. Existing suites pass |
| **M2: `SYNC` views** | SQL, API, budget, catalog, creation: IMV-1 to 9, 11, 12, 20 to 22, 31 to 34, 38, 39 | Equivalence, no-I/O, creation and restart tests pass |
| **M3: Eviction** | IMV-23 to 30 | Eviction and concurrency tests pass |
| **M4: `ASYNC` and statistics** | IMV-35 to 37, `DatabaseStats`, benchmark | Async tests pass and benchmark results are recorded |
| **T1: TTL for durable views** | TTL-1 to 16. Does not depend on M1 to M4 | TTL tests pass for durable views |
| **T2: TTL for in-memory views** | §10 applied to in-memory views, §10.5. Needs M3 and T1 | TTL tests pass for both kinds |

Until M3 is complete, an exhausted `SYNC` view fails the commit, as a durable one does. M2 must therefore not be released on its own.

Each phase updates the documentation it affects: `SQL.md`, `DBSP_ZSETS.md`, `CONFIGURATION.md`, `ERRORS.md`, `RUST_API.md` and `OPERATIONS.md` (what to do about an evicted view, and how to tell that a view expired). T1 also updates `STORAGE_FORMAT.md` for the catalog map. The format stays V1 without migration, as `AGENTS.md` requires.

---

## 13. Open Questions

1. **Temporary files during creation (D5).** The proposal lets creation spill its input. The strict alternative keeps all of it in RAM, so a view over a large table could be created only if the projected table fits the limit, however small the result. *Recommendation: allow it.*
2. **Eviction or failed commit (D3).** Should `CREATE` offer a choice, such as `ON LIMIT FAIL COMMIT`, for users who prefer a refused write to a lost view? *Recommendation: not in v1. It is easy to add later.*
3. **Event-time floors.** `advance_view_event_time` lets a windowed view discard old state, which is valuable under a hard limit. Floors are stored in the catalog and also restrict writers, so an in-memory floor needs its own rule for being lifted at eviction. *Recommendation: the first addition after v1.*
4. **Defaults.** 256 MiB in total and 64 MiB per view are estimates, not measurements. The M4 benchmark agrees with the sizing rule and shows that 64 MiB holds about 100,000 groups of a simple sum ([results](../plans/inmemory_results.md)). Both defaults were kept.
