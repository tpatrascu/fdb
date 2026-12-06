# Independent Principal Engineer Audit — Commit `9e88e40` ("Phase 3 Plan Component 4")

- **Target Commit:** `9e88e401a756e2c2564615224c1caede83caf409` (`vectorized_optimizer_dbsp_spine phase 3 plan comp 4 impl`)
- **Plan Input:** [`progress/phase3_vectorized_push_pipelines.md`](../../progress/phase3_vectorized_push_pipelines.md) — **Component 4** (plus Design Decisions 1–6, Detailed Breakdown §4, §7) & [`specs/vectorized_optimizer_dbsp_spine_spec.md`](../../specs/vectorized_optimizer_dbsp_spine_spec.md) (§3.1, §3.3, §3.4, §4.1, §7.1–7.4)
- **Repository Baselines Inspected:** Exact `9e88e40` tree (via `git show`) **and** current `HEAD` (`50c29c6`), including all downstream consumers across Components 5–6 (`src/exec/pipeline/*.rs`, `src/sql/*.rs`).
- **Audit Mode:** Read-only code inspection, 5 serial specialized subagent investigations, independent lead verification, cross-cutting subsystem review, and read-only `cargo test` / `cargo clippy` / `rustfmt` checks. Zero application files modified.
- **Supporting Documents:** [`CHANGE_INVENTORY.md`](CHANGE_INVENTORY.md) | [`REQUIREMENTS.md`](REQUIREMENTS.md) | [`COVERAGE_MATRIX.md`](COVERAGE_MATRIX.md)

---

## 1. Executive Summary

Commit `9e88e40` (+1,977 / -3 LOC across 6 files) implements Phase 3 Component 4: the vectorized push-pipeline sources (`PaxMorselSource`, `IndexScanSource`, `ViewScanSource`, `ValuesSource`, `EmptySource`, `ConcatSource`), bound/limit/index-key coercion helpers, `OwnedPaxCursor` (`src/exec/mod.rs` + `src/db.rs`), CTE/result spooling (`SpoolBuffer`, `CteSpoolSink`, `SpoolSource`, `ResultBuffer`, `ResultSink`), and streaming operators (`FilterOp`, `ProjectOp`, `NegateOp`, `LimitOffsetOp`).

Subsequent commits (`1ae5d85`, `c11bb47`, `35ca13c`, `50c29c6`) remediated several defects originally shipped in `9e88e40`:
- Deduplicated `OwnedPaxCursor` (originally a ~240-line copy of `PaxRangeCursor` using raw Arrow `BatchCoalescer`) into shared `PaxCursorCore` + `ExecBatchCoalescer` (`50c29c6`).
- Added `SpoolSource::new_ordered` (`c11bb47`) and a small-spool thread fan-out guard (`50c29c6`).
- Added `ctx.is_cancelled()` checks across `scan.rs` sources (`50c29c6`) and `compact_sparse_views()` to `ViewScanSource`, `CteSpoolSink`, and `ResultSink` (`35ca13c`).

**What works well at `HEAD` (`50c29c6`):**
- Full test suite passes (`343/343` tests: 193 lib + 150 integration) with **0 Clippy warnings** and clean `rustfmt` in `src/exec/pipeline/{scan,spool,mod}.rs`.
- Numeric cross-type coercion (`coerce_index_eq_value`, `coerce_index_range_bound`, `numeric_comparison_pivot`) and `encode_scan_bounds` preserve `fdb`'s exact IEEE-754 `total_cmp` and integer boundary semantics, and `RowId(u64::MAX)` sentinel math in `eval_row_id_range` is exact.
- `PaxMorselSource` + `split_table_morsels` + `PaxCursorCore` MVCC snapshot consistency under concurrent splits, compactions, vacuum, and `ALTER TABLE ADD COLUMN` is sound, and canonical scan column ordering (`[_row_id?][_weight?][projection...]`) is consistent across `TableSchema`, `PaxLeafRef`, `OwnedPaxCursor`, `IndexScanSource`, and `planner.rs`.
- `SpoolSource`'s `OnceLock` + `AtomicUsize` (`Relaxed`) lock-free claiming, `FilterOp` / `ProjectOp` / `NegateOp` 0-column and lockstep Z-set weight handling (under `scheduler.rs`), and `PreparedStatement` parameter re-evaluation work cleanly on happy paths.

**Where the implementation falls short (22 confirmed defects live at `HEAD`):**
Passing tests conceal **6 High**, **13 Medium**, and **3 Low** confirmed defects — plus significant test-suite blind spots:
- **6 High defects (`F-001`–`F-006`):**
  - `IndexScanSource` acquires `TableHandle::smo_lock.read()` while holding `IndexHandle::smo_lock.read()`, **directly violating the documented global lock hierarchy** (`TableHandle::smo_lock -> IndexHandle::smo_lock`) and holding `index.smo_lock.read()` across all heap lookups, Arrow conversion, and `VecExpr` filtering, causing severe writer-preferring `RwLock` convoys (`F-001`; exhaustive lock-graph audit confirms **no AB-BA deadlock is currently reachable at `HEAD`**, but the latent deadlock and active writer starvation are confirmed).
  - `PaxMorselSource::new` folds flat CNF filters into a **degenerate depth-`O(N)` left-leaning `ColumnPredicate::And` chain**, defeating `binder.rs`'s balanced-tree stack-overflow protection in both `ColumnPredicate::eval` and `Drop` (`F-002`).
  - `IndexScanSource` **materializes the entire index scan upfront** into `local.pending: VecDeque<ExecBatch>` (breaking DD 6 lazy streaming whenever `limit_hint` is `None`, including `LIMIT ... OFFSET ...` and `execute_stream`) and **omits `compact_sparse_views()`** in `flush_chunk`, pinning full pre-filter 4,096-row `StringViewArray`/`BinaryViewArray` buffers in `local.pending` (`F-003`).
  - `PaxMorselSource`, `FilterOp`, and `LimitOffsetOp` also **omit `compact_sparse_views()`**, leaking megabytes of uncompacted sparse byte-view buffers into `SqlSession::execute_stream` and `DistinctSink` (`F-004`).
  - Parameterized **`LIMIT $1 = 0`** via `LimitOffsetOp` (e.g., `SELECT 1 / x FROM t LIMIT $1 OFFSET 0`, `VALUES (0) LIMIT $1`, or unoptimized `LIMIT 0`) **pulls and evaluates batch 1 through upstream operators before stopping**, failing with `division by zero` instead of short-circuiting like literal `LIMIT 0` (`F-005`).
  - `eval_row_id_range` **silently ignores non-numeric `_row_id` bounds** (`row_id_comparison_pivot == None`), swallowing type errors on queries like `WHERE _row_id >= 'abc' AND _row_id < 0` (`F-006`).
- **13 Medium defects (`F-007`–`F-019`):** `open_owned_pax_cursor` ignoring `ctx.config` (`F-007`); `eval_usize_limit` accepting `-0.5` as `0` / 32-bit truncation & `PaxMorselSource` `prev + n > lim` overflow (`F-008`); `ViewScanSource` bypassing MVCC snapshot inside `BEGIN`, stalling Stage 3 commits, and eager 3x full materialization (`F-009`); NULL/unsatisfiable bound short-circuiting & eager coercion breaking optimized-vs-unoptimized parity (`F-010`); unaligned heterogeneous schemas from `ConcatSource`/`execute_pipeline_plan`/`open_pipeline_plan_stream` (`F-011`); `ValuesSource` untyped `$1` stringification (`F-012`); `SpoolSource` missing cancellation + `SpoolBuffer` silent lifecycle violations (`F-013`); unchecked `usize` overflows on 0-column batches & `ValuesSource` (`F-014`); unvalidated public constructor invariants & OOB `projection` panic in `get_projected` (`F-015`); unbounded `encode_scan_bounds` key DoS & `IndexScanSource` `batch_cap = lim.max(1)` de-vectorization (`F-016`); `OwnedPaxCursor` 64-leaf CoW retention (even for `leaf_only = true`), missed parallel occupancy updates, and single-threaded morsel splitting (`F-017`); direct `PipelineSource` re-poll corruption after error (`F-018`); and **severe unit test defects** including a silently broken parallel `SpoolSource` test, a false-advertising `mvcc_recheck` test with `filters: &[]` and zero updates/deletes, vacuous `leaf_only` & pre-cancelled-only tests, and 0 unit tests for `ViewScanSource`, `OwnedPaxCursor`, and all 5 scan helpers (`F-019`).
- **3 Low defects (`F-020`–`F-022`):** Missing `ensure_active()` in `next_owned_pax_batch` & missing cancel checks (`F-020`); planner/architecture friction & `row_id_comparison_pivot` / access-path duplication (`F-021`); and API export/doc/ergonomic gaps (`F-022`).

---

## 2. Overall Implementation Verdict

**CHANGES REQUIRED (DO NOT ACCEPT AS COMPLETE WITHOUT REMEDIATING `F-001`–`F-010`, `F-013`, `F-015`, `F-019`)**

- **At commit `9e88e40`:** **DEFECTIVE / PREMATURELY CHECKED OFF.** In addition to all live defects below, `9e88e40` duplicated ~240 lines of `PaxRangeCursor` using raw `BatchCoalescer` (breaking 0-column coalescing), lacked `SpoolSource::new_ordered` (scrambling `ORDER BY` under parallelism), had zero `ctx.is_cancelled()` checks across all sources, omitted sparse view compaction everywhere, and shipped only 4 unit tests (with `index_scan_source_prefix_range_mvcc_recheck_and_limit` testing zero MVCC rechecks and `ViewScanSource`/`OwnedPaxCursor`/helpers completely untested).
- **At `HEAD` (`50c29c6`):** **FUNCTIONAL ON STANDARD OLAP HAPPY PATHS, DEFECTIVE ON CONCURRENCY/LOCK ORDER, STREAMING MEMORY DISCIPLINE, STACK SAFETY, AND EDGE-CASE SQL SEMANTICS.** All 6 High defects (`F-001`–`F-006`) and 13 Medium defects (`F-007`–`F-019`) remain live at `HEAD` and require targeted remediation before production/multi-GB HTAP use.

---

## 3. Requirement-by-Requirement Compliance Matrix

Requirement definitions are in [`REQUIREMENTS.md`](REQUIREMENTS.md).

| ID | Requirement Summary | Status at `9e88e40` | Status at `HEAD` (`50c29c6`) | Evidence & Linked Findings |
| :--- | :--- | :---: | :---: | :--- |
| **R01** | `OwnedPaxCursor` & `OwnedTransaction` cursor API | **FAIL** | **PARTIAL** | `9e88e40` duplicated ~240 LOC of `PaxRangeCursor` with raw `BatchCoalescer` (fixed into `PaxCursorCore` in `50c29c6`). Live at `HEAD`: ignores `ctx.config` (`F-007`), retains 4–64 CoW-pinning `Buffer`s even when `leaf_only = true` & skips parallel occupancy stats (`F-017`), misses `ensure_active()` in `next_owned_pax_batch` (`F-020`), 0 direct unit tests (`F-019`). |
| **R02** | `RowIdBounds` & `LIMIT`/`OFFSET` evaluators | **PARTIAL** | **PARTIAL** | `u64::MAX` / float math in `eval_row_id_range` is exact, but non-numeric `_row_id` bounds silently ignored (`F-006`), `NULL` short-circuits erroring upper bound (`F-010`), `eval_usize_limit` accepts `-0.5` as `0` and truncates on 32-bit (`F-008`), `row_id_comparison_pivot` duplicated (`F-021`), 0 unit tests (`F-019`). |
| **R03** | Index key coercion helpers | **MET (untested)** | **MET (untested)** | `coerce_index_eq_value` & `coerce_index_range_bound` verified exact against `SqlNumber`, `numeric_comparison_pivot`, and `encode_scan_bounds`, but eager invocation breaks empty-table parity (`F-010`) and has 0 direct unit tests (`F-019`). |
| **R04** | `PaxMorselSource` | **FAIL** | **PARTIAL** | Core morsel splitting, MVCC consistency, and `ColumnPredicate` pushdown work, but `9e88e40` lacked cancel checks (added in `50c29c6`). Live at `HEAD`: left-leaning `O(N)` `ColumnPredicate::And` stack overflow (`F-002`), missing `compact_sparse_views()` (`F-004`), ignores `ctx.config` (`F-007`), `prev + n > lim` overflow (`F-008`), single-thread morsel splitting waste (`F-017`), weak tests (`F-019`). |
| **R05** | `IndexScanSource` | **FAIL** | **FAIL** | Lock-order violation + long `index.smo_lock.read()` convoy (`F-001`), eager full-scan materialization + missing `compact_sparse_views()` (`F-003`), bound short-circuit/eager coercion (`F-010`), silent bound truncation & OOB `projection` panic (`F-015`), unbounded `encode_scan_bounds` key DoS & `batch_cap = lim.max(1)` de-vectorization (`F-016`), non-poisoned error re-poll (`F-018`), false-advertising `mvcc_recheck` test (`F-019`). |
| **R06** | `ViewScanSource` | **FAIL** | **PARTIAL** | `35ca13c` added `compact_sparse_views()`, `50c29c6` added cancel checks (except post-loop `F-020`). Live at `HEAD`: bypasses MVCC snapshot inside `BEGIN`, stalls Stage 3 commits under `view.inner.read()`, eager 3x full-width materialization (`F-009`), non-poisoned error re-poll (`F-018`), dead `filter` field (`F-021`), **0 unit tests** (`F-019`). |
| **R07** | `ValuesSource` & `EmptySource` | **PARTIAL** | **PARTIAL** | `EmptySource` clean. `ValuesSource`: untyped `$1` stringification (`F-012`), unchecked `offset + target_batch_size` (`F-014`), non-poisoned error re-poll (`F-018`), unverified chunking tests (`F-019`). |
| **R08** | `ConcatSource` | **PARTIAL** | **PARTIAL** | Streams sequentially, skips empty batches, preserves heterogeneous weights, `max_parallelism == 1`. Live at `HEAD`: unaligned heterogeneous branch schemas leak out of `execute_pipeline_plan`/`open_pipeline_plan_stream` (`F-011`), non-poisoned error re-poll (`F-018`), thin tests (`F-019`). |
| **R09** | `SpoolBuffer`, `CteSpoolSink`, `SpoolSource` | **FAIL** | **PARTIAL** | `9e88e40` lacked `new_ordered`, `compact_sparse_views`, and small-spool threshold (fixed in `c11bb47`/`35ca13c`/`50c29c6`). Live at `HEAD`: `SpoolSource::next_batch` ignores `ctx.is_cancelled()`, `SpoolBuffer` silent lifecycle violations & empty-batch handling (`F-013`), unchecked `sum()` overflow (`F-014`), broken parallel unit test (`F-019`), one-shot API undocumented (`F-022`). |
| **R10** | `ResultBuffer` & `ResultSink` | **PARTIAL** | **MET (minor gaps)** | `35ca13c` added `compact_sparse_views()`. Coordinator `combine()` + `take_batches()` work cleanly; minor `Mutex` poison unwrap (`F-022`) and limited direct unit tests (`F-019`). |
| **R11** | `FilterOp`, `ProjectOp`, `NegateOp` | **PARTIAL** | **PARTIAL** | 0-column and weighted semantics work under `scheduler.rs`. Live at `HEAD`: `FilterOp` omits `compact_sparse_views()` (`F-004`), `ProjectOp::new` `debug_assert_eq!` silent truncation in release (`F-015`), `NegateOp` needless `RecordBatch` clone (`F-022`), minimal edge-case unit tests (`F-019`). |
| **R12** | `LimitOffsetOp` | **PARTIAL** | **PARTIAL** | Single-threaded slicing and early stop work on positive limits, but omits `compact_sparse_views()` (`F-004`), parameterized `LIMIT $1 = 0` pulls & evaluates batch 1 before stopping (`F-005`), unchecked `local.emitted += take_len` (`F-014`), missing edge-case tests (`F-019`). |
| **R13** | Wiring, exports, checklist & static checks | **PARTIAL** | **PARTIAL** | 0 `tokio`, 0 new `unsafe`, 0 Clippy warnings and clean `rustfmt` in `pipeline/{scan,spool,mod}.rs`; Component 4 types omitted from crate root `src/lib.rs`, plan doc stale (`txn.pax_cursor` vs `OwnedPaxCursor`), and `9e88e40` checked `[x]` prematurely (`F-022`). |
| **R14** | Unit & integration test quality & coverage | **FAIL** | **FAIL** | Only 4 unit tests in `9e88e40` (6 at `HEAD`); silently broken parallel `SpoolSource` test, false-advertising `mvcc_recheck` test, vacuous `leaf_only` & pre-cancelled-only tests, and 0 unit tests for `ViewScanSource`, `OwnedPaxCursor`, and all 5 scan helpers (`F-019`). |

---

## 4. Findings Ranked by Severity

All 22 findings below are **confirmed defects** independently verified against exact source lines. Each explicitly states its origin (`9e88e40` vs post-`9e88e40` / cross-module) and live status at `HEAD` (`50c29c6`).

---

### `F-001` — `IndexScanSource` Violates the Documented Global Lock Hierarchy (`IndexHandle::smo_lock -> TableHandle::smo_lock`) and Causes Index Writer Starvation / `RwLock` Convoys

- **Severity:** High | **Confidence:** High
- **Origin:** Introduced in `9e88e40` — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scan.rs:582–617` (`IndexScanSource::next_batch`)
  - `src/index/mod.rs:439–480` (`index_scan_range`)
  - `src/btree/mod.rs:9–22, 539` (global lock order documentation & `point_get_with_sweeper`)
  - `src/db.rs:2121–2139` (`get_projected`)
  - Contrast: `src/exec/pipeline/join.rs:1109–1140` (`IndexNestedLoopJoinOp::process` releases `index.smo_lock.read()` before calling `txn.get_projected`)
- **Relevant Plan Requirement:** `R05` (Spec §3.1 L99; Plan §4 L98)
- **Description:**
  `src/btree/mod.rs:9–12` specifies the strict global lock hierarchy:
  `checkpoint_gate -> index_maintenance_lock -> unique_lock -> TableHandle::smo_lock -> IndexHandle::smo_lock -> page latches` (and `catalog -> TableHandle::schema`).
  `txn.index_scan_range(...)` acquires `IndexHandle::smo_lock.read()` (`src/index/mod.rs:439`) and holds it across the entire scan and every `on_row_id(rid)` callback. Inside that callback, `IndexScanSource::next_batch` invokes `txn.get_projected(...)` — which acquires `Database::catalog.read()`, **`TableHandle::smo_lock.read()`**, `TableHandle::schema.read()`, buffer-pool frame latches, `TxnManager::state.read()`, and `HintSweeper` mutex — AND invokes `self.flush_chunk(...)` (Arrow conversion + `VecExpr` filtering) **while still holding `IndexHandle::smo_lock.read()`**.
  *(Exhaustive call-graph verification confirms **no AB-BA deadlock is currently reachable at `HEAD`**, because all current write paths in `src/db.rs` release `TableHandle::smo_lock` before taking `IndexHandle::smo_lock`, and `index_scan_range` drops the index leaf `PageReadGuard` before calling `on_row_id`. However, the lock-order inversion is a confirmed invariant violation and the writer convoy is actively reachable today.)*
- **Concrete Failure Scenario:**
  1. **Active writer-preferring `RwLock` convoy on Linux:** Thread A runs a range `IndexScanSource` over 100k rows with disk-resident heap pages or heavy `VecExpr` residual filters, holding `index.smo_lock.read()` for seconds. Thread B triggers an index leaf split (`index_insert`) or `VACUUM` (`prune_index_entries`), queuing on `index.smo_lock.write()`. Because Linux `std::sync::RwLock` is writer-preferring, **every subsequent `index.smo_lock.read()` caller** (all concurrent `INSERT`/`UPDATE`/`DELETE` index probes and other `IndexScanSource` queries) stalls behind Thread B; writers already holding `TableHandle::unique_lock` / `index_maintenance_lock.read()` also stall `unique_lock` and `vacuum`.
  2. **Latent AB-BA deadlock:** Any future maintenance or write path legitimately following the documented `TableHandle::smo_lock -> IndexHandle::smo_lock` lock order immediately deadlocks with `IndexScanSource`.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/scan.rs:582-615 (HEAD) — called while index.smo_lock.read() is held
  txn.index_scan_range(self.index_id, lower, upper.as_deref(), |rid| {
      ...
      let Some(row) =
          txn.get_projected(self.table_id, rid, Some(self.projection.as_slice()))?
      else { return Ok(true); };
      ...
      if chunk_rows.len() >= batch_cap {
          return self.flush_chunk(&mut chunk_rows, &mut local.pending, &mut emitted, ctx);
      }
      Ok(true)
  })?;
  ```
- **Recommended Fix:**
  Replace the monolithic callback hold with a **chunked fence-key index cursor** (analogous to `PaxRangeCursor`): under a brief `index.smo_lock.read()`, collect up to `chunk_size` candidate `(RowId)`s and record the next continuation key, **drop `index.smo_lock.read()`**, and then perform `txn.get_projected`, `rows_to_record_batch`, and `VecExpr` filtering outside the index lock. (This also resolves `F-003`!)
- **Suggested Regression Test:**
  Add a concurrency test in `tests/concurrency_tests.rs` where a long-running `IndexScanSource` (or `SqlSession::execute_stream` paused after batch 1) runs concurrently with indexed `INSERT`s causing leaf splits (`index.smo_lock.write()`), verifying writers complete without blocking on the reader's heap lookups or stream pause.

---

### `F-002` — `PaxMorselSource::new` Builds a Left-Leaning `O(N)` `ColumnPredicate::And` Chain, Defeating Flat-`AND` Stack-Overflow Protection

- **Severity:** High | **Confidence:** High
- **Origin:** Introduced in `9e88e40` — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scan.rs:256–267` (`PaxMorselSource::new`)
  - `src/exec/mod.rs:1177–1181` (`ColumnPredicate::eval`)
  - `src/sql/expr.rs:1164–1183` (`fold_balanced_col_pred`)
  - `src/sql/binder.rs:4924–4963` (`check_ast_expr_budget`)
- **Relevant Plan Requirement:** `R04` (Plan §4 L97; security / robustness against adversarial SQL)
- **Description:**
  `check_ast_expr_budget` (`src/sql/binder.rs:4924–4963`) explicitly does **not** increment nesting depth for flat `AND` chains, allowing up to ~2,730 conjuncts (`MAX_EXPR_NODES = 8192`) — and even more after predicate pushdown combines filters across derived tables/views — relying on balanced tree folding (`fold_balanced_col_pred` at `src/sql/expr.rs:1164`). `PaxMorselSource::new` defeats this safeguard by folding pushable CNF conjuncts linearly into a left-leaning `ColumnPredicate::And` chain of depth `N`.
- **Concrete Failure Scenario:**
  Execute `SELECT id FROM t WHERE id != 1 AND id != 2 AND ... AND id != 2500` on a worker thread (default 2 MiB stack in debug builds or constrained thread stacks). `PaxMorselSource::new` builds a depth-2,500 `ColumnPredicate::And` chain; both `ColumnPredicate::eval` (`exec/mod.rs:1177`, recursive) and compiler-generated recursive `Drop` for `Box<ColumnPredicate>` recurse 2,500 frames deep and overflow the thread stack, aborting the process. Direct callers of `PaxMorselSource::new` with large `filters` hit guaranteed stack overflow.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/scan.rs:256-264 (HEAD & 9e88e40)
  let mut pushed_pred: Option<ColumnPredicate> = None;
  for f in filters {
      if let Some(cp) = try_to_column_predicate(f, batch_col_types, ctx.params) {
          pushed_pred = Some(match pushed_pred {
              Some(prev) => ColumnPredicate::And(Box::new(prev), Box::new(cp)),
              None => cp,
          });
      }
  ```
- **Recommended Fix:**
  Collect pushable predicates into `Vec<ColumnPredicate>` and fold them into a balanced tree of height `O(log N)` (reusing `fold_balanced_col_pred` or storing `Vec<ColumnPredicate>` directly in `PaxMorselSource` and evaluating iteratively). Also consider iterative `Drop` or `ColumnPredicate::AndAll(Vec<ColumnPredicate>)`.
- **Suggested Regression Test:**
  Spawn a worker thread with a 1 MiB stack and execute a SQL query (and direct `PaxMorselSource::new` test) with 2,500 flat `id != i` conjuncts, asserting it succeeds without stack overflow.

---

### `F-003` — `IndexScanSource` Eagerly Materializes the Entire Index Scan Upfront (Breaking Lazy Streaming) and Omits `compact_sparse_views()`

- **Severity:** High | **Confidence:** High
- **Origin:** Introduced in `9e88e40` (missed when `35ca13c` compacted `ViewScanSource`) — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scan.rs:508–546, 568–632` (`IndexScanSource::flush_chunk`, `next_batch`)
  - `src/sql/planner.rs:1198–1205` (`limit_hint` disabled whenever `OFFSET` is present)
- **Relevant Plan Requirement:** `R05` (Plan DD 6 L29–32; §4 L98; Spec §3.4, §7.4)
- **Description:**
  1. **Non-streaming eager materialization:** On the first `next_batch()` call, `IndexScanSource` executes `txn.index_scan_range(...)` to completion, performing every heap `txn.get_projected` lookup and pushing **every** surviving `ExecBatch` into `local.pending: VecDeque<ExecBatch>` (while also accumulating every visited `RowId` in an unbounded `seen_rids: HashSet<RowId>`). Whenever `limit_hint` is `None` (including `SqlSession::execute_stream`, any query with `OFFSET` because `planner.rs:1199` requires `bound_offset.is_none()`, or any query with a post-scan filter/join), `IndexScanSource` materializes the **entire** matching range into RAM before emitting batch 1.
  2. **Uncompacted sparse `Utf8View`/`BinaryView` buffers:** `flush_chunk` filters (`eb.filter(&mask)?`) and slices (`eb.slice(0, rem)`) 4,096-row batches and pushes them directly into `local.pending` **without calling `eb.compact_sparse_views()?`** (contrast `ViewScanSource` at `scan.rs:715`).
- **Concrete Failure Scenario:**
  1. `SELECT id, big_doc FROM articles WHERE cat = 'news' OFFSET 10 LIMIT 5` (or `execute_stream("SELECT * FROM articles WHERE cat = 'news'")` stopped after 1 batch) over 500k matching rows: `IndexScanSource` eagerly scans all 500k index entries, performs 500k heap lookups, and buffers all 500k rows in `local.pending` before `LimitOffsetOp` / the stream caller even sees row 1.
  2. `SELECT big_doc FROM articles WHERE cat = 'news' AND flag = 1` where `flag = 1` has 0.1% selectivity and `big_doc` is 4 KiB: each 4,096-row chunk builds a ~16 MiB `StringViewArray`, filters to ~4 rows, and queues the uncompacted batch in `local.pending` — pinning **~1.6 GiB** of dead string buffers in RAM for ~400 surviving rows.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/scan.rs:522-544 (HEAD)
  let mut eb = ExecBatch::new(rb);
  for f in &self.filters {
      let mask = f.eval_bool_mask(&eb.batch, ctx.params)?;
      eb = eb.filter(&mask)?;
      if eb.is_empty() { return Ok(true); }
  }
  ...
  pending.push_back(eb); // <-- NO compact_sparse_views(); runs to full scan completion on first next_batch()!
  ```
- **Recommended Fix:**
  1. Immediately add `eb = eb.compact_sparse_views()?;` before `pending.push_back(eb)` in `flush_chunk`.
  2. Convert `IndexScanSource` to a truly streaming **chunked fence-key index cursor** (fetching 1 chunk per `next_batch()` call with `index.smo_lock.read()` dropped between chunks, also fixing `F-001`).
  3. In `planner.rs:1199`, push `limit + offset` (checked/saturating) as `limit_hint` when `bound_offset.is_some()` and `bound_limit.is_some()`.
- **Suggested Regression Test:**
  1. Stream a 10,000-row indexed table via `SqlSession::execute_stream` and drop after batch 1, asserting `stats.rows_scanned <= target_batch_size` (fails today: scans all 10,000 rows).
  2. Filter an indexed table containing 2 KiB `VarChar` values with 1% selectivity via `IndexScanSource` and assert each emitted batch's `StringViewArray` data buffer bytes are bounded near surviving payload size (`<= 2x`).

---

### `F-004` — `PaxMorselSource`, `FilterOp`, and `LimitOffsetOp` Omit `compact_sparse_views()`, Leaking Uncompacted Byte-View Buffers into `execute_stream` and `DistinctSink`

- **Severity:** High | **Confidence:** High
- **Origin:** Introduced in `9e88e40` (`35ca13c` compacted `ViewScanSource`/`CteSpoolSink`/`ResultSink` but missed these three) — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scan.rs:346–376` (`PaxMorselSource::next_batch`)
  - `src/exec/pipeline/spool.rs:271–272` (`FilterOp::process`)
  - `src/exec/pipeline/spool.rs:417–420` (`LimitOffsetOp::process`)
  - Downstream uncompacted consumers: `src/exec/pipeline/scheduler.rs:497–502` (`StageStepperState`), `src/sql/executor.rs:140, 191–204` (`SqlBatchStream` / `align_batch_schema`), `src/exec/pipeline/agg.rs:1137–1147` (`DistinctSink::consume`)
- **Relevant Plan Requirement:** `R04`, `R11`, `R12` (Plan DD 6; Spec §3.4)
- **Description:**
  `ArrowPaxBatch::filter_with_predicate`, `ExecBatch::filter`, and `ExecBatch::slice` all retain (`Arc::clone`) the original `StringViewArray`/`BinaryViewArray` payload buffers (`src/exec/batch.rs:138–159`). Because `PaxMorselSource::next_batch`, `FilterOp::process`, and `LimitOffsetOp::process` return filtered/sliced batches without calling `.compact_sparse_views()?`, any consumer other than `CteSpoolSink`/`ResultSink` receives bloated byte-view buffers:
  1. **`SqlSession::execute_stream` / `PipelineBatchIter`:** For unweighted OLAP batches (`weights == None`), `into_nonzero_weights()` returns `self` verbatim and `align_batch_schema` does not compact.
  2. **`DistinctSink::consume` (`agg.rs:1140–1146`):** When all surviving rows in a sparse filtered batch are distinct (`new_indices.len() == n`), `DistinctSink` stores `batch.batch` verbatim in `local.kept_batches` until `finalize()`.
- **Concrete Failure Scenario:**
  Stream `SELECT big_text FROM docs WHERE rare_flag = 1` (or `SELECT DISTINCT big_text FROM docs WHERE rare_flag = 1`, or `SELECT big_text FROM docs OFFSET 4000 LIMIT 1`) over a table with 4 KiB `VarChar` values and 0.1% selectivity: each 1-to-4-row `ExecBatch` yielded by `execute_stream` (or held in `DistinctSink::kept_batches`) pins the entire ~16 MiB pre-filter 4,096-row `StringViewArray` data buffer.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/spool.rs:271-272 & 417-420 (HEAD)
  let filtered = batch.filter(&mask)?; // no compact_sparse_views()
  emit(filtered)
  ...
  let slice = if start == 0 && take_len == n {
      batch
  } else {
      batch.slice(start, take_len) // no compact_sparse_views()
  };
  ```
- **Recommended Fix:**
  Call `.compact_sparse_views()?` when rows were actually reduced in `PaxMorselSource::next_batch` (after `pushed_pred` / `residual_filters` / `limit_hint` slice), `FilterOp::process` (on the `0 < kept < n` path), and `LimitOffsetOp::process` (on the sliced path). `compact_sparse_views()` is O(1) when no byte-view columns are present and only copies when retained bytes exceed 2x used bytes.
- **Suggested Regression Test:**
  Test `PaxMorselSource`, `FilterOp`, `LimitOffsetOp`, and `SqlSession::execute_stream` over a 4,096-row batch with 2 KiB `VarChar` payloads filtered/sliced to 1 row, asserting the emitted `StringViewArray::data_buffers()` total byte length is `<= 8 KiB` (not `~8 MiB`).

---

### `F-005` — Parameterized `LIMIT $1 = 0` via `LimitOffsetOp` Pulls and Evaluates Batch 1 Through Upstream Operators Before Stopping

- **Severity:** High | **Confidence:** High
- **Origin:** Introduced in `9e88e40` (interacting with `planner.rs` / `plan.rs` in `c11bb47`) — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/spool.rs:386–388` (`LimitOffsetOp::process`)
  - `src/exec/pipeline/plan.rs:458–469` (`RuntimeState::build_ops`)
  - `src/sql/planner.rs:1197–1214` (`RelNode::TopK` limit_hint pushdown)
  - `src/sql/opt/rewrite.rs:1470–1474` (literal `LIMIT 0` -> `Empty`)
  - `src/exec/pipeline/scheduler.rs:156–185, 429–519, 1329–1338`
- **Relevant Plan Requirement:** `R12` (Plan DD 3 L20; §4 L101)
- **Description:**
  `LimitOffsetOp::process` only checks `if self.limit == Some(0) { return Ok(false); }` when its first input batch arrives — **after** `run_worker` / `StageStepperState` has already pulled batch 1 from the source and pushed it through all upstream operators (`FilterOp`, `ProjectOp`, `HashJoinProbeOp`, `IndexNestedLoopJoinOp`). While `rewrite.rs:1471` folds literal `LIMIT 0` to `RelNode::Empty`, parameterized `LIMIT $1` (bound to `0`) cannot be folded at compile time, and `planner.rs:1198–1205` cannot push `limit_hint` into `Values`, `Spool`, `Filter`, `Join`, `UnionAll`, `ViewScan`, unoptimized plans, or whenever `OFFSET` is present (`bound_offset.is_none()` is `false`).
- **Concrete Failure Scenario:**
  1. `SELECT 1 / x FROM (VALUES (0)) AS v(x) LIMIT $1` with `$1 = 0` -> returns **`Err(Error::SqlExec("division by zero"))`**, whereas literal `LIMIT 0` returns **`Ok(0 rows)`**.
  2. `SELECT 1 / x FROM t LIMIT $1` (`$1 = 0`, table `t` has `x = 0`) returns **`Ok(0 rows)`** (pushed to `PaxMorselSource::limit_hint`), whereas `SELECT 1 / x FROM t LIMIT $1 OFFSET 0` (`$1 = 0`) returns **`Err("division by zero")`**!
  3. `prepare_unoptimized("SELECT 1 / x FROM t LIMIT 0")` (where `t` has `x = 0`) returns **`Err("division by zero")`**, violating optimized-vs-unoptimized equivalence.
  4. Non-fallible `SELECT * FROM big_t JOIN other ... LIMIT $1` (`$1 = 0`) wastes scanning and probing an entire 4,096-row batch before stopping.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/spool.rs:386-388 (HEAD & 9e88e40)
  if self.limit == Some(0) {
      return Ok(false); // only reached AFTER source.next_batch + upstream ops already ran on batch 1!
  }
  ```
- **Recommended Fix:**
  1. In `RuntimeState::build_ops` / stage compilation (`plan.rs`), after evaluating and validating all `LIMIT`/`OFFSET` expressions (so invalid `OFFSET -1` still errors), if any `LimitOffset` op evaluates to `limit == Some(0)`, short-circuit the stage to `EmptySource` with no ops.
  2. For direct `Pipeline` / `LimitOffsetOp` callers, add `fn is_exhausted(&self) -> bool { false }` on `VectorizedOp` (returning `self.limit == Some(0)` in `LimitOffsetOp`) and check it before pulling batch 1 in `scheduler.rs` (`run_worker` and `StageStepperState`).
- **Suggested Regression Test:**
  Execute `SELECT 1 / x FROM t LIMIT $1 OFFSET 0`, `SELECT 1 / x FROM (VALUES (0)) AS v(x) LIMIT $1`, and `prepare_unoptimized("SELECT 1 / x FROM t LIMIT 0")` with `$1 = 0` (and `x = 0`), plus a direct `Pipeline` test with a panicking/failing `ProjectOp` + `LimitOffsetOp::new(Some(0), 0)`, asserting all return `Ok(0 rows)` with `batches_processed == 0`.

---

### `F-006` — `eval_row_id_range` Silently Ignores Non-Numeric `_row_id` Bounds, Swallowing Type Errors

- **Severity:** High | **Confidence:** High
- **Origin:** Introduced in `9e88e40` — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scan.rs:47–84` (`eval_row_id_range`)
  - Contrast: `src/sql/executor.rs:1229–1237` (`eval_row_id`) and `src/exec/pipeline/scan.rs:164–170` (`coerce_index_range_bound`)
- **Relevant Plan Requirement:** `R02` (Plan DD 3 L15–21; §4 L97)
- **Description:**
  When `row_id_comparison_pivot(&v)` returns `None` (for `VarChar`, `Bool`, `VarBytes`, `Timestamp`), `eval_row_id_range` silently skips tightening `start`/`end` instead of returning `Err(Error::SqlExec(format!("cannot compare UINT64 and {}", v.type_name())))`. Both `PointGet` (`executor.rs:1234–1235`) and `IndexScanSource` (`scan.rs:164–170`) properly return a type error.
- **Concrete Failure Scenario:**
  1. **Type error completely swallowed on a non-empty table:** `SELECT * FROM t WHERE _row_id >= 'abc' AND _row_id < 0` (or `WHERE _row_id >= $1 AND _row_id <= 10` with `$1 = 'abc'` when all rows have `_row_id > 10`). `bounds.lower` is silently ignored, `bounds.upper` yields an empty range (`Ok(None)`), `residual_filters` never executes, and the query silently returns **`Ok(0 rows)`** instead of **`Err("cannot compare UINT64 and VARCHAR")`**.
  2. **Empty-table divergence:** On an empty table, `WHERE _row_id = 'abc'` (`PointGet`) returns `Err("cannot compare UINT64 and VARCHAR")`, whereas `WHERE _row_id >= 'abc'` (`PaxMorselSource`) returns `Ok(0 rows)`.
  3. **Direct `PaxMorselSource` callers:** Passing `RowIdBounds` with a non-numeric bound without redundant `filters` silently scans and returns all rows.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/scan.rs:59-65 (HEAD & 9e88e40)
  if let Some((pivot, order)) = row_id_comparison_pivot(&v) {
      ...
      start = start.max(lo);
  } // <-- None silently ignored!
  ```
- **Recommended Fix:**
  Return `Err(Error::SqlExec(format!("cannot compare UINT64 and {}", v.type_name())))` whenever `row_id_comparison_pivot(&v)` returns `None` (matching `executor.rs:1234–1235`).
- **Suggested Regression Test:**
  Test `eval_row_id_range` directly with `Value::VarChar("abc")`, `Value::Bool(true)`, and `Value::Timestamp(0)`, and run SQL `SELECT * FROM t WHERE _row_id >= 'abc' AND _row_id < 0` on a non-empty table, asserting `Err(Error::SqlExec(...))`.

---

### `F-007` — `OwnedTransaction::open_owned_pax_cursor` Ignores `ExecContext::config` (`target_batch_size`, `cursor_chunk_leaves`)

- **Severity:** Medium | **Confidence:** High
- **Origin:** Introduced in `9e88e40` — **still present at `HEAD`**
- **File & Line References:**
  - `src/db.rs:2861–2891` (`OwnedTransaction::open_owned_pax_cursor`)
  - `src/exec/pipeline/scan.rs:269–270, 329–335` (`PaxMorselSource::new`, `next_batch`)
- **Relevant Plan Requirement:** `R01`, `R04` (Plan DD 2 L11–14; §4 L97)
- **Description:**
  `PaxMorselSource::new` reads `target_batch_size` and `worker_threads` from `ctx.config` to decide `leaf_only = limit_hint.is_some_and(|l| l < target_batch)` and `target_morsels`, but `PaxMorselSource::next_batch` calls `txn.open_owned_pax_cursor(...)` without passing `ctx.config`, and `src/db.rs:2889` hardcodes `self.db.config.exec.pax_scan_config()`.
- **Concrete Failure Scenario:**
  Open a `Database` with default `ExecutionConfig` (`target_batch_size = 4096, cursor_chunk_leaves = 64`). Run a pipeline with a custom `ctx.config = ExecutionConfig { target_batch_size: 64, cursor_chunk_leaves: 2, .. }` and `limit_hint = Some(100)`. `PaxMorselSource` sets `leaf_only = false` (`100 < 64` is false), expecting 64-row coalesced batches — but `OwnedPaxCursor` silently coalesces to **4,096 rows** and snapshots up to **64 leaves** per chunk. (Even `scan.rs:1218–1222`'s own test configures `ecfg.target_batch_size = 32` against a default-4096 DB, which is silently ignored.)
- **Supporting Evidence:**
  ```rust
  // src/db.rs:2882-2890 (HEAD & 9e88e40)
  Ok(OwnedPaxCursor::new(
      handle, schema, range, projection, include_row_id, include_weight,
      self.db.config.exec.pax_scan_config(), // ignores ctx.config!
  ))
  ```
- **Recommended Fix:**
  Pass `scan_config: PaxScanConfig` (`ctx.config.pax_scan_config()`) into `open_owned_pax_cursor`.
- **Suggested Regression Test:**
  Open a `Database` with `target_batch_size = 4096`, execute `PaxMorselSource` with `ctx.config.target_batch_size = 32` over 200 rows, and assert emitted batch sizes are `<= 32` (not `200`).

---

### `F-008` — `eval_usize_limit` Silently Accepts Negative Fractional Floats as `0` and Truncates on 32-Bit; `PaxMorselSource` `prev + n > lim` Can Overflow `usize`

- **Severity:** Medium | **Confidence:** High
- **Origin:** Introduced in `9e88e40` — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scan.rs:86–99` (`eval_usize_limit`)
  - `src/exec/pipeline/scan.rs:366–375` (`PaxMorselSource::next_batch` `limit_hint` slicing)
  - `src/sql/types.rs:423–440` (`float_to_integer`)
- **Relevant Plan Requirement:** `R02`, `R04` (Plan DD 3)
- **Description:**
  1. `eval_usize_limit` delegates directly to `coerce_value(v, DataType::Int64)?`. In `float_to_integer`, `(-0.9f64).trunc()` yields `-0.0` -> `Value::Int64(0)`, which passes `n >= 0` and silently executes `LIMIT -0.9` / `OFFSET -0.5` as **`0`** instead of rejecting a negative limit/offset. It also silently truncates `LIMIT 1.9` to `1` and accepts `Timestamp`/`VarChar` coercions.
  2. Line 89 casts `n as usize`, which on 32-bit targets silently truncates `LIMIT 4294967296` ($2^{32}$) to **`LIMIT 0`** and `LIMIT i64::MAX` to `usize::MAX`.
  3. In `PaxMorselSource::next_batch` (`scan.rs:372`), `if prev + n > lim` performs unchecked `usize` addition; if `lim == usize::MAX` (e.g., on 32-bit targets or direct API calls) or concurrent direct calls race on `emitted_rows`, `prev + n` panics in debug builds and wraps around in release builds.
- **Concrete Failure Scenario:**
  - `SELECT * FROM t LIMIT -0.5` or `SELECT * FROM t OFFSET -0.9` silently returns `0 rows` / all rows instead of `Error::SqlExec("LIMIT/OFFSET must be non-negative")`.
  - Direct call to `PaxMorselSource` with `limit_hint = Some(usize::MAX)` (or `LIMIT 9223372036854775807` on 32-bit) panics on `prev + n > lim` once `prev + n` overflows `usize`.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/scan.rs:88-90 & 368-374
  let n = match coerce_value(v, DataType::Int64)? {
      Value::Int64(n) if n >= 0 => n as usize,
      ...
  };
  ...
  let prev = self.emitted_rows.fetch_add(n, AtomicOrdering::Relaxed);
  if prev >= lim { return Ok(None); }
  if prev + n > lim { exec_batch = exec_batch.slice(0, lim - prev); }
  ```
- **Recommended Fix:**
  1. In `eval_usize_limit`: reject negative floats explicitly before truncation (e.g., check `x < 0.0` or require integer / exact integral values) and use `usize::try_from(n).unwrap_or(usize::MAX)` instead of `n as usize`.
  2. In `PaxMorselSource::next_batch`: replace `if prev + n > lim` with `if n > lim - prev` (safe since `prev < lim` is checked immediately above) and use a `fetch_update` / saturating update on `emitted_rows`.
- **Suggested Regression Test:**
  Unit-test `eval_usize_limit` with `Float64(-0.5)`, `Float32(-0.1)`, `Int64(-1)`, `Null`, `Float64(f64::NAN)`, and `UInt64(u64::MAX)`; unit-test `PaxMorselSource` with `limit_hint = Some(usize::MAX)`.

---

### `F-009` — `ViewScanSource` Bypasses MVCC Snapshot Isolation Inside `BEGIN`, Stalls Stage 3 Commits Under `view.inner.read()`, and Materializes All Columns/Rows Eagerly (~3x Peak RAM)

- **Severity:** Medium | **Confidence:** High
- **Origin:** Introduced in `9e88e40` (compaction added in `35ca13c`; interacts with `src/dbsp/view.rs` & `src/sql/planner.rs:860–914`) — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scan.rs:681–721` (`ViewScanSource::next_batch`)
  - `src/sql/views.rs:113–169` (`materialize_view_rows`)
  - `src/sql/planner.rs:860–914` (`RelNode::ViewScan` lowering)
  - `src/dbsp/view.rs:107, 115, 394, 718` (`DistinctView`/`GroupByView`/`JoinView` locks)
  - `src/sql/executor.rs:484, 491` (`ensure_no_open_txn` enforced only on DDL, not `SELECT`)
- **Relevant Plan Requirement:** `R06` (Plan DD 6; §4 L99; Spec §7.4)
- **Description:**
  1. **MVCC Snapshot Isolation / RYOW Violation inside `BEGIN`:** `ViewScanSource::next_batch` queries `db` directly via `prepared_view(db, ...)` + `materialize_view_rows(&view)`, completely ignoring `ctx.txn()`'s `Snapshot`. Inside an explicit `BEGIN` block, `SELECT * FROM mv` neither sees the transaction's own uncommitted writes nor isolates against concurrent transactions committed after `BEGIN`, causing non-repeatable reads, phantoms, and inconsistent joins between a snapshot-isolated base table and a live-head view.
  2. **Stage 3 Commit Publication Stall:** `snapshot()` holds `view.inner.read()` across a full `O(N)` deep-clone of the materialized view state. Concurrent commit Stage 3 (`PreparedGroupCommitViews::apply`, serialized under `publish_lock`) requires `view.inner.write()`, stalling all committing transactions behind large view scans.
  3. **~3x Peak RAM & No Projection Pushdown:** On the first `next_batch()`, `ViewScanSource` holds `view.snapshot()` + full `Vec<Vec<Value>>` (with `JoinView` expanding multiplicity `0..weight` via `row.clone()`) + all converted `ExecBatch`es in `local.pending` simultaneously, and always materializes **all** view columns even when dead-column pruning reduced `RelNode::ViewScan::cols` to 0 or 1 columns (e.g., `SELECT COUNT(*) FROM mv`).
- **Concrete Failure Scenario:**
  Open `BEGIN` (`t1`). Run `SELECT * FROM mv` -> sees `count = 10`. Another session commits an insert into the base table (`t2`). Inside `t1`, re-run `SELECT * FROM mv` -> sees `count = 11` while `SELECT COUNT(*) FROM base_table` in the same `t1` still sees `10`, breaking snapshot isolation.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/scan.rs:692-717 (HEAD)
  let db = ctx.db()?; // ctx.txn() never used
  let view = prepared_view(db, &self.view_name, self.registration_id)?;
  let rows = materialize_view_rows(&view); // O(N) clone under view.inner.read()
  for chunk in rows.chunks(chunk_size) { // eagerly builds ALL chunks before dropping `rows`
      let rb = rows_to_record_batch(&self.output_schema, chunk)?;
      ...
      local.pending.push_back(eb.compact_sparse_views()?);
  }
  ```
- **Recommended Fix:**
  1. Either reject/document `SELECT` from live DBSP views inside explicit `BEGIN` transactions until Phase 5 versioned/spine snapshots exist, or explicitly document the read-committed-head semantics in `docs/SQL.md`.
  2. Store the remaining `rows` (or cursor index) in `ViewScanLocal` and convert 1 `chunk_size` slice per `next_batch()` call (dropping `rows` lazily or converting via column projection `cols` without building unused columns).
- **Suggested Regression Test:**
  Add a unit test for `ViewScanSource` covering multi-chunk lazy emission, `filter: Some(VecExpr)`, `width` mismatch error (`scan.rs:695`), `rows_scanned`, and an integration test pinning the documented/enforced behavior of `SELECT * FROM mv` inside an explicit `BEGIN` block.

---

### `F-010` — Short-Circuiting on `NULL`/Unsatisfiable Bounds & Eager Bound Coercion Break Optimized-vs-Unoptimized SQL Error Parity

- **Severity:** Medium | **Confidence:** High
- **Origin:** Introduced in `9e88e40` — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scan.rs:54–77` (`eval_row_id_range`)
  - `src/exec/pipeline/scan.rs:250–254` (`PaxMorselSource::new`)
  - `src/exec/pipeline/scan.rs:433–491` (`IndexScanSource::new`)
  - Compare: `src/exec/vec_expr.rs:1767–1778` (NULL/empty-table evaluation) and `src/sql/expr.rs:1344` (`eval_constant_expr`)
- **Relevant Plan Requirement:** `R02`, `R03`, `R04`, `R05` (Plan DD 3)
- **Description:**
  1. **Short-circuiting on `NULL` / unsatisfiable bounds skips erroring sibling bounds:** In `eval_row_id_range`, if `bounds.lower` is `NULL`, `bounds.upper` is never evaluated. In `IndexScanSource::new`, if `eq_prefix[0]` is `NULL` or impossible (e.g. `Int64 = 1.5`), `break` skips evaluating `eq_prefix[1..]`, `range_lower`, and `range_upper`. In both `PaxMorselSource::new` and `IndexScanSource::new`, `limit_hint == Some(0)` skips all bound evaluation.
  2. **Eager bound coercion errors on empty tables where non-indexed scans succeed:** `IndexScanSource::new` and `eval_row_id_range` eagerly evaluate/coerce constant bounds before reading any rows, whereas `PaxMorselSource` (`try_to_column_predicate` falling back to `residual_filters` -> `VecExpr`) skips evaluation on empty tables (and skips `Timestamp` parse errors on all-NULL rows).
- **Concrete Failure Scenario:**
  1. Non-empty table `t(a INT64, b INT64)` with composite index `(a, b)`:
     `SELECT * FROM t WHERE a = NULL AND b = 1 / 0`
     - Unoptimized / full scan (`VecExpr`): SQL 3-valued `AND` does not short-circuit on `NULL` -> evaluates `1 / 0` -> **`Err("division by zero")`**.
     - Optimized (`IndexScanSource`): `eq_prefix[0]` is `NULL`, breaks before `b = 1 / 0` -> **`Ok(0 rows)`**.
  2. Empty table `t(ts TIMESTAMP)` with index on `ts`:
     `SELECT * FROM t WHERE ts = 'not-a-timestamp'`
     - Unoptimized (`PaxMorselSource`): **`Ok(0 rows)`**.
     - Optimized (`IndexScanSource`): **`Err("invalid timestamp ...")`**.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/scan.rs:438-446 (HEAD & 9e88e40)
  for (expr, &col_type) in eq_prefix.iter().zip(key_col_types.iter()) {
      let raw = eval_expr(expr, &[], params)?;
      match coerce_index_eq_value(raw, col_type)? {
          Some(v) => eq_vals.push(v),
          None => { satisfiable = false; break; } // skips evaluating remaining eq_prefix / range bounds!
      }
  }
  ```
- **Recommended Fix:**
  Evaluate all `eq_prefix`, `range_lower`, and `range_upper` expressions (and both `bounds.lower` and `bounds.upper` in `eval_row_id_range`) before returning `None` on unsatisfiability — or for `IndexScanSource`, if a bound fails constant evaluation/coercion on an index probe, decide consistently whether constant bound errors should either always be validated eagerly or fall back to residual `VecExpr` evaluation when the table is empty.
- **Suggested Regression Test:**
  Add differential `prepare_optimized` vs `prepare_unoptimized` tests for `WHERE a = NULL AND b = 1 / 0` (composite index), `WHERE _row_id >= NULL AND _row_id <= 1 / 0`, and `WHERE ts = 'bad'` on empty and non-empty tables.

---

### `F-011` — Unaligned Heterogeneous Schemas from `ConcatSource`, `execute_pipeline_plan`, and `open_pipeline_plan_stream` Break Downstream `ExecBatch::concat` / `ExecBatchCoalescer`

- **Severity:** Medium | **Confidence:** High
- **Origin:** Cross-module interaction between `9e88e40` (`ConcatSource`) and `c11bb47` (`planner.rs` / `plan.rs` / `join.rs`) — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scan.rs:794–845` (`ConcatSource`)
  - `src/sql/planner.rs:676, 953–988` (`RelNode::UnionAll` -> `SourceDesc::Concat`)
  - `src/exec/pipeline/plan.rs:632–659` (`execute_pipeline_plan`, `open_pipeline_plan_stream`)
  - `src/sql/executor.rs:140, 188–204` (`align_batch_schema` only applied inside `SqlBatchStream`)
  - `src/exec/pipeline/join.rs:1225–1227` (`concat_record_batches` single-batch shortcut)
- **Relevant Plan Requirement:** `R08` (Plan §4 L100; Spec §4.1)
- **Description:**
  `RelNode::UnionAll` lowers branches directly into `ConcatSource` without normalizing Arrow field names or nullability across branches, and `PaxMorselSource` produces `nullable = false` for `NOT NULL` columns whereas `plan.output_schema` uses `nullable = true` (`planner.rs:676`). While `SqlBatchStream::next_batch` papers over this via `align_batch_schema`, the public `execute_pipeline_plan` and `open_pipeline_plan_stream` APIs emit batches whose `RecordBatch::schema()` disagrees with both `plan.output_schema` and sibling batches from other `ConcatSource` branches. Similarly, `concat_record_batches` (`join.rs:1225–1227`) returns `batches[0].clone()` verbatim when `batches.len() == 1` instead of adopting `schema`.
- **Concrete Failure Scenario:**
  `CREATE TABLE t1 (a INT NOT NULL); CREATE TABLE t2 (b INT);`
  Execute `SELECT a FROM t1 UNION ALL SELECT b FROM t2` via `execute_pipeline_plan(&plan, &ctx)`. Batch 0 has schema `[a: Int32 NOT NULL]`, batch 1 has schema `[b: Int32 NULL]`, and `plan.output_schema` is `[a: Int32 NULL]`. Passing the returned `Vec<ExecBatch>` into `ExecBatch::concat(&plan.output_schema, &batches)` or `ExecBatchCoalescer::new(plan.output_schema, ...)` fails with **`Error::InvalidSchema`**.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/scan.rs:835-837 (HEAD) — yields branch batches with branch-local SchemaRef
  match src.0.next_batch_dyn(state, ctx)? {
      Some(batch) if !batch.is_empty() => return Ok(Some(batch)),
      ...
  }
  ```
- **Recommended Fix:**
  Give `ConcatSource` an optional/required target `SchemaRef` (zero-copy `RecordBatch::try_new` header alignment when `batch.batch.schema() != target_schema`), and align final output batches to `plan.output_schema` in `execute_pipeline_plan` / `open_pipeline_plan_stream` (and in `concat_record_batches`'s single-batch path).
- **Suggested Regression Test:**
  Execute `SELECT a FROM t1 UNION ALL SELECT b FROM t2` (with `t1.a NOT NULL`, `t2.b NULL`) through `execute_pipeline_plan` and `open_pipeline_plan_stream`, then pass all yielded batches to `ExecBatch::concat(&plan.output_schema, &batches)`, asserting `Ok`.

---

### `F-012` — `ValuesSource` + Untyped Parameter `VALUES ($1)` Silently Stringifies Numeric/Bool Parameters and Errors on Non-UTF8 `VarBytes`

- **Severity:** Medium | **Confidence:** High
- **Origin:** Cross-module interaction between `src/sql/binder.rs:2879–2911` and `9e88e40` (`ValuesSource` -> `rows_to_record_batch`) — **still present at `HEAD`**
- **File & Line References:**
  - `src/sql/binder.rs:2879–2911` (`BoundSetExpr::Values` defaults untyped params to `DataType::VarChar`)
  - `src/exec/pipeline/scan.rs:765–774` (`ValuesSource::next_batch` -> `rows_to_record_batch`)
  - `src/sql/types.rs:410–413` (`coerce_value` formats arbitrary types to `VarChar` and rejects non-UTF8 `VarBytes`)
- **Relevant Plan Requirement:** `R07` (Plan DD 3 L21; §4 L100)
- **Description:**
  When a `VALUES` query contains an untyped parameter (`VALUES ($1)`), `binder.rs:2907` assigns `DataType::VarChar` as the column's schema type. Because `ValuesSource` materializes evaluated values directly into `output_schema` via `rows_to_record_batch` -> `coerce_value`, `src/sql/types.rs:413` silently stringifies numeric/boolean parameters (`Int64(10)` -> `"10"`, `Int64(2)` -> `"2"`), corrupting downstream sorting and arithmetic, and fails with `invalid UTF-8` for binary `VarBytes` parameters.
- **Concrete Failure Scenario:**
  1. `SELECT * FROM (VALUES ($1), ($2)) AS v(x) ORDER BY x` with params `[Value::Int64(10), Value::Int64(2)]` returns **`["10", "2"]`** (lexicographic string order, typed as `VarChar`!) instead of `[2, 10]`.
  2. `SELECT x + 1 FROM (VALUES ($1)) AS v(x)` with `[Value::Int64(42)]` fails because `ValuesSource` emitted `VarChar("42")`.
  3. `SELECT * FROM (VALUES ($1)) AS v(x)` with `[Value::VarBytes(vec![0xFF])]` fails with `invalid UTF-8 casting VARBYTES to VARCHAR`.
- **Supporting Evidence:**
  ```rust
  // src/sql/binder.rs:2907
  ty.unwrap_or(DataType::VarChar),
  // src/exec/pipeline/scan.rs:773
  let rb = rows_to_record_batch(&self.output_schema, &evaled)?; // coerces to VarChar!
  ```
- **Recommended Fix:**
  Track unknown/untyped `VALUES` column types explicitly (or infer runtime Arrow column type on first non-null evaluated parameter in `ValuesSource` when a column is marked untyped, matching `VecExpr::Dynamic` semantics; or require explicit `CAST($1 AS ...)` at bind time with a clear `Error::SqlPlan` rather than silently stringifying).
- **Suggested Regression Test:**
  Execute `SELECT * FROM (VALUES ($1), ($2)) AS v(x) ORDER BY x` with `[Int64(10), Int64(2)]` and with `[VarBytes(vec![0xFF]), VarBytes(vec![0x01])]`, verifying values are not silently stringified.

---

### `F-013` — `SpoolSource::next_batch` Ignores `ctx.is_cancelled()` and `SpoolBuffer` Silently Violates Lifecycle Invariants

- **Severity:** Medium | **Confidence:** High
- **Origin:** Introduced in `9e88e40` (cancellation missed in `50c29c6`) — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/spool.rs:41–56` (`SpoolBuffer::push_batches`, `seal`, `batches`)
  - `src/exec/pipeline/spool.rs:126–160` (`SpoolSource::from_batches`, `next_batch`, `max_parallelism`)
- **Relevant Plan Requirement:** `R09` (Plan DD 5; §4 L100)
- **Description:**
  1. **Missing cancellation check:** Unlike all 5 non-empty sources in `scan.rs`, `SpoolSource::next_batch` (`spool.rs:141–144`) never checks `ctx.is_cancelled()`, so direct calls (or concurrent-cancel races) still advance `next_idx` and clone/return a batch.
  2. **Silent `SpoolBuffer` lifecycle corruption:**
     - `push_batches()` called *after* `seal()` silently appends to `self.staged` (invisible to `batches()`, leaking RAM until drop).
     - Calling `seal()` a second time silently discards `staged` (`let _ = self.finalized.set(batches);`).
     - Calling `batches()` *before* `seal()` silently returns `&[]`, making an unfinalized/skipped upstream stage indistinguishable from a legitimately empty spool (contrast `HashJoinState::table()`).
  3. **Empty batches in `SpoolBuffer` / `SpoolSource::from_batches`:** Neither filters out 0-row batches; `SpoolSource::next_batch` emits empty batches verbatim (inflating `batches_processed`), and `SpoolSource::max_parallelism` counts empty batches in `batches.len()` (spawning multiple threads for `[10_000_row_batch, empty, empty]`).
- **Concrete Failure Scenario:**
  - Direct caller polls `SpoolSource::next_batch` on a cancelled `ExecContext`: returns `Ok(Some(batch))` instead of `Ok(None)`.
  - Caller constructs `SpoolSource::from_batches(vec![large_batch, empty1, empty2, empty3])`: `max_parallelism` returns `4` and spawns 3 extra threads that pull empty batches and increment `batches_processed` with zero work.
  - Mis-wired stage reads an unsealed `SpoolBuffer`: silently produces 0 rows instead of an error.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/spool.rs:48-56 & 141-144 (HEAD)
  pub fn seal(&self) {
      let batches = std::mem::take(&mut *self.staged.lock().unwrap());
      let _ = self.finalized.set(batches);
  }
  pub fn batches(&self) -> &[ExecBatch] {
      self.finalized.get().map_or(&[], Vec::as_slice)
  }
  ...
  fn next_batch(&self, _local: &mut (), _ctx: &ExecContext<'_>) -> Result<Option<ExecBatch>> {
      let idx = self.next_idx.fetch_add(1, Ordering::Relaxed);
      Ok(self.buffer.batches().get(idx).cloned())
  }
  ```
- **Recommended Fix:**
  Add `if ctx.is_cancelled() { return Ok(None); }` and an early exhaustion guard (`load >= batches.len()`) in `SpoolSource::next_batch`; filter `!b.is_empty()` in `SpoolBuffer::push_batches`; reject/assert on post-`seal` pushes and double `seal()`; and expose `is_sealed()` (or check sealed state in `SpoolSource::init_local` / `next_batch`).
- **Suggested Regression Test:**
  Unit-test `SpoolSource::next_batch` with `cancelled = true`, `SpoolSource::from_batches` containing empty batches (`max_parallelism == 1` and empty batches skipped), and `SpoolBuffer` pre-seal / post-seal / double-seal invariants.

---

### `F-014` — Unchecked `usize` Overflow in `SpoolSource::max_parallelism`, `LimitOffsetOp::process`, and `ValuesSource::next_batch`

- **Severity:** Medium | **Confidence:** High
- **Origin:** `LimitOffsetOp` & `ValuesSource` introduced in `9e88e40`; `SpoolSource::max_parallelism` introduced in `50c29c6` — **all live at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/spool.rs:154` (`batches.iter().map(ExecBatch::num_rows).sum()`)
  - `src/exec/pipeline/spool.rs:419` (`local.emitted += take_len;`)
  - `src/exec/pipeline/scan.rs:761` (`local.offset + ctx.target_batch_size()`)
- **Relevant Plan Requirement:** `R07`, `R09`, `R12` (Plan §1 0-column batch support; security / panic safety)
- **Description:**
  1. `SpoolSource::max_parallelism` sums `ExecBatch::num_rows()` with unchecked `.sum::<usize>()`. Because 0-column `ExecBatch`es occupy `O(1)` memory regardless of `row_count`, two 0-column batches totaling `> usize::MAX` rows **panic in debug builds** and wrap around in release builds.
  2. `LimitOffsetOp::process` increments `local.emitted += take_len` unconditionally even when `self.limit == None` (`OFFSET`-only queries), overflowing `usize` on huge 0-column streams (or > 4B rows on 32-bit).
  3. `ValuesSource::next_batch` computes `local.offset + ctx.target_batch_size()` without saturation; `ExecutionConfig::validate()` imposes no upper bound on `target_batch_size`, so `target_batch_size = usize::MAX` panics on batch 2 (`local.offset > 0`).
- **Concrete Failure Scenario:**
  Create two 0-column `ExecBatch`es with `row_count = usize::MAX / 2 + 1` and pass them to `SpoolSource::from_batches` or `LimitOffsetOp::new(None, 0)`: debug build panics with `attempt to add with overflow`. Run `ValuesSource` with 2 rows and `target_batch_size = usize::MAX` (actually batch 1 takes all 2 rows; with `offset = 1` and `target_batch_size = usize::MAX`, `offset + target_batch_size` panics).
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/spool.rs:154 & 419; src/exec/pipeline/scan.rs:761
  let total_rows: usize = batches.iter().map(ExecBatch::num_rows).sum();
  ...
  local.emitted += take_len;
  ...
  let end = (local.offset + ctx.target_batch_size()).min(self.rows.len());
  ```
- **Recommended Fix:**
  Use `batches.iter().fold(0usize, |acc, b| acc.saturating_add(b.num_rows()))`, `local.emitted = local.emitted.saturating_add(take_len)`, and `local.offset.saturating_add(ctx.target_batch_size()).min(self.rows.len())`.
- **Suggested Regression Test:**
  Unit-test `SpoolSource::max_parallelism` and `LimitOffsetOp::new(None, 0)` with two 0-column batches of `usize::MAX / 2 + 1` rows, and `ValuesSource` with `target_batch_size = usize::MAX`.

---

### `F-015` — Unvalidated Public Constructor Invariants: `ProjectOp::new` Release-Mode Silent Truncation, `IndexScanSource::new` Silent Bound Truncation/Drop, and OOB `projection` Panic in `get_projected`

- **Severity:** Medium | **Confidence:** High
- **Origin:** Introduced in `9e88e40` (interacting with pre-existing `src/db.rs:2121` / `src/page/pax_leaf.rs:620`) — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/spool.rs:284–292, 316` (`ProjectOp::new`, `process`)
  - `src/exec/pipeline/scan.rs:414–481, 589–590` (`IndexScanSource::new`, `next_batch`)
  - `src/db.rs:2121–2139` (`get_projected`) & `src/page/pax_leaf.rs:620` (`&schema.columns[col_idx]`)
- **Relevant Plan Requirement:** `R05`, `R11` (API safety & defensive validation)
- **Description:**
  1. **`ProjectOp::new` (`spool.rs:284–292`):** Only checks `exprs.len() == output_types.len() == output_schema.fields().len()` via `debug_assert_eq!`. In `--release`, if `exprs.len() > output_types.len() == output_schema.fields().len()`, `.zip()` silently truncates trailing expressions and succeeds with wrong output. Also never checks `output_types[i].to_arrow_type() == *output_schema.field(i).data_type()`.
  2. **`IndexScanSource::new` (`scan.rs:438, 451–481`):** `eq_prefix.iter().zip(key_col_types.iter())` silently truncates excess equality predicates if `eq_prefix.len() > key_col_types.len()`, and `key_col_types.get(eq_prefix.len())` combined with `_ => None` silently drops `range_lower`/`range_upper` when `eq_prefix.len() >= key_col_types.len()`, turning a bounded scan into an unbounded scan.
  3. **OOB `projection` panic in `get_projected` / `IndexScanSource`:** Unlike `open_owned_pax_cursor` (`src/db.rs:2872–2881`), `get_projected` (`src/db.rs:2121–2139`) does not bounds-check `projection` indices against `schema.columns.len()`. Passing an out-of-bounds column index to `IndexScanSource::new` (or `txn.get_projected`) panics at `src/page/pax_leaf.rs:620` (`index out of bounds`). *(SQL planner prevents this for SQL queries; Rust library callers hit a panic.)*
- **Concrete Failure Scenario:**
  - Rust caller constructs `IndexScanSource::new(..., projection = vec![99], ...)` on a 2-column table -> panics inside `PaxLeafRef::read_value` instead of returning `Error::InvalidSchema`.
  - Rust caller passes `key_col_types = &[Int64]` with `eq_prefix.len() = 1` and `range_lower = Some(...)` -> `range_lower` is silently dropped.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/spool.rs:285-286
  debug_assert_eq!(exprs.len(), output_types.len());
  debug_assert_eq!(exprs.len(), output_schema.fields().len());
  // src/exec/pipeline/scan.rs:438, 451-463
  for (expr, &col_type) in eq_prefix.iter().zip(key_col_types.iter()) { ... }
  let range_col_type = key_col_types.get(eq_prefix.len()).copied();
  let lo_bound = match (range_lower, range_col_type) { (Some(..), Some(..)) => ..., _ => None };
  ```
- **Recommended Fix:**
  Validate `projection` bounds in `Transaction::get_projected` (matching `open_owned_pax_cursor`), validate `eq_prefix.len()` / range column presence and `output_schema` width in `IndexScanSource::new` (returning `Error::InvalidSchema`), and enforce `ProjectOp` schema/expr/type invariants with runtime checks (or `try_new`).
- **Suggested Regression Test:**
  Unit-test `IndexScanSource::new` with `eq_prefix.len() > key_col_types.len()`, `range_lower` with `eq_prefix.len() == key_col_types.len()`, and OOB `projection`; test `txn.get_projected` with OOB `projection` returning `Err(Error::InvalidSchema)`.

---

### `F-016` — Unbounded Index Bound Key Allocation (`encode_scan_bounds`) & `IndexScanSource` `batch_cap = lim.max(1)` Small-Limit De-Vectorization

- **Severity:** Medium | **Confidence:** High
- **Origin:** Introduced in `9e88e40` — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scan.rs:436–492, 574–606`
  - `src/index/key.rs:326–338, 441–496` (`encode_scan_bounds`)
  - `src/btree/mod.rs:539–540` (`point_get_with_sweeper` clones `TableSchema` per row)
- **Relevant Plan Requirement:** `R05` (Performance & DoS resilience)
- **Description:**
  1. **Giant key memory amplification in `encode_scan_bounds`:** Unlike `encode_index_entry`, `encode_scan_bounds` has no `max_index_key_len(page_size)` check. A 50 MiB `VarChar`/`VarBytes` parameter (especially with `0x00` bytes, which double to `0x00 0xFF`) in `WHERE indexed_col = $1` allocates ~300–400 MiB inside `encode_scan_bounds` even though no index entry larger than `(page_size - 128) / 4` (~8 KiB) can exist in the index.
  2. **Small-limit de-vectorization:** `IndexScanSource::next_batch` sets `batch_cap = lim.max(1)` when `lim < target_batch_size`. For `LIMIT 1` with a selective residual filter (e.g., 100k index matches before 1 survives `filters`), `flush_chunk` constructs and evaluates **100,000 separate 1-row `RecordBatch`es** — all while holding `index.smo_lock.read()`! In addition, every candidate row repeats `db.catalog.read()`, `table.schema.read()` + `TableSchema::clone()`, and allocates a second `compact: Vec<Value>` even when `!include_row_id && !include_weight`.
- **Concrete Failure Scenario:**
  - `SELECT * FROM t WHERE indexed_cat = 'common' AND unindexed_rare = 1 LIMIT 1` over 100k `'common'` rows constructs 100,000 1-row `RecordBatch`es and runs `VecExpr` scalar-style while blocking index writers (`F-001`).
  - `SELECT * FROM t WHERE indexed_text = $1` with a 50 MiB `$1` of zero bytes spikes RAM by ~300–400 MiB just to encode an unsatisfiable equality bound.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/scan.rs:574-577
  let batch_cap = match self.limit_hint {
      Some(lim) if lim < ctx.target_batch_size() => lim.max(1),
      _ => ctx.target_batch_size(),
  };
  ```
- **Recommended Fix:**
  For `eq_prefix` / `range` bounds, short-circuit equality probes exceeding `max_index_key_len(page_size)` as unsatisfiable (and truncate/clamp range bounds safely); use a vectorized chunk floor (e.g., `batch_cap = lim.max(64).min(target_batch)` or adaptive doubling on 0-match chunks); reuse `TableHandle` + `TableSchema` across the chunk rather than re-acquiring `catalog.read()` and cloning `TableSchema` per `RowId`; and avoid re-allocating `compact` when `!include_row_id && !include_weight`.
- **Suggested Regression Test:**
  Benchmark/unit test `IndexScanSource` with `limit_hint = Some(1)` and a 1%-selective filter over 1,000 rows, verifying chunked batching (`batches` constructed `<< 1000`), and test an oversized `VarChar` equality probe (`> max_index_key_len`) returning 0 rows without large allocation.

---

### `F-017` — `OwnedPaxCursor` Retains Up to 64 CoW-Pinning `Buffer`s (Even When `leaf_only = true`), Parallel Scans Never Refresh Leaf Occupancy Stats, and Single-Threaded Stages Still Split Morsels

- **Severity:** Medium | **Confidence:** High
- **Origin:** `PaxLeafChunkState` / `PaxMorselSource` in `9e88e40` & `50c29c6` — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/mod.rs:495, 510, 572–573, 646–647, 719–724` (`PaxLeafChunkState`, `PaxCursorCore`)
  - `src/exec/pipeline/scan.rs:275–281` (`PaxMorselSource::new` morsel split)
- **Relevant Plan Requirement:** `R01`, `R04` (Spec §3.1, §3.3, §6 Phase 3 stats)
- **Description:**
  1. **`leaf_only = true` still snapshots 4 -> 64 leaves:** `PaxLeafChunkState::new` unconditionally initializes `cur_chunk_leaves = max_chunk_leaves.min(4)` and doubles up to 64 in `refill_chunk`, ignoring `leaf_only = true`. A `SELECT * FROM big_t LIMIT 1` fetches 4 cold leaves upfront under `smo_lock.read()` and discards 3; a filtered `LIMIT 10` escalates to 64 leaves per refill.
  2. **CoW amplification & blocked `HintSweeper`:** `buffered_leaves` holds up to 63 unconsumed Arc-shared `Buffer` snapshots across downstream pipeline work and `SqlBatchStream` pauses. Any concurrent OLTP update to those leaves sees `Buffer::into_mutable() == Err(shared)` and triggers a full `page_size` CoW allocation + memcpy, while `HintSweeper::try_apply_xmin_hints` returns `StampOutcome::Busy`.
  3. **Parallel full-table scans never update `record_leaf_occupancy`:** `PaxCursorCore::new` (`exec/mod.rs:646`) only tracks occupancy when `range.start <= RowId(1) && range.end == RowId(u64::MAX)`. Whenever `PaxMorselSource` splits a full-table scan into `>= 2` morsels (the default on multi-core hosts), **no** morsel matches that predicate, so `TableHandle::est_rows_per_leaf` is never refreshed by parallel SQL scans.
  4. **Wasted morsel splitting in single-threaded pipelines:** `PaxMorselSource::new` (`scan.rs:275–281`) splits into `worker_threads * 4` morsels whenever `limit_hint.is_none() && ctx.worker_threads() > 1`, even when nested inside `ConcatSource` (`max_parallelism == 1`) or followed by `LimitOffsetOp` (`supports_parallel() == false`, e.g., `LIMIT 10 OFFSET 5`), forcing 1 worker to open/close `4 * cores` cursors sequentially and breaking `smo_epoch` sibling reuse and coalescing.
- **Concrete Failure Scenario:**
  - `SELECT * FROM big_t LIMIT 1` snapshots 4 leaves (4x cold I/O) and pins 3 extra leaves against in-place OLTP updates.
  - Delete 90% of rows from a multi-leaf table and run full-table `SELECT COUNT(*) FROM t` with default `worker_threads > 1`: optimizer's `est_rows_per_leaf` remains stale indefinitely because parallel morsels never trigger `record_leaf_occupancy`.
- **Supporting Evidence:**
  ```rust
  // src/exec/mod.rs:510, 646-647
  cur_chunk_leaves: max_chunk_leaves.min(4),
  let occupancy = (range.start <= RowId(1) && range.end == RowId(u64::MAX))
      .then(|| (table.smo_epoch(), 0, 0));
  ```
- **Recommended Fix:**
  Cap `cur_chunk_leaves = 1` (or `min(2)`) when `leaf_only = true`; aggregate per-morsel `(rows, leaves)` across a full-table `PaxMorselSource` (recording occupancy on clean completion if `smo_epoch` matches); and pass a `parallel_allowed: bool` hint from `RuntimeState::build_source` so single-threaded stages (`ConcatSource` branches, `LimitOffsetOp` stages) skip `split_table_morsels`.
- **Suggested Regression Test:**
  Verify `SELECT * FROM big_t LIMIT 1` increments `buffer_pool.arrow_snapshots` by `1` (not `4`), and verify a multi-morsel parallel full-table scan refreshes `TableHandle` leaf occupancy after bulk deletes.

---

### `F-018` — Direct `PipelineSource::next_batch` Re-Poll After Error Corrupts State in `IndexScanSource`, `ViewScanSource`, `ValuesSource`, and `ConcatSource`

- **Severity:** Medium | **Confidence:** High
- **Origin:** Introduced in `9e88e40` — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scan.rs:568–631` (`IndexScanSource`)
  - `src/exec/pipeline/scan.rs:690–720` (`ViewScanSource`)
  - `src/exec/pipeline/scan.rs:758–775` (`ValuesSource`)
  - `src/exec/pipeline/scan.rs:824–844` (`ConcatSource`)
- **Relevant Plan Requirement:** `R05`, `R06`, `R07`, `R08` (defensive error-state hygiene, matching `PaxCursorCore` & `StageStepperState`)
- **Description:**
  Unlike `PaxCursorCore` (`failed: bool` -> `Error::ScanCursorFailed`), `ExecBatchCoalescer`, and `StageStepperState`, these four public `PipelineSource` implementations do not poison `LocalState` on error:
  - `IndexScanSource` & `ViewScanSource` set `local.initialized = true` *before* populating `local.pending`. If chunk 0 succeeds and chunk 1 fails (e.g., `VecExpr` division by zero), a subsequent `next_batch()` call returns `Ok(Some(chunk_0))` — leaking partial pre-error results.
  - `ValuesSource` advances `local.offset = end` at line 763 *before* evaluating expressions; re-polling after an error in batch 0 skips batch 0 and returns batch 1 or `Ok(None)`.
  - `ConcatSource` retries failing children on re-poll; if the child returns `Ok(None)` (like `ValuesSource`), `ConcatSource` advances to `cur_idx + 1`.
  *(Mitigated in `execute_pipeline` and `PipelineBatchIter`, which stop/poison on first error; reachable by direct `PipelineSource` callers.)*
- **Concrete Failure Scenario:**
  Direct caller invokes `ValuesSource::next_batch` on `[[1/0], [2]]` with `target_batch_size = 1`: call 1 returns `Err("division by zero")`, call 2 returns `Ok(Some([2]))`.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/scan.rs:761-770 (HEAD & 9e88e40)
  let end = (local.offset + ctx.target_batch_size()).min(self.rows.len());
  let slice = &self.rows[local.offset..end];
  local.offset = end; // mutated BEFORE eval_expr()?
  for expr_row in slice { for e in expr_row { r.push(eval_expr(e, &[], ctx.params)?); } }
  ```
- **Recommended Fix:**
  Add a `failed: bool` poison flag (and clear `pending` on error) in `IndexScanLocal`, `ViewScanLocal`, `ValuesLocal`, and `ConcatLocal` — or mutate `local.offset` only after batch construction succeeds and clear/poison on `Err`.
- **Suggested Regression Test:**
  Unit-test re-polling `IndexScanSource`, `ViewScanSource`, `ValuesSource`, and `ConcatSource` after a chunk-2 `VecExpr`/`eval_expr` error, asserting subsequent calls return `Err` (or do not yield partial/skipped batches).

---

### `F-019` — Severe Unit Test Defects: Silently Broken Parallel `SpoolSource` Test, False-Advertising `mvcc_recheck` Test, Vacuous `leaf_only` & Pre-Cancelled-Only Tests, and Major Coverage Blind Spots

- **Severity:** Medium | **Confidence:** High
- **Origin:** Introduced in `9e88e40` (parallel spool test silently broken by `50c29c6`) — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/spool.rs:542–568` (broken parallel `SpoolSource` test)
  - `src/exec/pipeline/spool.rs:572–610` (`small_spool_avoids_parallel_thread_fan_out` never executes `p_large`)
  - `src/exec/pipeline/scan.rs:876–1024` (`pax_morsel_source_parallel_and_single_thread_and_limit_hint`)
  - `src/exec/pipeline/scan.rs:1027–1077` (`values_empty_and_concat_sources_stream_cleanly`)
  - `src/exec/pipeline/scan.rs:1080–1197` (`index_scan_source_prefix_range_mvcc_recheck_and_limit`)
  - `src/exec/pipeline/scan.rs:1200–1255` (`pax_morsel_source_stops_immediately_on_cancellation`)
- **Relevant Plan Requirement:** `R14` (Plan §7 L129–142)
- **Description:**
  Component 4 (+1,977 LOC) shipped with only 4 unit tests (6 at `HEAD`), and nearly every existing unit test has major validity gaps:
  1. **Silently broken parallel test (`spool.rs:542–568`):** After `50c29c6` added `total_rows < 2 * target_batch_size` to `SpoolSource::max_parallelism`, `p_par` (5 rows, default `target_batch_size = 4096`) silently dropped to **`effective_workers == 1`**. Because `small_spool_avoids_parallel_thread_fan_out` never calls `execute_pipeline`, **zero unit tests in `spool.rs` execute `SpoolSource` in parallel at `HEAD`**.
  2. **False-advertising `mvcc_recheck` test (`scan.rs:1080–1197`):** `index_scan_source_prefix_range_mvcc_recheck_and_limit` passes `filters: &[]`, performs **zero** `UPDATE`/`DELETE`/concurrent txns, never hits `seen_rids` deduplication, never checks `rows_scanned`, and `lim = 2` stops at `price = 30` so the exclusive upper bound `hi = (50, false)` is dead test code.
  3. **Vacuous `leaf_only` & masked `ctx.config` bug (`scan.rs:876–1024`):** Duplicates `DbConfig::exec` into `ecfg` (hiding `F-007`), never asserts `src.max_parallelism(&ctx) > 1` / `effective_workers == 4`, and checks `rows_scanned < 200` on `target_batch_size = 128`, which still passes if `leaf_only` is completely broken.
  4. **Pre-cancelled-only cancellation tests (`scan.rs:1162–1193, 1200–1255`):** Both set `cancelled = true` before calling `next_batch()`, never testing mid-scan, mid-callback, or mid-`pending` cancellation.
  5. **Unverified chunking (`scan.rs:1027–1077`):** Sets `target_batch_size = 2` then flattens batches without asserting batch sizes `[2, 1, 1]`.
  6. **Zero unit tests** for `ViewScanSource`, `OwnedPaxCursor` / `open_owned_pax_cursor` / `next_owned_pax_batch`, and all 5 scan helpers (`row_id_comparison_pivot`, `eval_row_id_range`, `eval_usize_limit`, `coerce_index_eq_value`, `coerce_index_range_bound`), plus zero unit tests for `NegateOp` `i64::MIN` overflow, `FilterOp`/`ProjectOp`/`LimitOffsetOp` 0-column & weighted edge cases.
- **Concrete Failure Scenario:**
  Regression bugs `F-001` through `F-018` all escaped the existing test suite undetected, and a regression breaking parallel `SpoolSource` or `IndexScanSource` MVCC recheck / `seen_rids` deduplication / `leaf_only` will not fail any unit test in `scan.rs` or `spool.rs`.
- **Supporting Evidence:**
  ```rust
  // src/exec/pipeline/spool.rs:543-555 (HEAD) — effective_workers is 1, not 4!
  let par_cfg = ExecutionConfig { worker_threads: 4, ..ExecutionConfig::default() }; // target_batch_size = 4096, spool has 5 rows!
  // src/exec/pipeline/scan.rs:1122-1137 (HEAD) — filters: &[], lim = 2 hides hi = 50, zero updates/deletes!
  let hi = (BoundExpr::Literal(Value::Int64(50)), false);
  let lim = BoundExpr::Literal(Value::Int64(2));
  let src = IndexScanSource::new(..., &[], Some(&lim), &[]).unwrap();
  ```
- **Recommended Fix:**
  Fix all 5 existing tests with non-vacuous assertions (explicit `assert!(effective_workers >= 2)`, real UPDATE/DELETE stale-key MVCC recheck + `seen_rids` dedup, tightened `rows_scanned <= 32`, mid-scan cancellation, batch-size assertions) and add the unit test suites enumerated in §7 below.
- **Suggested Regression Test:**
  See §7 ("Test Coverage Gaps") for the complete 12-test remediation list.

---

### `F-020` — Missing `ensure_active()` in `next_owned_pax_batch`, Missing Post-Loop Cancel Check in `ViewScanSource`, and Missing Cancel Check in `IndexNestedLoopJoinOp`

- **Severity:** Low | **Confidence:** High
- **Origin:** `next_owned_pax_batch` in `9e88e40`; `ViewScanSource` cancel in `50c29c6`; `IndexNestedLoopJoinOp` in `1ae5d85` — **all live at `HEAD`**
- **File & Line References:**
  - `src/db.rs:2893–2905` (`OwnedTransaction::next_owned_pax_batch`)
  - `src/exec/pipeline/scan.rs:703–719` (`ViewScanSource::next_batch`)
  - `src/exec/pipeline/join.rs:1086–1141` (`IndexNestedLoopJoinOp::process`)
- **Relevant Plan Requirement:** `R01`, `R06` (Plan DD 5)
- **Description:**
  1. `OwnedTransaction::next_owned_pax_batch` omits `self.inner.ensure_active()?`, unlike `open_owned_pax_cursor`, `get_projected`, and `index_scan_range`.
  2. `ViewScanSource::next_batch` checks `ctx.is_cancelled()` at the start of each chunk loop iteration (`scan.rs:704`) but not after the loop before `Ok(local.pending.pop_front())` (`scan.rs:719`), so a cancel firing during the final chunk still emits that chunk once (contrast `IndexScanSource` line 627).
  3. `IndexNestedLoopJoinOp::process` (`join.rs:1086–1141`) never checks `ctx.is_cancelled()` inside its per-outer-row probe loop or `index_scan_range` callback.
- **Concrete Failure Scenario:**
  - Calling `next_owned_pax_batch` on an `abort_only` transaction succeeds instead of returning `Error::TransactionAborted`.
  - Cancelling a long `IndexNestedLoopJoinOp` probe batch does not stop until all 4,096 outer rows finish probing the index and heap.
- **Supporting Evidence:**
  `src/db.rs:2893–2905` has no `self.inner.ensure_active()?;`; `src/exec/pipeline/scan.rs:719` pops `local.pending` without checking `ctx.is_cancelled()`.
- **Recommended Fix:**
  Add `self.inner.ensure_active()?;` to `next_owned_pax_batch`, add a post-loop `ctx.is_cancelled()` check in `ViewScanSource::next_batch`, and check `ctx.is_cancelled()` in `IndexNestedLoopJoinOp::process`.
- **Suggested Regression Test:**
  Unit-test `next_owned_pax_batch` on an aborted transaction and `IndexNestedLoopJoinOp` cancellation mid-batch.

---

### `F-021` — Planner & Architecture Friction: `is_selective()` Asymmetry, Redundant `CteSpool` Copy for Shared Breakers, Dead `ViewScan::filter`, and `row_id_comparison_pivot` / Access-Path Duplication

- **Severity:** Low | **Confidence:** High
- **Origin:** `row_id_comparison_pivot` duplication in `9e88e40`; planner items in `c11bb47` — **still present at `HEAD`**
- **File & Line References:**
  - `src/exec/pipeline/scan.rs:28–45` vs `src/sql/executor.rs:1239–1256` (verbatim duplicate `row_id_comparison_pivot`)
  - `src/exec/pipeline/plan.rs:100` vs `src/sql/planner.rs:1233–1250, 1280–1324` (`is_selective()` vs `node_is_filtered_or_selective()`)
  - `src/sql/planner.rs:607–620` (redundant `CteSpool` copy of shared breakers)
  - `src/sql/planner.rs:888` (dead `SourceDesc::ViewScan::filter: None`)
  - `src/sql/opt/access_path.rs:87–325` vs `src/sql/planner.rs:1967–2180` (~142 lines of duplicated DML/query access-path extraction; repeated `_row_id` bounds overwrite instead of intersecting)
  - `src/sql/planner.rs:1596–1609` (identity `right_widen_exprs` rebuilds identical `RecordBatch` in `IndexNestedLoopJoinOp`)
  - `src/sql/planner.rs:1870` (`if let Some(remapped) = conj.remap_columns(&remap)` silently drops conjunct if `None`)
- **Relevant Plan Requirement:** Cross-module maintainability & architecture
- **Description:**
  Multiple small structural/duplication issues increase maintenance cost and cause minor plan-quality regressions (e.g., `(SELECT id FROM t1 ORDER BY id LIMIT 5) JOIN t2 ON ...` fails to pick `IndexNestedLoopJoin` because `SourceDesc::Spool` reports `is_selective() == false`, whereas swapping join order picks `IndexNestedLoopJoin`; shared `Sort`/`Distinct`/`Aggregate`/`Window` CTEs run an unnecessary `Spool(s0) -> CteSpoolSink(s1)` copy stage).
- **Concrete Failure Scenario:**
  - Any future bugfix to `row_id_comparison_pivot` or `extract_row_id_bound` / `choose_best_index_path` must be applied in two places or `PointGet`/DML/query paths silently diverge.
  - Shared `WITH s AS (SELECT DISTINCT x FROM t) SELECT * FROM s a JOIN s b ...` materializes `s` into `spool #0` and then runs a redundant `cte_spool_1` pipeline copying `spool #0` into `spool #1`.
- **Supporting Evidence:**
  Direct inspection of `planner.rs:608–618` (unconditionally allocates `spool_id` even when `stage.ops.is_empty() && matches!(stage.source, SourceDesc::Spool { .. })`) and `scan.rs:28–45` vs `executor.rs:1239–1256` (byte-for-byte identical).
- **Recommended Fix:**
  Deduplicate `row_id_comparison_pivot` into `src/sql/types.rs` and share access-path extraction between `access_path.rs` and `planner.rs`; reuse existing `spool_id` in `planner.rs:608` when `stage.ops.is_empty()`; use `node_is_filtered_or_selective(left)` symmetrically at `planner.rs:1311`; make `planner.rs:1870` return `Err(Error::SqlPlan(...))` on `None`.
- **Suggested Regression Test:**
  Verify `EXPLAIN` for a shared `DISTINCT`/`ORDER BY` CTE does not emit a redundant `SpoolSource -> CteSpoolSink` copy stage, and `(SELECT id FROM t1 ORDER BY id LIMIT 5) JOIN t2 ON t1.id = t2.k` selects `IndexNestedLoopJoin` regardless of join side order.

---

### `F-022` — Public API Ergonomics, `Mutex` Poison Unwraps, `NegateOp` Clone Overhead, and Documentation Drift

- **Severity:** Low | **Confidence:** High
- **Origin:** Introduced in `9e88e40` — **still present at `HEAD`**
- **File & Line References:**
  - `src/lib.rs:29–37` (omits all Component 4 sources/ops/sinks while re-exporting Component 3 runtime)
  - `src/exec/pipeline/spool.rs:45, 49, 101–144, 185, 221, 348` (`Mutex::lock().unwrap()`, undocumented one-shot `SpoolSource`, `NegateOp` calls `batch.negate()` by `&self` cloning `RecordBatch` column `Arc`s)
  - `progress/phase3_vectorized_push_pipelines.md:39, 97` (still says `PaxMorselSource` opens `txn.pax_cursor` / `PaxRangeCursor` instead of `OwnedPaxCursor`)
  - `src/exec/mod.rs:290–293` (`ArrowPaxBatch::filter_with_predicate` lacks `FilterOp`'s `kept == 0` / `kept == n` fast paths)
- **Relevant Plan Requirement:** `R09`, `R10`, `R11`, `R13`
- **Description:**
  1. `src/lib.rs` re-exports `Pipeline`, `PipelineSource`, `VectorizedOp`, `PipelineSink`, `Boxed*`, `execute_pipeline`, and `execute_pipelines`, but omits `ResultBuffer`, `ResultSink`, `SpoolBuffer`, `SpoolSource`, `FilterOp`, `ProjectOp`, `LimitOffsetOp`, etc., forcing external callers to import from `fdb::exec::pipeline::*`.
  2. `SpoolSource` is one-shot (`next_idx` is not reset in `init_local`), which is undocumented on the public type and silently yields 0 rows if a `Pipeline` is executed twice.
  3. `SpoolBuffer`/`ResultBuffer` use `.lock().unwrap()` (secondary panic on poison for external callers).
  4. `NegateOp::process` calls `batch.negate()?` (`&self`), cloning `RecordBatch` column `Arc`s immediately before dropping `batch`.
  5. `progress/phase3_vectorized_push_pipelines.md:39, 97` still documents `txn.pax_cursor` instead of `OwnedPaxCursor`, and `9e88e40` checked `[x]` despite missing cancellation, ordering, compaction, and unit tests.
- **Concrete Failure Scenario:**
  A library caller creates a `Pipeline` backed by `SpoolSource` and runs `execute_pipeline` twice: the second run silently returns 0 rows.
- **Supporting Evidence:**
  `src/exec/pipeline/spool.rs:137–144` (`init_local` is a no-op; `next_idx` stays at `batches.len()`).
- **Recommended Fix:**
  Document one-shot `PipelineSource` semantics on `SpoolSource`/`PaxMorselSource` (or add `reset()`), add `ExecBatch::into_negated(self)` for `NegateOp`, add `kept == 0` / `kept == n` fast paths to `ArrowPaxBatch::filter_with_predicate`, and align crate-root exports and progress docs.
- **Suggested Regression Test:**
  Verify `ArrowPaxBatch::filter_with_predicate` handles all-true and all-false masks cleanly and `NegateOp` preserves columns without unnecessary cloning.

---

## 5. Missing or Incomplete Functionality

1. **Truly Streaming Chunked `IndexScanSource` (`F-001`, `F-003`):** Currently materializes 100% of candidate matches into `local.pending` during the first `next_batch()` while holding `index.smo_lock.read()` across heap lookups and expression evaluation. Requires a chunked fence-key index cursor analogous to `PaxRangeCursor`.
2. **Consistent Sparse Byte-View Compaction Across Streaming Operators (`F-003`, `F-004`):** `IndexScanSource`, `PaxMorselSource`, `FilterOp`, and `LimitOffsetOp` all omit `compact_sparse_views()`, breaking bounded memory on selective/sliced `execute_stream` and `DistinctSink` queries over `VarChar`/`VarBytes` columns.
3. **Pre-Pull `LIMIT 0` Short-Circuit (`F-005`):** Parameterized `LIMIT $1 = 0` (with `OFFSET` or non-pushable sources) still pulls and evaluates batch 1 before `LimitOffsetOp` stops.
4. **Per-Query `ExecutionConfig` Propagation to `OwnedPaxCursor` (`F-007`):** `open_owned_pax_cursor` hardcodes `db.config.exec` rather than accepting `ctx.config.pax_scan_config()`.
5. **Lazy Chunked / Projected `ViewScanSource` & Transactional Snapshot Isolation (`F-009`):** Currently eagerly materializes all view columns and rows under `view.inner.read()` and bypasses `ctx.txn()`'s MVCC snapshot inside `BEGIN`.
6. **Schema Alignment on Public Pipeline Entrypoints (`F-011`):** `ConcatSource`, `execute_pipeline_plan`, and `open_pipeline_plan_stream` emit heterogeneous/unaligned `RecordBatch` schemas instead of conforming to `plan.output_schema`.
7. **`SpoolSource` Cancellation & `SpoolBuffer` Seal State Enforcement (`F-013`):** `SpoolSource::next_batch` ignores `ctx.is_cancelled()`, and `SpoolBuffer` silently drops/hides lifecycle misuse.

*(Note: Out-of-core spilling for `CteSpoolSink` / `ResultSink` and LSM-Spine views are explicitly Phase 4 / Phase 5 work per `specs/vectorized_optimizer_dbsp_spine_spec.md` §8 & §11, and are NOT counted as missing Phase 3 Component 4 functionality.)*

---

## 6. Regression Risks

- **Confirmed Active Risk — Index Write Starvation / Convoy (`F-001`):** Any multi-threaded HTAP workload running range `IndexScanSource` queries alongside concurrent indexed `INSERT`/`UPDATE`/`DELETE` or `VACUUM` can trigger Linux writer-preferring `RwLock` convoys stalling all writers and readers on that index.
- **Confirmed Active Risk — Process Abort on Flat-`AND` SQL Queries (`F-002`):** Any query with hundreds/thousands of pushable `AND` predicates on a table scan risks stack overflow inside `ColumnPredicate::eval` or `Drop`, especially on parallel worker threads.
- **Confirmed Active Risk — OOM on Streaming / Selective `VarChar` Queries (`F-003`, `F-004`):** `SqlSession::execute_stream` and `SELECT DISTINCT` over wide strings with selective filters or `LIMIT`/`OFFSET` retain up to 1000x dead buffer bytes.
- **Confirmed Active Risk — Silent SQL Correctness Bugs (`F-005`, `F-006`, `F-008`, `F-010`, `F-012`):** Parameterized `LIMIT $1 = 0` throwing `division by zero`, `WHERE _row_id >= 'abc' AND _row_id < 0` swallowing type errors, `LIMIT -0.5` silently running as `LIMIT 0`, `VALUES ($1)` stringifying integers, and `SELECT * FROM mv` violating snapshot isolation inside `BEGIN` (`F-009`).
- **Latent Risk — Future AB-BA Deadlock (`F-001`):** Any future write/maintenance path following the documented `TableHandle::smo_lock -> IndexHandle::smo_lock` lock order will deadlock against `IndexScanSource`.
- **Latent Risk — 32-Bit Target Misbehavior (`F-008`, `F-014`):** `n as usize` truncation in `eval_usize_limit` and `prev + n > lim` overflow in `PaxMorselSource` become directly exploitable via SQL `LIMIT` on 32-bit platforms.
- **Latent Risk — Stale Optimizer Cardinalities (`F-017`):** Parallel full-table scans never refresh `TableHandle::record_leaf_occupancy`, causing optimizer join-order / access-path drift after bulk deletes.

---

## 7. Test Coverage Gaps

At `HEAD`, Component 4 has only **6 unit tests** across `scan.rs` (4) and `spool.rs` (2) and **0 direct unit tests** for `OwnedPaxCursor`. Concrete tests required (see `F-019` for defects in existing tests):

1. **Fix `spool.rs` parallel `SpoolSource` test (`spool.rs:542–568`):** Use `target_batch_size: 2` or `>= 2 * target_batch_size` rows across `>= 4` batches, explicitly assert `p_par.effective_workers(&par_ctx) >= 2`, execute `execute_pipeline`, and verify `SpoolSource::new_ordered` forces `effective_workers == 1` and preserves order. Also verify exact per-row `-1` weights and row values for `NegateOp`.
2. **Fix `scan.rs` `index_scan_source_prefix_range_mvcc_recheck_and_limit` (`scan.rs:1080–1197`):** Add real `UPDATE` (same `RowId` appearing under both stale and new keys inside range -> proves `seen_rids` dedup), `DELETE` (`get_projected -> None`), concurrent uncommitted insert, non-empty `filters: &[...]`, `limit = None` verifying `hi = (50, false)`, and `rows_scanned == 2` check under `limit = Some(2)`.
3. **Strengthen `scan.rs` `pax_morsel_source_*` (`scan.rs:876–1024`):** Assert `max_parallelism >= 4`, `effective_workers == 4`, `pushed_pred.is_some()`, `residual_filters.len() == 1`, returned rows `[0..5]`, and tighten `rows_scanned <= 32` (or `arrow_snapshots` delta) so broken `leaf_only` fails; add a `ctx.config` vs `db.config` override test (`F-007`).
4. **Fix `scan.rs` cancellation & chunking tests (`scan.rs:1027–1077, 1162–1255`):** Assert batch sizes `[2, 1, 1]` in `ValuesSource`/`ConcatSource`; test **mid-scan** / **mid-callback** / **mid-`pending`** cancellation (not only pre-cancelled entry guards).
5. **Direct `OwnedPaxCursor` tests (`src/exec/mod.rs`):** `open_owned_pax_cursor` + `next_owned_pax_batch` with `leaf_only = true/false`, `_row_id`/`_weight`, 0-column `Some(&[])`, OOB projection (`InvalidSchema`), missing table, aborted/committed txn (`ensure_active`), `ctx.config` honoring, and `BufferPoolFull` -> `ScanCursorFailed` poisoning.
6. **Direct scan helper tests (`scan.rs`):** Exhaustive matrix for `row_id_comparison_pivot`, `eval_row_id_range` (including non-numeric errors, `NULL`, `u64::MAX`, floats, `lower > upper`), `eval_usize_limit` (including `-0.5`, `-1`, `NULL`, `u64::MAX`, `NaN`), `coerce_index_eq_value`, and `coerce_index_range_bound`.
7. **Full `ViewScanSource` unit test (`scan.rs`):** Multi-chunk `target_batch_size`, `filter: Some(VecExpr)`, `width` mismatch error (`scan.rs:695`), `compact_sparse_views()`, stale `registration_id`, `rows_scanned`, and cancellation (pre/mid/post-loop).
8. **`PaxMorselSource` edge tests (`scan.rs`):** `RowIdBounds`, `_row_id`/`_weight`, 0-col projection, `limit_hint = 0`, `limit_hint = usize::MAX`, 2,500-conjunct `ColumnPredicate::And` stack-safety test (`F-002`), sparse byte-view compaction (`F-004`).
9. **`ValuesSource` / `EmptySource` / `ConcatSource` edge tests (`scan.rs`):** Standalone `EmptySource`, empty `ConcatSource`, empty child batch skipping, heterogeneous weights, `ValuesSource` params/0-col/errors/cancellation, untyped `VALUES ($1)` typing (`F-012`), `ConcatSource` heterogeneous schema alignment (`F-011`), error re-poll poisoning (`F-018`).
10. **`SpoolBuffer` / `SpoolSource` edge tests (`spool.rs`):** Cancellation (`F-013`), pre-seal/post-seal/double-seal lifecycle, empty-batch filtering, 0-column `usize::MAX` sum overflow (`F-014`), sparse view compaction in `CteSpoolSink`/`ResultSink`.
11. **`FilterOp` / `ProjectOp` / `NegateOp` edge tests (`spool.rs`):** Empty batches, `kept == 0` / `kept == n`, NULL masks, 0-column batches, weighted lockstep filtering/projection, `NegateOp` `i64::MIN` overflow, `ProjectOp` invariant validation (`F-015`), sparse view compaction in `FilterOp` (`F-004`).
12. **`LimitOffsetOp` edge tests (`spool.rs`):** Parameterized `LIMIT $1 = 0` with fallible upstream op (`F-005`), `OFFSET`-only, `OFFSET > rows`, `OFFSET == batch_len`, early-stop non-pull proof, downstream `Ok(false)`, 0-col `usize::MAX` overflow (`F-014`), weighted batch with `offset > 0`, sparse view compaction (`F-004`).

---

## 8. Architectural Concerns

1. **Index Scan Primitive Lacks a Fence-Key Cursor (`F-001`, `F-003`):** Phase 1 upgraded clustered PAX scans from monolithic `smo_lock.read()` holds to `PaxRangeCursor` (short `smo_lock`, chunked fence continuation), but secondary index scans (`index_scan_range`) still use a callback holding `index.smo_lock.read()` for the entire range. Building `IndexScanSource` on top of that callback directly caused both the lock-order violation (`F-001`) and non-streaming upfront materialization (`F-003`). Introducing a chunked `IndexRangeCursor` cleanly solves both at the root.
2. **Sparse Byte-View Compaction Is Ad-Hoc Across Operators (`F-003`, `F-004`):** Compaction was patched piecemeal into `ViewScanSource`, `CteSpoolSink`, and `ResultSink` in `35ca13c`, leaving `IndexScanSource`, `PaxMorselSource`, `FilterOp`, `LimitOffsetOp`, `PipelineBatchIter`, and `DistinctSink` leaking buffers. Either every row-reducing operator must compact at its boundary (`ExecBatch::filter`/`slice` or operator boundary) or `StageStepperState` / `PipelineBatchIter` and retaining sinks must enforce a single compaction invariant.
3. **Duplicated Access-Path & `_row_id` Logic (`F-021`):** `row_id_comparison_pivot` is duplicated verbatim between `scan.rs` and `executor.rs`, and ~142 lines of index/bound selection are duplicated between `access_path.rs` and `planner.rs` (DML), creating ongoing semantic drift risk.
4. **View Materialization Architecture vs MVCC Snapshots (`F-009`):** `ViewScanSource` bridges push pipelines to legacy in-memory `BTreeMap` DBSP views (`materialize_view_rows`), which neither stream nor respect `OwnedTransaction` snapshots and hold `view.inner.read()` across `O(N)` deep clones. This is a known Phase 5 boundary (LSM-Spine `SpineScanSource`), but its snapshot-isolation gap inside `BEGIN` needs explicit guarding or documentation today.

---

## 9. Prioritized Remediation Plan

### P0 — Fix Immediately (Correctness, Concurrency, Safety & Memory Leaks)
1. **Fix `F-001` & `F-003` together (`IndexScanSource` chunked cursor + compaction):** Add a chunked fence-key index scan helper in `src/index/mod.rs` (releasing `index.smo_lock.read()` after each chunk of `RowId`s), rewrite `IndexScanSource::next_batch` to stream one chunk per poll without holding `index.smo_lock.read()` across `get_projected`/`flush_chunk`, add `compact_sparse_views()?`, and push `limit + offset` as `limit_hint` in `planner.rs`.
2. **Fix `F-002` (`PaxMorselSource` stack overflow):** Replace the linear `ColumnPredicate::And` fold at `scan.rs:256–264` with balanced folding (`fold_balanced_col_pred`) or iterative `Vec<ColumnPredicate>` evaluation.
3. **Fix `F-004` (sparse byte-view compaction):** Call `.compact_sparse_views()?` after row reduction in `PaxMorselSource::next_batch`, `FilterOp::process`, and `LimitOffsetOp::process`.
4. **Fix `F-005` (`LIMIT $1 = 0` short-circuit):** Short-circuit `limit == Some(0)` stages after validating `LIMIT`/`OFFSET` expressions in `RuntimeState` (`plan.rs`) and add pre-pull exhaustion checking in `scheduler.rs`.
5. **Fix `F-006` (`eval_row_id_range` type errors):** Return `Err(Error::SqlExec(...))` when `row_id_comparison_pivot` returns `None`.

### P1 — High-Value Hardening & Semantic Parity
6. **Fix `F-007` (`open_owned_pax_cursor` config):** Pass `ctx.config.pax_scan_config()` to `open_owned_pax_cursor`.
7. **Fix `F-008` & `F-014` (numeric/overflow safety):** Reject negative fractional floats and use `usize::try_from` in `eval_usize_limit`; fix `prev + n > lim` (`n > lim - prev`) in `PaxMorselSource`; use `saturating_add` in `SpoolSource::max_parallelism`, `LimitOffsetOp`, and `ValuesSource`.
8. **Fix `F-013` (`SpoolSource` / `SpoolBuffer`):** Add `ctx.is_cancelled()` check to `SpoolSource::next_batch`, filter empty batches in `SpoolBuffer::push_batches`, and enforce `SpoolBuffer` seal lifecycle invariants.
9. **Fix `F-015` (API invariants & panic):** Validate `projection` bounds in `get_projected`, validate `eq_prefix`/`range`/`output_schema` in `IndexScanSource::new`, and enforce runtime length/type checks in `ProjectOp`.
10. **Fix `F-010`, `F-011`, `F-012` (SQL parity & schemas):** Evaluate all sibling bounds before returning `Ok(None)` in `eval_row_id_range`/`IndexScanSource::new`; align schemas in `ConcatSource`/`execute_pipeline_plan`/`open_pipeline_plan_stream`/`concat_record_batches`; fix untyped `VALUES ($1)` stringification.
11. **Fix `F-019` (unit tests):** Repair the 5 weak/broken tests and add the missing unit test suites for `ViewScanSource`, `OwnedPaxCursor`, all 5 scan helpers, and streaming op edge cases.

### P2 — Performance, Isolation & Maintainability Cleanup
12. **Fix `F-016` & `F-017` (performance & stats):** Add `max_index_key_len` guard to `encode_scan_bounds`, raise `IndexScanSource` `batch_cap` floor, cache `TableHandle`/`TableSchema` per chunk; cap `cur_chunk_leaves` when `leaf_only = true`, aggregate parallel full-table leaf occupancy, and avoid morsel splitting inside single-threaded stages.
13. **Fix `F-009` & `F-018` (`ViewScanSource` & error poisoning):** Convert `ViewScanSource` to lazy chunking + document/guard `BEGIN` isolation behavior; poison `LocalState` on error in `IndexScanSource`/`ViewScanSource`/`ValuesSource`/`ConcatSource`.
14. **Fix `F-020`, `F-021`, `F-022`:** Add `ensure_active()` to `next_owned_pax_batch`, post-loop cancel in `ViewScanSource`, cancel in `IndexNestedLoopJoinOp`; deduplicate `row_id_comparison_pivot` & planner access-path helpers; skip redundant `CteSpool` copy of shared breakers; fix `is_selective()` asymmetry; update docs and exports.

---

## 10. Review Coverage and Remaining Uncertainties

- **Requirements accounted for:** All 14 requirements (`R01`–`R14`) in [`REQUIREMENTS.md`](REQUIREMENTS.md) have been individually traced across both commit `9e88e40` and `HEAD` (`50c29c6`), verified against source code, and mapped in [`COVERAGE_MATRIX.md`](COVERAGE_MATRIX.md).
- **Verified checks executed:**
  - `cargo test --locked --all-targets`: **PASS** (193 lib + 150 integration = 343 passed, 0 failed).
  - `cargo clippy --locked --all-targets`: **PASS** (0 warnings in all Component 4 files).
  - `rustfmt --edition 2024 --check src/exec/pipeline/scan.rs src/exec/pipeline/spool.rs src/exec/pipeline/mod.rs`: **PASS**.
- **Explicitly Unverified / Remaining Uncertainties:**
  1. **Release-mode test suite (`cargo test --locked --release --all-targets` and `--release --test concurrency_tests`) was NOT executed** during this read-only audit; release-mode-only behaviors (such as `F-015` `debug_assert_eq!` removal and `F-008`/`F-014` wrapping arithmetic) were verified strictly by code inspection.
  2. **32-bit target builds (`i686`/`wasm32`) were NOT compiled or run**; `eval_usize_limit` `n as usize` truncation (`F-008`) and 32-bit `usize` overflows (`F-014`) were verified by static code inspection.
  3. **Empirical stack-overflow threshold for `F-002` (`ColumnPredicate::And`)** was not benchmarked on a live worker thread; exact conjunct count to overflow depends on build profile (debug vs release) and OS thread stack size, though the `O(N)` recursion vs `MAX_EXPR_NODES = 8192` mismatch is confirmed by code inspection.
  4. **Empirical throughput / CoW impact of `F-001` (`RwLock` convoy) and `F-017` (64-leaf `buffered_leaves` CoW copies)** was not benchmarked under load; the lock-hold and `Buffer::into_mutable()` refcount mechanics are confirmed by code inspection.
  5. **Full historical `9e88e40` build/test execution** was not run by checking out `9e88e40` (working tree remained untouched at `HEAD` `50c29c6`); `9e88e40` code was inspected read-only via `git show`.
