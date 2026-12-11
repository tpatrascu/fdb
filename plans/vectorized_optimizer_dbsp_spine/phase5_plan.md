# Phase 5 Implementation Plan: `ColumnarSpine` & Composable Out-of-Core DBSP Circuits

Implements **Phase 5** of [`specs/vectorized_optimizer_dbsp_spine_spec.md`](file:///home/gigid/dev/fdb/specs/vectorized_optimizer_dbsp_spine_spec.md) (§2, §7.2, §8.2–§8.4, §9.4, §10.1–§10.3, §11, §12).

Phase 5 introduces the out-of-core size-tiered LSM-spine (`ColumnarSpine` in `src/exec/spill/spine.rs`) and replaces `fdb`'s legacy hardcoded in-memory views (`DistinctView`, `GroupByView`, `JoinView`) with a general, composable **DBSP circuit DAG** (`DbspCircuit` in `src/dbsp/circuit.rs`) lowered mechanically from the optimized `PlanGraph`. Every stateful DBSP operator (`Distinct`, `Inner`/`Cross`/`Left`/`Semi`/`Anti` `Join`, `Aggregate` including `DISTINCT` and retraction-safe `Min`/`Max`, `Window`, and bounded `TopK`) stores its state in `ColumnarSpine`s that spill to checksummed `"FDBR"` `.spine` files under `ExecutionConfig::spine_mem_budget_bytes`. Views support both `ViewRefreshMode::Sync` (default, read-your-writes consistent on commit) and `ViewRefreshMode::Async` (optional background worker tailing `CdcReader` with causal barriers), lock-free streaming reads via `SpineScanSource`, live view output Z-set subscriptions via `open_view_cdc_reader`, and `EXPLAIN DBSP`.

Durable view catalog persistence (`CatalogData::views`), atomic `views/v_<id>/manifest.current` checkpoints, and log-based recovery on `Database::open` remain strictly in **Phase 6**; however, Phase 5 updates the `"FDBR"` Format v1 header in place to cover the schema/sort descriptor with CRC32C (no v2 format and no backward compatibility with pre-Phase 5 ephemeral `.run` headers) and lays down `SpineBacking` / `flush_all_to_disk` hooks so Phase 6 plugs in with zero on-disk format changes.

---

## Goal Description

1. **Updated Schema-Checksummed `.run`/`.spine` Format v1 & Consolidation Upgrades (`src/exec/spill/`):**
   - Update `"FDBR"` Format v1 (`RUN_VERSION = 1`, no backward-compat path) in place to store `schema_crc32c: u32` in header bytes `[52..56]` (covered by `header_crc32c` over `[4..60]`, leaving `[56..60]` reserved zero) and verify it before decoding the schema/sort descriptor so `.run` and `.spine` files share one Format v1 layout with 100% end-to-end CRC32C coverage.
   - Extend `RunWriteOptions` / `RunFileReader` with prefix-aware `BloomKeyExtractor` (`may_contain_prefix`), optional `keep_file_open` for zero-`open(2)` lock-free `pread` on commit-path `.spine` probes, and `finish_with_sync` (ready for Phase 6).
   - Add `SpillManager::create_spine_file` (`s_<spine_id>_<run_id>.spine`, swept on `Database::open` alongside `q_*.run`) and `MemoryReservation::grow_overcommit` for infallible Stage-3 accounting under transient OLAP memory pressure.
   - Upgrade `MergeCursor::next_batch_consolidate` from $O(M^2)$ linear payload lookup to $O(M)$ `HashMap` grouping with cached `ColumnReader`s, tracked `MemoryReservation`, and prefix-bounded `next_batch_prefix`.
2. **Size-Tiered Out-of-Core `ColumnarSpine` (`src/exec/spill/spine.rs`, §8.4):**
   - Implement `ColumnarSpine` with in-memory L0/L1 immutable `Arc<MemSpineRun>` levels and on-disk L2+ `Arc<RunFileReader>` `.spine` levels using `full_key = prefix_key || full_row_tiebreaker` for $O(1)$-memory streaming Z-set consolidation even under extreme key skew, $O(1)$ Bloom + fence prefix rejection, $O(1)$ lock-free `SpineSnapshot` cloning, and `MemoryManager`-tracked in-memory runs.
   - Wire global `spine_compactions` telemetry into `DatabaseStats` and `ExecutionStats`.
3. **Composable `PlanGraph → DbspCircuit` Engine (`src/dbsp/circuit.rs`, `src/dbsp/ops/`, §10.1):**
   - Mechanically lower any valid optimized `PlanGraph` into a topological DAG of vectorized `ExecBatch` (`weights = Some`) operators sharing `VecExpr` verbatim with OLAP pipelines: `Scan` (with `pushed_filters` and schema-evolution projection), `ViewScan` (cascading views), `Values`, `Empty`, `Filter`, `Project`, `UnionAll`, `Negate`, `SpineDistinctOp`, `SpineBilinearJoinOp` (`Inner`/`Cross`), `SpineOuterJoinOp` (`Left`), `SpineSemiJoinOp` (`Semi`/`Anti`), `SpineGroupByOp` (`Count`, `CountNonNull`, exact `i256` `SumI64`/`SumU64`/`Avg`, `SumF64` with `NaN`/`±Inf` retraction counters, `DISTINCT` aggregates, and `ASC`/`DESC`-spine `Min`/`Max`), `SpineWindowOp`, `SpineTopKOp`, and multi-consumer CTE fan-out (`ref_count > 1`).
   - Add `Error::ViewNotIncremental(String)` and reject `BatchOnly` constructs (`_row_id`, unbounded `ORDER BY` without `LIMIT`, `OFFSET` without `LIMIT`, query parameters, `Join(Single/Mark)`, unsupported `RANGE` numeric bounds, `Sync` view over `Async` view).
4. **Unified `MaterializedView`, Sync + Async Modes & View CDC Streaming (`src/dbsp/view.rs`, `src/cdc/`, `src/db.rs`, §9.4, §10.2–§10.3):**
   - Completely delete legacy `DistinctView`, `GroupByView`, `JoinView`, `RegisteredView`, and `Database::register_*_view*` (no backward-compat wrappers), replacing them with unified `MaterializedView`, `Database::create_materialized_view`, and updated `ViewRegistry`.
   - Preserve two-tier commit validation: optimistic lock-free headroom reservations under group commit for eligible `Sync` views, plus exact non-mutating `prepare_step` fallback (`view_fallback_lock`) for arbitrarily composed/cascading `Sync` views so arithmetic/aggregate overflows abort cleanly before WAL commit.
   - Implement `ViewRefreshMode::Async` backed by a synchronous per-view background thread tailing `CdcReader` (pinning `CdcLog::view_watermarks` so `cdc.should_record()` activates automatically even when `CdcConfig::enabled == false`), plus `Database::view_applied_commit_ts` and `Database::wait_for_view_commit_ts`.
   - Implement `Database::open_view_cdc_reader` and `open_view_cdc_reader_with_snapshot`, extending `CdcReader` and adding `CdcEntry::ViewZSetDelta` for live view Z-set subscriptions with bounded per-subscriber queues.
5. **SQL Frontend, `SpineScanSource` & `EXPLAIN DBSP` (`src/sql/`, `src/exec/pipeline/scan.rs`):**
   - Support `CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> [REFRESH SYNC | ASYNC] AS <query>` and `EXPLAIN DBSP <sql>` (`ExplainMode::Dbsp`).
   - Replace row-materializing `ViewScanSource` with lock-free streaming `SpineScanSource` over `SpineSnapshot` + `MergeCursor`.
   - Update `tests/docs_tests.rs` `FORBIDDEN_IDENTIFIERS`, docs, benchmarks, and tests.

---

## Architecture & Key Invariants

### 1. Updated `"FDBR"` Format v1 (100% Checksummed `.run` / `.spine`) & Prefix-Keyed Spine Invariant
Phase 4B left the Schema & Sort Descriptor at bytes `[64 .. 64 + schema_len]` outside CRC coverage. Because Phase 4B `.run` files are strictly ephemeral (swept on `Database::open()`), Phase 5 updates `"FDBR"` Format v1 (`RUN_VERSION = 1`) directly in place with **no v2 bump and no backward compatibility** for both `.run` spills and `.spine` runs:

```text
File Header (64 bytes, Format v1, RUN_VERSION = 1):
  [0..4]   magic: "FDBR"
  [4..8]   version: u32 (= 1)
  [8..12]  flags: u32 (SORTED | HAS_WEIGHTS | HAS_BLOOM)
  [12..16] block_count: u32
  [16..24] row_count: u64
  [24..32] index_offset: u64
  [32..40] bloom_offset: u64 (0 if absent)
  [40..48] schema_offset: u64 (= 64)
  [48..52] schema_len: u32
  [52..56] schema_crc32c: u32   <-- CRC32C over [64 .. 64 + schema_len]
  [56..60] reserved: [u8; 4]    (must be zero)
  [60..64] header_crc32c: u32   (CRC32C over [4..60], transitively protecting schema_crc32c)
```

`RunFileReader::open_file` enforces `version == RUN_VERSION` (`1`), validates `header[56..60] == [0u8; 4]`, and verifies `crc32c(&schema_bytes) == schema_crc32c` **before** calling `decode_schema_descriptor`, failing closed with `Error::SpillCorrupt` on any mismatch (no fallback for old unchecksummed headers).

**Prefix + Full-Row Tiebreaker Key Design:**
Every entry stored in a `ColumnarSpine` uses a canonical, strictly injective key:
$$\text{full\_key} = \text{prefix\_key} \;\|\; \text{full\_row\_tiebreaker}$$
(When `key_spec == FullRow`, `full_key == prefix_key` with no duplication.)
- Because every encoded column in [`src/index/key.rs`](file:///home/gigid/dev/fdb/src/index/key.rs) (`TAG_NULL_FIRST = 0x00`, `TAG_NON_NULL = 0x01`, `TAG_NULL = 0x02`, fixed BE scalars, `0x00 0x00`-terminated escaped varlen, inverted for `DESC`) and canonical join key in [`src/exec/pipeline/join.rs`](file:///home/gigid/dev/fdb/src/exec/pipeline/join.rs) (`0x00`, `0x10`/`0x11`/`0x12` + 8B, `0x20` + `encode_value`) is **self-delimiting** and never all `0xFF`:
  1. For any prefix `P`, a row matches `P` iff `full_key.starts_with(P)` iff `P <= full_key < prefix_successor(P)`.
  2. Equal `(prefix, row)` tuples always have **byte-identical `full_key`s** and are strictly adjacent across all runs in `MergeCursor`, so `MergeMode::ZSetConsolidate` streams even 1M-row skewed join keys in **$O(1)$ per-key memory** without buffering all payload rows of a hot key.
  3. `BlockedBloomFilter` indexes only the prefix slice extracted by `BloomKeyExtractor` (`FullKey` | `SortPrefix(Vec<(DataType, bool)>)` | `JoinPrefix(Vec<DataType>)`), enabling $O(1)$ Bloom rejection on `seek_prefix(P)` across both initial flushes and multi-level compactions — and preserving exact compatibility for Phase 7's `seek_range` and `seek_le` (`ASOF JOIN` / band joins).

### 2. `ColumnarSpine` Size-Tiered LSM Levels & Stage-3 Memory Safety
- **Levels:**
  - `L0`: recent immutable in-memory sorted runs (`Arc<MemSpineRun>`). Compacted into `L1` (in RAM) when `levels[0].len() >= LEVEL_FANOUT` (`4`).
  - `L1`: larger in-memory sorted runs. Flushed (along with `L0`) via `MergeCursor(ZSetConsolidate)` into an on-disk `.spine` run (`Arc<RunFileReader>` with `RUN_FLAG_SORTED | RUN_FLAG_HAS_WEIGHTS | RUN_FLAG_HAS_BLOOM` and `keep_file_open = true`) at `L2` whenever:
    - `levels[1].len() >= LEVEL_FANOUT`, OR
    - `total_mem_bytes + incoming_bytes > spine_mem_budget_bytes`, OR
    - global `MemoryManager` reports `MemoryPressure::ShouldSpill` or `Error::MemoryLimitExceeded`.
  - `L2..Lk`: exponentially growing immutable on-disk `.spine` runs; level `i >= 2` merges into `i + 1` when `levels[i].len() >= LEVEL_FANOUT`, dropping old `Arc<RunFileReader>`s so unreferenced ephemeral `.spine` files unlink automatically once active `SpineSnapshot` readers finish.
  - **Oversized single insert:** If a single incoming batch (e.g., initial view seeding under a 64 KiB `spine_mem_budget_bytes`) exceeds `spine_mem_budget_bytes`, it writes directly to an on-disk `L2` `.spine` run without residing permanently in RAM.
- **HTAP Isolation (Stage-3 Commit Safety):**
  - `Database::memory_mgr` is shared between concurrent OLAP queries and DBSP `ColumnarSpine`s.
  - A concurrent OLAP query transiently holding 95% of `MemoryManager` must **never** cause an already-durable Stage-3 synchronous view step to abort or panic with `MemoryLimitExceeded`.
  - Therefore, `MemoryReservation::grow_overcommit(delta)` atomically adds `delta` to `MemoryManager::used_bytes` and `peak_bytes` without failing on `limit_bytes` (which immediately drives concurrent OLAP operators into `MemoryPressure::ShouldSpill`), and is used **only** for (a) the tiny transient merge buffer during a Stage-3 L0→L2 disk flush and (b) fallback L0 retention if disk spill hits an OS I/O error (e.g., `ENOSPC`) post-commit. Normal `MemSpineRun` admission uses `try_grow` so pressure always triggers disk compaction first!

### 3. Composable `DbspCircuit` Semantics & Exact SQL Equivalence
Every `PlanGraph` node lowers in bottom-up topological order (`NodeId -> StreamId`):

| `PlanGraph` Node | DBSP Operator | State (`ColumnarSpine`s) | Exact Incremental Semantics |
| :--- | :--- | :--- | :--- |
| `Scan(t)` | `Scan` | Stateless | Reads `deltas[t]`, pads if older schema_version < captured, projects captured `User(i)` cols (immune to later `ADD COLUMN`), evaluates `pushed_filters` via `VecExpr`. Rejects consumed `TableColRef::RowId` / `row_id_range`. |
| `ViewScan(v)` | `ViewScan` | Stateless | For `Sync` views: receives upstream `Sync` view's consolidated output delta via topological cascading in `ViewRegistry`. For `Async` views: upstream view's optimized `PlanGraph` is inlined with remapped `ColId`s at creation so the async worker tails base-table `CdcReader` directly with zero cross-view lag races. (`Sync` view over `Async` view rejected with `Error::ViewNotIncremental`.) |
| `Values` | `Values` | Stateless | Emits constant rows (`+1`) once during `initialize_empty_state()`; empty on all subsequent commits. Rejects `$1` parameters. |
| `Empty` | `Empty` | Stateless | Always empty. |
| `Filter` / `Project` | `Filter` / `Project` | Stateless | Reuses `VecExpr` + `ExecBatch::filter` verbatim; preserves `weights` in lockstep; handles 0-column batches cleanly. |
| `UnionAll` | `UnionAll` | Stateless | Concatenates non-empty weighted input batches aligned to `output_cols` schema. |
| `Negate` | `Negate` | Stateless | `ExecBatch::negate()` (`-w`, checked negation). Powers `EXCEPT` together with `Distinct` + `UnionAll`. |
| `Distinct` | `SpineDistinctOp` | 1 (`FullRow`) | Maintains integrated input weights (preserving negative weights for `EXCEPT`); emits `+1` on `old <= 0 && new > 0`, `-1` on `old > 0 && new <= 0`. |
| `Join(Inner \| Cross)` | `SpineBilinearJoinOp` | 2 (`JoinPrefix` / `FullRow`) | 2-probe bilinear identity: `ΔA ⋈ I(B)_{t-1}` -> insert `ΔA` -> `I(A)_t ⋈ ΔB` -> insert `ΔB`, plus `VecExpr` `residual` filter and output consolidation. Canonical `SqlNumber` + `Timestamp`/`VarChar` key normalization; NULLs skipped unless `null_safe`. |
| `Join(Left)` | `SpineOuterJoinOp` | 2 (+ optional match-count) | Exact inner bilinear delta + NULL-padded `(l, NULLs)` transitions per affected left row (`old_matches == 0` ↔ `new_matches > 0`), with $O(1)$-key fast path when `residual` is empty and exact per-left-row match recomputation when `residual` is non-empty. Retains NULL-key left rows under sentinel `0xFF` so they always emit NULL-padded. |
| `Join(Semi \| Anti)` | `SpineSemiJoinOp` | 2 (+ optional match-count) | Same match-count transition engine as `Left`, emitting `l` on `0 ↔ >0` (`Semi`) or `>0 ↔ 0` (`Anti`). Powers `EXISTS`, `NOT EXISTS`, `IN (SELECT ...)`, `INTERSECT`. |
| `Aggregate` | `SpineGroupByOp` | 1 state spine + optional `Min`/`Max` (`ASC`/`DESC`) + optional `DISTINCT` spines | Group state row stored as additive Z-set (`(-1, old_state) + (+1, new_state)`) so compaction eliminates stale states. Exact `i128` `Count`/`CountNonNull`, exact `i256` + `non_null_count` `SumI64`/`SumU64`/`Avg` (returns `NULL` on all-NULL groups, matching SQL!), `SumF64` with `nan`/`±inf` retraction counters. Ungrouped aggregates (`group_by.is_empty()`) emit `(0, NULL, ...)` in `initialize_empty_state()` and transition cleanly on `0 ↔ >0` rows! `Min`/`Max` use `(group_key ASC, val ASC/DESC)` spines seeking the single first row with `w > 0`. |
| `Window` | `SpineWindowOp` | 1 (`(PARTITION BY, ORDER BY)`) | For each partition key touched by `Δ`: scan old sorted partition -> expand `w > 0` -> evaluate via shared `window.rs` helpers (`compute_single_partition_peers` + `eval_window_column`) -> insert `Δ` -> scan new sorted partition -> re-evaluate -> emit consolidated `new - old`. |
| `TopK` | `SpineTopKOp` | 1 (`ORDER BY`) | Requires `limit.is_some()` (rejects unbounded `ORDER BY` or `OFFSET` without `LIMIT`). Scans first `offset + limit` rows before & after `input_spine.insert_delta(Δ)`, expands `w > 0`, slices `[offset .. offset + limit)`, emits consolidated `new - old`. |
| Shared `NodeId` (`ref_count > 1`) | Fan-out | None | Evaluates producer once per step; hands `ExecBatch::clone()` (O(1) Arrow `Arc` refcount) to each consumer. |
| Circuit root | `output_spine` | 1 (`FullRow`) | Maintained uniformly on every `MaterializedView` (after final `output_cols` projection) for $O(1)$ lock-free `SpineSnapshot` reads by `SpineScanSource`. |

### 4. Two-Tier Commit Pipeline & Acyclic Lock Hierarchy
To preserve both **pre-commit overflow rejection** (e.g., `SUM(INT64) overflow` or division by zero in a `Sync` view aborts the transaction before WAL commit) AND **high-concurrency WAL group commit** (zero view locks held across WAL `fdatasync`):

- **Tier 1 (Optimistic Group Commit Fast Path):**
  - Eligible when all subscribed `Sync` views on the transaction's touched tables have no cascading downstream views and belong to an optimistic-safe circuit shape:
    1. Pure linear circuits (`Scan -> Filter/Project/UnionAll/Negate`): pre-evaluate linear pipeline pre-commit (validating all `VecExpr`s); Stage 3 inserts directly into `output_spine`.
    2. Single-stage linear + `Distinct` (+ infallible `Project`): pre-evaluate upstream linear ops; `Distinct` weights stay in `{-1, 0, +1}`.
    3. Single-stage linear + `GroupBy` (no fallible post-agg expressions): pre-evaluate upstream linear ops, compute `i256` `GroupByCheckedBounds`, acquire brief optimistic `HeadroomReservation` (releasing lock before WAL `fdatasync`!). Returns `NeedsExactFallback` near `i64::MIN`/`i64::MAX`/`u64::MAX`.
    4. Single-stage linear + `InnerJoin` (no fallible residual/post-join expressions): check weight-mass bound `left * right <= i64::MAX` via brief `JoinMassReservation` (releasing lock before WAL `fdatasync`!).
- **Tier 2 (Exact Non-Mutating Dry-Run Fallback):**
  - Used for deeply composed circuits (`Join -> GroupBy -> Project`, `Window`, `TopK`, `Left`/`Semi`/`Anti` joins, cascading `Sync -> Sync` views), when `group_commit.enabled == false`, or when Tier 1 returns `NeedsExactFallback`.
  - Acquires `db.view_fallback_lock`, drains in-flight Tier-1 reservations on affected views, and calls `circuit.prepare_step(&deltas)` in topological view order **without mutating any `ColumnarSpine`**. Any SQL error aborts cleanly before Stage 1 (WAL); on success, Stage 3 runs the pre-validated `PreparedCircuitStep::apply` under `commit_publish_state`.
- **Async Views (`ViewRefreshMode::Async`):**
  - Completely excluded from `TxnState::commit` Stage-1/Stage-3 view dispatch (`has_sync_views_for_any`). Commits only write the standard compact CDC frame to `wal.log`/`cdc/`, decoupling OLTP commit latency from heavy views.

**Strict Acyclic Lock Hierarchy:**
```text
checkpoint_gate
  -> commit_ddl_gate
    -> catalog_persist_lock (DDL only)
    -> view_fallback_lock (Tier-2 commits only)
    -> ViewRegistry::inner
      -> MaterializedView::reservations (canonical ViewId order)
        -> commit_assign_lock (Stage 1)
          -> commit_publish_state (Stage 3)
            -> TxnManager::state
            -> CdcLog::inner (leaf — released BEFORE view step)
            -> MaterializedView::circuit_lock
              -> MaterializedView::output_snapshot (brief Arc swap, leaf)
              -> MaterializedView::cdc_hub (leaf, notifies ViewCdcReader)
```
- **OLAP view queries (`SELECT ... FROM mv`)**: acquire `ViewRegistry::inner.read()` briefly to clone `Arc<MaterializedView>`, then `output_snapshot.read()` (~20 ns) to clone `SpineSnapshot`, then scan **100% lock-free**.
- **Async background worker**: acquires `CdcLog::inner` (via `CdcReader`), releases it, acquires `circuit_lock` to step & swap `output_snapshot` & notify `applied_cv`, releases `circuit_lock`, then acquires `CdcLog::inner` to advance `update_view_watermark`. Never holds `CdcLog::inner` and `circuit_lock` simultaneously.

### 5. Async View Pinning, Catch-Up & Causal Barriers
- Registering an `Async` view under `commit_ddl_gate.write()`:
  1. Seeds `DbspCircuit` from the consistent MVCC snapshot at `seed_ts = latest_commit_ts()`.
  2. Calls `cdc.update_view_watermark(view_id, seed_ts)` and `self.arm_delta_recording()` **before** releasing `commit_ddl_gate.write()` — automatically activating `cdc.should_record() == true` even when `CdcConfig::enabled == false` and closing the lost-commit window via Phase 4A's `Error::CdcConsumerRaced`.
  3. Opens `CdcReader` at `from_commit_ts = seed_ts + 1` with `table_filter = Some(source_table_ids)` and spawns thread `fdb-view-<name>`.
- Worker loop drains available `CdcBatch`es (coalescing bursts up to 64 batches / 16K rows when no `ViewCdcReader` needs per-commit granularity, or stepping per commit when view CDC subscribers are attached), updates `applied_commit_ts` + `applied_cv.notify_all()`, advances `cdc.update_view_watermark`, and ALSO advances `applied_commit_ts` across filtered-out commits (using `reader.position()` and `cdc.last_commit_ts()` when caught up) so `wait_for_view_commit_ts(name, target_ts, timeout)` never stalls on commits touching unrelated tables or empty commits!
- On a runtime error in an async worker (e.g., `SUM(INT64) overflow` or `CdcSlotExpired`), records `last_error`, wakes `applied_cv` (so waiters fail immediately with `Error::SqlExec` / `Error::CdcSlotExpired`), and exits cleanly.
- On `drop_view` or `Database::drop`, sets per-view `stop: AtomicBool` + calls `cdc.notify_waiters()` (zero-delay wakeup) and joins the worker thread outside `ViewRegistry::inner` / `commit_ddl_gate` locks.

### 6. Clean Replacement Boundary & Phase 6 Readiness
- **Deleted in Phase 5 (added to `FORBIDDEN_IDENTIFIERS` in `tests/docs_tests.rs`):** `DistinctView`, `GroupByView`, `JoinView`, `RegisteredView`, `ViewScanSource`, `register_distinct_view`, `register_group_by_view`, `register_join_view`.
- **Retained algebraic primitives:** `AbelianGroup`, `ZSet`, `IndexedZSet`, `ArrowZSetBatch`, `Delay`, `Integrate`, `Differentiate`, `IncrementalFilter`, `IncrementalMap`, `IncrementalDistinct`, `IncrementalJoin`, `IncrementalGroupBy`, `AggSpec`, `AggValue` remain in `src/dbsp/{mod,zset,operator}.rs` for algebraic testing and library users (§3.5).
- **Phase 6 hooks laid cleanly in Phase 5:** `MaterializedView` stores `view_id: ViewId`, `sql_definition: String`, `refresh_mode: ViewRefreshMode`, `source_table_ids: Vec<TableId>`, and `ColumnarSpine` supports `SpineBacking::Directory { dir, next_run_id }` + `flush_all_to_disk(sync: bool)` so Phase 6 adds durable `CatalogData::views` and `views/v_<id>/manifest.current` without touching `ColumnarSpine` or `DbspCircuit` internals.

---

## Proposed Changes

### Component 1: Error Variant, Updated `"FDBR"` Format v1, Spill/Memory & `MergeCursor` Upgrades

#### [MODIFY] [error.rs](file:///home/gigid/dev/fdb/src/error.rs)
- Add `Error::ViewNotIncremental(String)` with `Display` formatting `"materialized view query is not incrementalizable: {msg}"`.

#### [MODIFY] [memory.rs](file:///home/gigid/dev/fdb/src/exec/spill/memory.rs)
- Add `MemoryManager::force_alloc(&self, delta: usize)` (atomically adds `delta` to `used_bytes` and updates `peak_bytes` without rejecting at `limit_bytes`) and `pub(crate) fn grow_overcommit(&mut self, delta: usize)` on `MemoryReservation` for Stage-3 post-commit DBSP spine maintenance safety.

#### [MODIFY] [manager.rs](file:///home/gigid/dev/fdb/src/exec/spill/manager.rs)
- Add `pub fn create_spine_file(&self, spine_id: u64, run_id: u64) -> Result<(Arc<SpillFile>, File)>` creating `s_<spine_id>_<run_id>.spine` with the same `0600` permissions, exclusive lock acquisition, and RAII unlink-on-drop `SpillFile` handle as `.run` files, plus `alloc_spine_id(&self) -> u64`.
- Update `is_spill_file_name` in `sweep_locked_directory` to recognize both `q_<query_id>_<seq>.run` and `s_<spine_id>_<run_id>.spine` so crashed ephemeral `.spine` files are swept automatically on `Database::open()`.

#### [MODIFY] [run_file.rs](file:///home/gigid/dev/fdb/src/exec/spill/run_file.rs)
- Keep `RUN_VERSION: u32 = 1` and update Format v1 in place (no backward compatibility with the pre-Phase 5 unchecksummed descriptor layout; remove the stale comment in `run_file.rs` about needing a future version).
- Add `BloomKeyExtractor` enum:
  ```rust
  #[derive(Debug, Clone, PartialEq, Eq)]
  pub enum BloomKeyExtractor {
      FullKey,
      SortPrefix(Vec<(DataType, bool /* asc */)>),
      JoinPrefix(Vec<DataType>),
  }
  ```
  with `extract<'a>(&self, full_key: &'a [u8]) -> &'a [u8]` scanning self-delimiting leading key components in $O(\text{prefix\_len})$ without heap allocation.
- Extend `RunWriteOptions` with `pub bloom_key_extractor: BloomKeyExtractor` (default `FullKey`) and `pub keep_file_open: bool` (default `false` for OLAP `.run`; `true` for `.spine`).
- Store `schema_crc32c: u32 = crc32c(&schema_desc)` in `RunFileWriter` and write it into `header[52..56]` (leaving `header[56..60]` zero; `header_crc32c` over `[4..60]` automatically covers it).
- Add `RunFileWriter::create_spine(spill_mgr, spine_id, run_id, schema, options, reservation) -> Result<Self>` and `RunFileWriter::finish_with_sync(self, stats, sync_data: bool) -> Result<Arc<RunFileReader>>` (calling `file.sync_data()?` when `sync_data == true` for Phase 6).
- In `RunFileWriter::write_encoded_block`, extract `bloom_key = self.options.bloom_key_extractor.extract(keys.key_at(row))` before inserting into `BlockedBloomFilter` (skipping consecutive identical prefix keys).
- In `RunFileReader::open_file`: validate `version == RUN_VERSION` (`1`), validate `header[56..60] == [0u8; 4]`, read `schema_crc32c` from `header[52..56]`, read `schema_bytes`, verify `crc32c(&schema_bytes) == schema_crc32c` **before** calling `decode_schema_descriptor` (returning `Error::SpillCorrupt` on mismatch).
- Add `RunFileReader::may_contain_prefix(&self, prefix: &[u8]) -> bool`: checks `is_sorted() && !index.is_empty()`, checks `max_key >= prefix` and `prefix_successor(prefix).is_none_or(|hi| min_key < hi)`, then checks `bloom.may_contain(prefix)` if present.
- Add unit tests verifying a single-bit flip inside the schema/sort descriptor is now rejected with `Error::SpillCorrupt`, and testing `may_contain_prefix` across `SortPrefix` and `JoinPrefix` runs.

#### [MODIFY] [merge.rs](file:///home/gigid/dev/fdb/src/exec/spill/merge.rs)
- Upgrade `MergeCursor::next_batch_consolidate`:
  - Replace linear `consolidated.iter_mut().find(...)` with a `HashMap<Vec<u8>, usize>` for $O(M)$ subgrouping whenever multiple distinct payloads share a key.
  - Add a fast path when `keys_are_full_row_unique` (or single-key group): skip `encode_row_payload` completely and sum `i128` weights directly (verifying final `i64::try_from`).
  - Cache per-batch `Vec<ColumnReader>` outside the per-row loop when fallback payload encoding is needed.
  - Account output batch / working buffer memory via `self.reservation.sibling("merge_consolidate_out")`.
- Add `MergeCursor::next_batch_prefix(&mut self, prefix: &[u8], hi_bound: Option<&[u8]>, cancelled: &AtomicBool) -> Result<Option<(ExecBatch, EncodedKeys)>>`: streams consolidated rows while `key >= prefix` and `hi_bound.is_none_or(|hi| key < hi)`, stopping immediately at the first key past the prefix without reading further blocks!

---

### Component 2: Out-of-Core LSM-Spine (`src/exec/spill/spine.rs`)

#### [NEW] [spine.rs](file:///home/gigid/dev/fdb/src/exec/spill/spine.rs)
- **Core Types:**
  - `SpineKeySpec`:
    ```rust
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum SpineKeySpec {
        /// Key = all payload columns ascending NULLS LAST (`Distinct`, output spine).
        FullRow,
        /// Key = prefix sort columns + full-row tiebreaker (`GroupBy`, `Min`/`Max`, `Window`, `TopK`).
        SortPrefix {
            prefix_cols: Vec<(usize, SortKeyDir)>,
            prefix_types: Vec<DataType>,
            append_row_tiebreaker: bool,
        },
        /// Key supplied explicitly by caller (computed join / window expressions) with known prefix layout.
        External {
            sort_dirs: Vec<SortKeyDir>,
            bloom_extractor: BloomKeyExtractor,
        },
    }
    ```
  - `SpineBacking`:
    ```rust
    #[derive(Clone)]
    pub enum SpineBacking {
        /// Phase 5 default: ephemeral `.spine` runs managed by `SpillManager` (unlink-on-drop, swept on open).
        Ephemeral {
            spill: Arc<SpillManager>,
            spine_id: u64,
            next_run_id: Arc<AtomicU64>,
        },
        /// Phase 6 ready: durable directory `<db_dir>/views/v_<id>/run_<run_id>.spine`.
        Directory {
            dir: PathBuf,
            next_run_id: Arc<AtomicU64>,
        },
    }
    ```
  - `MemSpineRun`: immutable in-memory sorted & consolidated weighted run holding `batch: ExecBatch`, `keys: Arc<EncodedKeys>`, `min_key: Vec<u8>`, `max_key: Vec<u8>`, `mem_bytes: usize`, `_reservation: MemoryReservation`.
  - `SpineRun`: `enum SpineRun { InMemory(Arc<MemSpineRun>), OnDisk(Arc<RunFileReader>) }`, with uniform helpers `row_count()`, `min_key()`, `max_key()`, `may_contain_key(k)`, `may_contain_prefix(p)`, `to_merge_source()`.
  - `SpineSnapshot` (`Clone`, `Send + Sync`): `{ schema: SchemaRef, runs: Vec<SpineRun>, memory: Arc<MemoryManager>, target_batch_size: usize }` — immutable lock-free read handle!
    - `scan_all(&self, cancelled: &AtomicBool) -> Result<SpineScanIter>` (streams consolidated non-zero `ExecBatch`es via `MergeCursor::ZSetConsolidate`).
    - `seek_prefix(&self, prefix: &[u8], cancelled: &AtomicBool) -> Result<Vec<ExecBatch>>` (and streaming `seek_prefix_iter`): filters `runs` via `may_contain_prefix`, uses zero-copy binary-search fast path for a single `InMemory` candidate, else opens `MergeCursor` over matching runs and calls `seek(prefix)` + `next_batch_prefix`.
    - `get_exact_weight(&self, full_key: &[u8]) -> Result<i128>`: checks `may_contain_key` per run; binary searches `MemSpineRun` in RAM or reads at most 1 block via `seek_block` on `OnDisk` runs, summing exact `i128` weights with zero `MergeCursor` allocation!
    - `first_positive_under_prefix(&self, prefix: &[u8]) -> Result<Option<(RecordBatch, usize)>>`: specialized $O(\log B)$ fast helper for `Min`/`Max` spines returning the very first consolidated row with `weight > 0` under `prefix`!
    - `first_n_expanded(&self, n: usize, cancelled: &AtomicBool) -> Result<Vec<(RecordBatch, usize)>>`: streams only the first `n` positive-weight rows (accounting for multiplicities) from the head of the spine for `SpineTopKOp`!
  - `SpineStats`: `{ total_mem_bytes: usize, total_disk_bytes: u64, mem_runs: usize, disk_runs: usize, compactions: u64 }`.
  - `ColumnarSpine`:
    - Fields: `schema`, `key_spec`, `levels: Vec<Vec<SpineRun>>`, `mem_budget_bytes`, `total_mem_bytes`, `memory: Arc<MemoryManager>`, `backing: SpineBacking`, `target_batch_size: usize`, `compactions: u64`, `global_compactions: Option<Arc<AtomicU64>>`.
    - `insert_delta(&mut self, delta: ExecBatch) -> Result<()>` (encodes keys per `key_spec`, delegates to `insert_keyed_delta`).
    - `insert_keyed_delta(&mut self, delta: ExecBatch, keys: EncodedKeys, stage3_infallible: bool) -> Result<()>`:
      1. Drops zero-weight rows, compacts sparse views, sorts `0..n` by `keys`, consolidates adjacent equal `full_key`s in RAM (summing `i64` weights checked, dropping zeros).
      2. If empty after consolidation, returns `Ok(())`.
      3. Computes `run_mem_bytes = exec_batch_memory_bytes(&batch) + keys.memory_bytes() + overhead`.
      4. Checks budget (`total_mem_bytes + run_mem_bytes <= mem_budget_bytes` and `reservation.try_grow(run_mem_bytes) == Ok(MemoryPressure::Ok)`):
         - Fits in RAM -> pushes `SpineRun::InMemory` to `levels[0]`, increments `total_mem_bytes`, runs L0→L1 RAM compaction if `levels[0].len() >= LEVEL_FANOUT`, and if `levels[1].len() >= LEVEL_FANOUT` flushes L0+L1 to disk `L2`.
         - Exceeds budget or memory pressure -> flushes existing `L0` + `L1` (plus incoming batch if itself `> mem_budget_bytes`, otherwise incoming lands in empty `L0`) to a new sorted bloom-indexed `.spine` file at `L2` (using `grow_overcommit` for merge scratch when `stage3_infallible == true`, and falling back to overcommitted `L0` retention if disk I/O fails post-commit), then cascades on-disk compactions for `lvl >= 2` whenever `levels[lvl].len() >= LEVEL_FANOUT`.
      5. Increments `self.compactions` and `global_compactions` on every compaction.
    - `snapshot(&self) -> SpineSnapshot` ($O(\text{runs})$ `Arc` clones).
    - `flush_all_to_disk(&mut self, sync_data: bool) -> Result<Vec<Arc<RunFileReader>>>` (Phase 6 checkpoint hook).
    - `stats(&self) -> SpineStats`.

#### [MODIFY] [mod.rs](file:///home/gigid/dev/fdb/src/exec/spill/mod.rs) & [mod.rs](file:///home/gigid/dev/fdb/src/exec/mod.rs)
- Declare `pub mod spine;` and re-export `ColumnarSpine`, `SpineBacking`, `SpineKeySpec`, `SpineRun`, `SpineScanIter`, `SpineSnapshot`, `SpineStats`, `BloomKeyExtractor`.

---

### Component 3: Shared Pipeline Helpers & Lock-Free `SpineScanSource`

#### [MODIFY] [join.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/join.rs)
- Make `pub(crate) fn encode_join_key_value(val: &Value, null_safe: bool, out: &mut Vec<u8>) -> bool` accessible so `src/dbsp/ops/join.rs` shares the exact canonical numeric/null-safe join-key encoding verbatim with OLAP `HashJoin`.

#### [MODIFY] [window.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/window.rs)
- Expose `pub(crate) fn eval_single_sorted_partition(batch: &RecordBatch, order_by: &[SortKeySpec], funcs: &[VecWindowFunc], params: &[Value]) -> Result<Vec<ArrayRef>>` wrapping `compute_single_partition_peers` + `eval_window_column` so `SpineWindowOp` reuses the exact OLAP window evaluator with zero duplicated frame logic.

#### [MODIFY] [scan.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/scan.rs), [plan.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/plan.rs), [mod.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/mod.rs), [batch.rs](file:///home/gigid/dev/fdb/src/exec/batch.rs)
- Replace `ViewScanSource` / `ViewScanLocal` with **`SpineScanSource`** / **`SpineScanLocal`**:
  - On first `next_batch`, validates view `registration_id` via `prepared_view(db, &self.view_name, self.registration_id)?`, clones an immutable `SpineSnapshot` (`view.snapshot_output()` — $O(1)$, lock-free!), and constructs a `MergeCursor` (`MergeMode::ZSetConsolidate`) bounded by `ctx.reserve_memory("spine_scan_cursor")`.
  - Streams batches lazily:
    - Fast path when all weights in the batch equal `1`: drops `weights` with zero row copying.
    - General path when any weight `> 1` or `<= 0`: expands rows by positive weight via `arrow_select::take::take_record_batch`, chunking at `target_batch_size` into a small `pending: VecDeque<ExecBatch>`.
    - Aligns column schema to `self.output_schema` (`F-003` exact schema match), applies optional pushed `VecExpr` filter, compacts sparse views, and updates `ctx.stats.add_rows_scanned`.
  - Update `SourceDesc::ViewScan` in `plan.rs` to construct `SpineScanSource` (keep `EXPLAIN` output `MaterializedViewScan [view=...]` or `SpineScan [view=...]` consistent with existing explain tests — verify `tests/sql_optimizer_tests.rs` and `tests/vectorized_exec_tests.rs` for any string assertions on `MaterializedViewScan`!).
  - Update doc comment in `src/exec/batch.rs:782` to remove the stale `ViewScanSource` mention.

---

### Component 4: Composable DBSP Circuit Operators & Lowering (`src/dbsp/`)

#### [NEW] [mod.rs](file:///home/gigid/dev/fdb/src/dbsp/ops/mod.rs)
- Common helpers shared across spine-backed DBSP operators:
  - `consolidate_exec_batch(schema, batches) -> Result<Option<ExecBatch>>` (consolidates rows by full-row key in RAM with checked `i128` -> `i64` weights, eliminating 0-weights).
  - `encode_batch_full_keys(batch) -> Result<EncodedKeys>`.
  - `expand_positive_weights(batch) -> Result<RecordBatch>` (for `SpineWindowOp` and `SpineTopKOp`).
  - `SpineFactory`: closure/struct holding `memory: Arc<MemoryManager>`, `backing: SpineBacking`, `mem_budget_bytes: usize`, `target_batch_size: usize`, `global_compactions: Option<Arc<AtomicU64>>` so every operator creates `ColumnarSpine`s cleanly with unique `spine_id`s.

#### [NEW] [distinct.rs](file:///home/gigid/dev/fdb/src/dbsp/ops/distinct.rs)
- `SpineDistinctOp`:
  - Owns 1 `ColumnarSpine` (`SpineKeySpec::FullRow`).
  - `prepare_step(&self, delta: &ExecBatch) -> Result<PreparedDistinctStep>`:
    - Consolidates `delta` by full row.
    - Queries `old_w = self.spine.snapshot().get_exact_weight(key)?` for each distinct row in `delta`.
    - Computes `new_w = old_w + dw` (verifying `i64` fit if `new_w != 0`).
    - Builds emitted `out_delta` (`+1` when `old_w <= 0 && new_w > 0`, `-1` when `old_w > 0 && new_w <= 0`).
  - `apply_prepared(&mut self, prepared: PreparedDistinctStep, stage3_infallible: bool) -> Result<Option<ExecBatch>>`: inserts consolidated input delta into `self.spine` and returns `out_delta`.

#### [NEW] [join.rs](file:///home/gigid/dev/fdb/src/dbsp/ops/join.rs)
- Shared key encoder `encode_join_side_keys(batch, key_exprs, null_safe, key_casts, keep_null_sentinel) -> Result<(ExecBatch, EncodedKeys, Vec<Vec<u8>>)>`:
  - Evaluates `VecExpr` equi-keys, applies `Timestamp`/`VarChar` cast when needed, encodes canonical keys via `encode_join_key_value` (shared from `exec/pipeline/join.rs`), appends `encode_row_key_columns` tiebreaker, and skips NULL non-null-safe rows (unless `keep_null_sentinel == true` for `Left`/`Anti` left side, where sentinel prefix `0xFF` keeps them addressable and non-matching!).
- `SpineBilinearJoinOp` (`JoinKind::Inner` and `JoinKind::Cross`):
  - Owns `left_spine: ColumnarSpine` and `right_spine: ColumnarSpine` (`SpineKeySpec::External` with `BloomKeyExtractor::JoinPrefix`, or `FullRow` for `Cross`).
  - `prepare_step(&self, d_left, d_right)`:
    - Computes exact bilinear output using `left_snap` and `right_snap` without mutating spines:
      1. For each distinct join key `k` in `d_left`: probes `right_snap.seek_prefix(k)` -> forms `(d_left_k ⋈ right_k)` batches with checked `w_l * w_r` (accumulating in `i128` across the 3 bilinear terms so cancelling terms within one commit never spuriously overflow!).
      2. For each distinct join key `k` in `d_right`: probes `left_snap.seek_prefix(k)` -> `(left_k ⋈ d_right_k)`, PLUS in-memory `(d_left_k ⋈ d_right_k)`.
      3. Evaluates optional `residual: Vec<VecExpr>` on joined pairs, consolidates output rows (cancelling opposing weights, validating final `i64` output weight).
  - `apply_prepared(&mut self, prepared, stage3_infallible)`: inserts `d_left` into `left_spine` and `d_right` into `right_spine`, returns consolidated `out_delta`.
  - Also exposes `delta_weight_mass` helper for Tier-1 optimistic group-commit reservation (`left_mass * right_mass <= i64::MAX`).
- `SpineOuterJoinOp` (`JoinKind::Left`) & `SpineSemiJoinOp` (`JoinKind::Semi` / `JoinKind::Anti`):
  - Own `left_spine: ColumnarSpine` (retaining NULL-key left rows under sentinel `0xFF`) and `right_spine: ColumnarSpine`.
  - `prepare_step(&self, d_left, d_right)`:
    - Computes inner bilinear matches (for `Left`) AND exact per-left-row match-count transitions across all keys touched by `d_left` or `d_right`:
      - Fast path when `residual.is_empty()`: right-side match count depends only on key `k` (`old_rc`, `new_rc`). Only scans `left_snap.seek_prefix(k)` when `d_right` changes `k`'s match count across `0 ↔ >0`!
      - General path when `!residual.is_empty()`: evaluates `residual` over `(left_rows_for_k, old_right_rows_for_k)` and `(new_left_rows_for_k, new_right_rows_for_k)` to compute exact `old_matches(l)` and `new_matches(l)` per affected left row `l`.
    - Emits exact `(l, NULLs)` retractions/insertions for `Left`, or exact `l` retractions/insertions for `Semi`/`Anti`, consolidating output delta before returning.
  - `apply_prepared(&mut self, prepared, stage3_infallible)`: inserts `d_left` into `left_spine` and `d_right` into `right_spine`.

#### [NEW] [agg.rs](file:///home/gigid/dev/fdb/src/dbsp/ops/agg.rs)
- `SpineGroupByOp`:
  - Supports `CountStar`, `Count`, `Sum` (`Int32`/`Int64` -> `Int64`, `UInt64` -> `UInt64`, `Float32`/`Float64` -> `Float64`), `Avg` (-> `Float64`), `Min`, `Max`, BOTH with `distinct == false` and `distinct == true`, and BOTH grouped (`!group_by.is_empty()`) and ungrouped (`group_by.is_empty()`).
  - **Backing `ColumnarSpine`s:**
    1. `state_spine: ColumnarSpine`: keyed by `group_key` (`SortPrefix` without tiebreaker needed on lookup, plus full state row as payload):
       - Stores `[group_cols..., total_weight_i128_bytes(VarBytes), agg_state_cols...]` where:
         - `Count`/`CountNonNull`: `count_i128` (`VarBytes` 16B)
         - `SumI64`/`SumU64`: `sum_i256` (`VarBytes` 32B) + `non_null_i128` (`VarBytes` 16B)
         - `SumF64`: `finite_sum: Float64`, `non_null_i128`, `nan_i128`, `pos_inf_i128`, `neg_inf_i128` (exact retraction of `NaN`/`±Inf`!)
         - `Avg`: `int_sum_i256`, `finite_float_sum: Float64`, `non_null_i128`, `nan_i128`, `pos_inf_i128`, `neg_inf_i128`
         - `Min`/`Max`: value read from dedicated sorted `extremum_spines[i]`
       - State updates emit `(-1, old_state_row) + (+1, new_state_row)` into `state_spine` so LSM compaction eliminates obsolete states automatically.
    2. `extremum_spines: Vec<Option<ColumnarSpine>>`: for each `Min` agg, a `ColumnarSpine` keyed by `(group_key ASC, arg_val ASC NULLS LAST)`; for each `Max` agg, keyed by `(group_key ASC, arg_val DESC NULLS LAST)`. Finding the new `MIN`/`MAX` after retraction calls `first_positive_under_prefix(group_key)` ($O(\log B)$, 1 row!).
    3. `distinct_spines: Vec<Option<ColumnarSpine>>`: for each `distinct == true` non-`Min`/`Max` agg, a `ColumnarSpine` keyed by `(group_key, arg_val)` tracking per-(group, value) multiplicity and feeding `+1`/`-1` transitions into the group's accumulator only on `0 ↔ >0` crossings!
  - **Empty-table ungrouped semantics (`group_by.is_empty()`):**
    - `initialize_empty_state()` emits the single initial SQL row `(0 for Count/CountStar, NULL for Sum/Avg/Min/Max)` with weight `+1`!
    - On subsequent steps, when `total_weight` transitions `0 -> >0` or `>0 -> 0`, retracts old row (`-1`) and emits new row (`+1`), matching `SELECT COUNT(*), SUM(x) FROM t` on empty tables 100%!
  - **Checked overflow & Tier-1 headroom bounds:**
    - `prepare_step(&self, delta)` validates every touched group's `Count` (`i64`), `SumI64` (`i64`), and `SumU64` (`u64`) outputs from exact `i128`/`i256` accumulators (returning `Error::SqlExec("COUNT overflow" | "SUM(INT64) overflow" | "SUM(UINT64) overflow")`) without mutating any spine!
    - Also exposes `compute_checked_bounds(delta)` and `can_reserve_checked(bounds, reserved_pos, reserved_neg)` (using `state_spine.snapshot()` for touched groups) so single-stage `GroupBy` views keep lock-free concurrent group commit!

#### [NEW] [window.rs](file:///home/gigid/dev/fdb/src/dbsp/ops/window.rs)
- `SpineWindowOp`:
  - Owns 1 `ColumnarSpine` (`SpineKeySpec::External` with key = `partition_key || order_key || full_row_tiebreaker` and `BloomKeyExtractor::SortPrefix(partition_types)`).
  - `prepare_step(&self, delta)`:
    - Evaluates `partition_by` and `order_by` `VecExpr`s on `delta` to encode keys and collect the distinct touched `partition_key`s.
    - For each touched `partition_key`:
      1. Scans `old_batches = self.input_spine.snapshot().seek_prefix(pk)?`, expands `w > 0`, evaluates window columns via `eval_single_sorted_partition` -> `old_out`.
      2. Merges `old_batches` + `delta_for_pk` in memory (via `MergeCursor` / key sort + `ZSetConsolidate`), expands `w > 0`, evaluates window columns via `eval_single_sorted_partition` -> `new_out`.
      3. Emits consolidated `new_out - old_out`!
  - `apply_prepared(&mut self, prepared, stage3_infallible)`: inserts `delta` into `self.input_spine` and returns consolidated output delta.

#### [NEW] [topk.rs](file:///home/gigid/dev/fdb/src/dbsp/ops/topk.rs)
- `SpineTopKOp`:
  - Stores constant `limit: usize`, `offset: usize`, `order_by: Vec<SortKeySpec>`, and 1 `ColumnarSpine` keyed by `order_key || full_row_tiebreaker`.
  - `prepare_step(&self, delta)`:
    - Reads first `offset + limit` positive rows from `self.input_spine.snapshot().first_n_expanded(offset + limit)` -> slices `[offset..]` as `old_topk`.
    - Creates an overlay `MergeCursor` (`ZSetConsolidate`) combining `self.input_spine.snapshot()` + sorted in-memory `delta` (zero mutation to `input_spine`!) and reads first `offset + limit` positive rows -> slices `[offset..]` as `new_topk`.
    - Emits consolidated `new_topk - old_topk`!
  - `apply_prepared(&mut self, prepared, stage3_infallible)`: inserts `delta` into `self.input_spine` and returns consolidated output delta.

#### [NEW] [circuit.rs](file:///home/gigid/dev/fdb/src/dbsp/circuit.rs)
- `StreamId(pub usize)` and `CircuitCommitMode`:
  - `OptimisticLinear` (stateless DAG only)
  - `OptimisticDistinct` (linear + single `Distinct`)
  - `OptimisticGroupBy { op_idx: usize, checked_len: usize }`
  - `OptimisticInnerJoin { op_idx: usize }`
  - `ExactFallback` (all multi-stateful, `Left`/`Semi`/`Anti`, `Window`, `TopK`, `DISTINCT`-agg, or fallible post-stateful expressions)
- `validate_dbsp_plan(graph: &PlanGraph, meta: &PlanMeta, db: &Database, refresh_mode: ViewRefreshMode) -> Result<()>`:
  - Verifies zero remaining `RelNode::Apply`, zero `MirExpr::Param` anywhere in the graph, zero `DbspCompat::BatchOnly` nodes (turning `BatchOnly(reason)` into `Error::ViewNotIncremental(reason)`), validates `TopK` (`limit.is_some()`, constant non-negative `limit`/`offset`), validates `Window` frame bounds, validates `Join` key-type compatibility, and rejects `Sync` view depending on an `Async` view!
- `lower_plan_graph_to_circuit(graph, meta, db, refresh_mode, spine_factory) -> Result<DbspCircuit>`:
  - Walks `graph.topological_order()`, lowering each `NodeId` to its `CircuitOp` with `ColId -> positional slot` maps and `VecExpr` compilation (reusing `MirExpr::to_bound_expr` + `VecExpr::from_bound`!).
  - Handles `Scan::pushed_filters`, `Scan` column capture (recording `TableId`, `schema_version`, `captured_cols`, and `TableSchema` defaults for `AddColumn` padding), shared `NodeId` fan-out (`ref_count > 1`), and final `output_cols` alignment projection.
  - Builds `output_spine: ColumnarSpine` (`SpineKeySpec::FullRow`) with exact `output_schema`.
  - Runs `initialize_empty_state()` so `Values` and empty-table ungrouped `Aggregate`s immediately populate `output_spine`.
- Methods on `DbspCircuit`:
  - `prepare_step(&self, table_deltas: &HashMap<TableId, ExecBatch>, view_deltas: &HashMap<ViewId, ExecBatch>) -> Result<PreparedCircuitStep>` (non-mutating topological dry-run!)
  - `apply_prepared(&mut self, prepared: PreparedCircuitStep, stage3_infallible: bool) -> Result<Option<ExecBatch>>` (applies spine updates + `output_spine.insert_delta` and returns consolidated root output delta!)
  - `step(&mut self, table_deltas, view_deltas, stage3_infallible) -> Result<Option<ExecBatch>>` (`prepare_step` + `apply_prepared`)
  - `snapshot_output(&self) -> SpineSnapshot`
  - `explain_dbsp(&self, refresh_mode: ViewRefreshMode) -> String` (formatted topological DAG listing each `StreamId`, `Stateless` vs `ColumnarSpine(N spines, key=...)`, `refs=K`, and `Refresh: Sync | Async`)
  - `spine_stats(&self) -> ViewSpineStats`
  - `flush_all_spines_to_disk(&mut self, sync_data: bool) -> Result<()>` (Phase 6 readiness).

#### [MODIFY] [mod.rs](file:///home/gigid/dev/fdb/src/dbsp/mod.rs)
- Add `pub mod circuit;` and `pub mod ops;`. Keep `pub mod operator; pub mod view; pub mod zset;`.

---

### Component 5: Unified `MaterializedView`, `ViewRegistry`, Async Worker & View CDC (`src/dbsp/view.rs`, `src/cdc/`)

#### [MODIFY] [mod.rs](file:///home/gigid/dev/fdb/src/cdc/mod.rs), [codec.rs](file:///home/gigid/dev/fdb/src/cdc/codec.rs), [log.rs](file:///home/gigid/dev/fdb/src/cdc/log.rs), [reader.rs](file:///home/gigid/dev/fdb/src/cdc/reader.rs)
- In `src/cdc/mod.rs`: add `CdcEntry::ViewZSetDelta { view_id: ViewId, view_name: String, delta: ExecBatch }`.
- In `src/cdc/codec.rs`: handle `CdcEntry::ViewZSetDelta` cleanly by returning `Error::Unsupported` if passed to base-table `.clog` encoder (preserving Format v1 `.clog` wire layout verbatim!).
- In `src/cdc/log.rs`:
  - Add `pub(crate) fn notify_waiters(&self)` (`let _g = self.lock_inner(); self.notify_cv.notify_all();`) so dropping an `Async` view wakes its worker immediately.
  - Add `pub(crate) fn wait_for_commit_ts_or_stop(&self, target_ts: u64, timeout: Option<Duration>, stop: &AtomicBool) -> bool`.
- In `src/cdc/reader.rs`:
  - Refactor `CdcReader` into an enum wrapper `CdcReaderInner::Log(LogCdcReader) | CdcReaderInner::View(ViewCdcSubscription)` keeping the exact public API: `next_batch()`, `next_batch_blocking(timeout)`, `position()`.
  - Add `pub(crate) fn next_batch_blocking_until_stopped(&mut self, timeout: Option<Duration>, stop: &AtomicBool) -> Result<Option<CdcBatch>>` for the async view worker.

#### [MODIFY] [view.rs](file:///home/gigid/dev/fdb/src/dbsp/view.rs)
- **Remove completely:** `DistinctView`, `GroupByView`, `JoinView`, `RegisteredView`, `JoinKeyTransform`, and their old reservation/state structs.
- **Implement `ViewCdcHub` & `ViewCdcSubscription`:**
  - Lock-free fast check `subscriber_count: AtomicUsize` (zero overhead when no `open_view_cdc_reader` is attached).
  - Bounded per-subscriber queue (`DEFAULT_VIEW_CDC_MAX_BATCHES = 4096`, `DEFAULT_VIEW_CDC_MAX_BYTES = 64 MiB`): if a slow reader falls behind the cap, marks that subscriber expired so its next read returns `Error::CdcSlotExpired` instead of growing RAM unboundedly.
  - `publish(commit_ts, txn_id, delta: ExecBatch)` pushes O(1) cloned `ExecBatch`es and calls `notify_cv.notify_all()`.
  - `close()` wakes all waiting subscribers cleanly so they drain buffered items and return `Ok(None)`.
- **Implement `MaterializedView`:**
  - Immutable metadata: `view_id: ViewId`, `registration_id: u64`, `name: String`, `sql_definition: String`, `refresh_mode: ViewRefreshMode`, `output_columns: Vec<ColumnMeta>`, `output_schema: SchemaRef`, `source_table_ids: Vec<TableId>`, `source_view_ids: Vec<ViewId>`, `optimized_graph: Arc<PlanGraph>` (enables inlining when an `Async` view references an existing view!).
  - Concurrency & state:
    - `reservations: Mutex<ViewReservationState>` + `reservations_cv: Condvar` (for Tier-1 optimistic group-commit bounds).
    - `circuit: Mutex<CircuitState>` (`DbspCircuit`, `last_delta: Option<ExecBatch>`, `steps: u64`).
    - `output_snapshot: RwLock<SpineSnapshot>` (updated atomically on every step; cloned lock-free in $O(\text{runs})$ by `SpineScanSource` and `snapshot_output()`).
    - `progress: Mutex<ViewProgress>` + `progress_cv: Condvar` (`applied_commit_ts: u64`, `last_error: Option<String>`, `dropped: bool`).
    - `cdc_hub: Arc<ViewCdcHub>`.
    - `async_worker: Mutex<Option<AsyncWorkerHandle>>` (`stop: Arc<AtomicBool>`, `thread: Option<JoinHandle<()>>`).
  - Public methods: `name()`, `view_id()`, `registration_id()`, `refresh_mode()`, `sql_definition()`, `output_columns()`, `output_schema()`, `source_table_ids()`, `source_view_ids()`, `applied_commit_ts()`, `steps()`, `last_error()`, `snapshot_output()`, `materialize_rows()`, `last_delta()`, `explain_dbsp()`, `spine_stats()`.
- **Implement `AsyncViewWorker`:**
  - Spawns synchronous thread `fdb-view-<name>` tailing `CdcReader` from `seed_ts + 1`, coalescing bursts when `cdc_hub.subscriber_count() == 0`, stepping `MaterializedView`, updating `output_snapshot` + `applied_commit_ts` + `progress_cv` + `cdc.update_view_watermark(view_id, applied_ts)`.
  - Advances `applied_commit_ts` across filtered-out commits (`reader.position()`) and when caught up (`cdc.last_commit_ts()`).
  - Clean `stop_and_join()` signaled by `stop.store(true)` + `cdc.notify_waiters()`.
- **Upgrade `ViewRegistry`:**
  - Stores `views: HashMap<String, Arc<MaterializedView>>`, `views_by_id: HashMap<ViewId, Arc<MaterializedView>>`, and `topo_order: Vec<ViewId>` (topological dependency order for cascading `Sync -> Sync` views!).
  - Methods: `register(Arc<MaterializedView>)`, `get_view(name)`, `get_view_by_id(id)`, `list_views()`, `drop_view(name) -> Result<Option<Arc<MaterializedView>>>` (rejects with `Error::SqlExec` if `has_dependent_views(view_id)`!), `has_views_for_table(table_id)`, `has_views_for_any(tables)`, `has_sync_views_for_any(tables)`, `has_any_views()`, `stop_all_async_workers(cdc)`.
  - `prepare_for_group_commit(deltas: &HashMap<TableId, ExecBatch>) -> Result<Option<PreparedGroupCommitViews>>`: Tier-1 optimistic path over eligible non-cascading `Sync` views (acquiring reservations in canonical `ViewId` order).
  - `commit_deltas_with_publish(deltas: &HashMap<TableId, ExecBatch>, commit_fn)`: Tier-2 exact topological `prepare_step` path (including cascading `Sync -> Sync` views!), passing the pre-validated apply closure to Stage 3 `commit_publish_state` (receiving `commit_ts` and `txn_id` so `applied_commit_ts` and `ViewCdcHub` carry exact commit metadata!).

---

### Component 6: `Database` Integration (`src/db.rs`) & Public Exports (`src/lib.rs`)

#### [MODIFY] [db.rs](file:///home/gigid/dev/fdb/src/db.rs)
- Add `spine_compactions: Arc<AtomicU64>` to `Database` and `pub spine_compactions: u64` to `DatabaseStats`.
- **Delete** `register_distinct_view`, `register_distinct_view_with_names`, `register_group_by_view`, `register_group_by_view_with_names`, `register_join_view`, `register_join_view_with_names`, and `validate_view`.
- **Add new view & CDC APIs on `Database`:**
  - `pub fn create_materialized_view(&self, name: &str, sql_query: &str, refresh_mode: ViewRefreshMode) -> Result<Arc<MaterializedView>>` (binds, optimizes with `enable_access_paths: false`, lowers to `DbspCircuit`, seeds & registers).
  - `pub(crate) fn create_materialized_view_from_graph(&self, name: &str, sql_definition: String, graph: PlanGraph, refresh_mode: ViewRefreshMode, if_not_exists: bool) -> Result<Arc<MaterializedView>>`:
    1. Acquires `checkpoint_gate.read()` + `commit_ddl_gate.write()`.
    2. Checks table/view name collision (`if_not_exists`).
    3. If `refresh_mode == ViewRefreshMode::Async` and `graph` contains `RelNode::ViewScan`, inlines the referenced view's `optimized_graph` (with fresh `ColId`s) and re-validates so the async view tails base tables directly while still recording `source_view_ids` for `DROP MATERIALIZED VIEW` protection!
    4. Validates DBSP compatibility (`validate_dbsp_plan`), allocates `ViewId` from `catalog.write().next_view_id`, builds `DbspCircuit`.
    5. Captures `seed_ts = self.latest_commit_ts()`. If `seed_ts > 0`, streams existing rows for every subscribed `TableId` (via `PaxRangeCursor` chunked `ExecBatch`es with implicit `+1` weights — bounded memory!) and every direct `Sync` `ViewScan` (via `upstream.snapshot_output().scan_all()`) into `circuit.step(...)`. Resets `steps = 0` and `last_delta = None`.
    6. Calls `self.arm_delta_recording()`. If `refresh_mode == ViewRefreshMode::Async`, calls `self.cdc.update_view_watermark(view_id, seed_ts)`, opens `CdcReader` at `seed_ts + 1` filtered to `source_table_ids`, and spawns `AsyncViewWorker`.
    7. Inserts `Arc<MaterializedView>` into `self.views`.
  - `pub fn get_view(&self, name: &str) -> Option<Arc<MaterializedView>>`
  - `pub fn list_views(&self) -> Vec<String>`
  - `pub fn drop_view(&self, name: &str) -> Result<bool>`: acquires `commit_ddl_gate.write()`, removes from `ViewRegistry` (erroring if dependent views exist), releases `commit_ddl_gate`, stops & joins `AsyncViewWorker`, calls `cdc.remove_view_watermark(view_id)`, closes `cdc_hub`.
  - `pub fn view_applied_commit_ts(&self, name: &str) -> Result<u64>`
  - `pub fn wait_for_view_commit_ts(&self, name: &str, target_ts: u64, timeout: Option<Duration>) -> Result<bool>`
  - `pub fn open_view_cdc_reader(&self, name: &str) -> Result<CdcReader>`
  - `pub fn open_view_cdc_reader_with_snapshot(&self, name: &str) -> Result<(CdcReader, SpineSnapshot)>`
- **Update `PreparedCommitDeltas` & `TxnState::commit`:**
  - Replace `arrow_deltas: HashMap<TableId, ArrowZSetBatch>` with `view_deltas: HashMap<TableId, ExecBatch>` directly (zero redundant conversion!).
  - Gate `need_sync_views` on `db.views.has_sync_views_for_any(touched_tables)` so `Async`-only tables bypass Stage-3 view stepping completely while still recording CDC frames via `db.cdc.should_record()`.
  - Pass `(commit_ts, txn_id)` into `apply_views(commit_ts, txn_id)` inside `CommitSlotGuard::finish_ok` so `MaterializedView::applied_commit_ts` and `ViewCdcHub` receive exact commit metadata.
- **Update `Database::drop`:**
  - Call `self.cdc.close()` and `self.views.stop_all_async_workers(&self.cdc)` so all async background worker threads exit cleanly before `CdcLog`, `BufferPool`, `DiskManager`, and `SpillManager` drop.

#### [MODIFY] [lib.rs](file:///home/gigid/dev/fdb/src/lib.rs)
- Remove exports: `DistinctView`, `GroupByView`, `JoinView`, `RegisteredView`.
- Add exports: `ColumnarSpine`, `SpineKeySpec`, `SpineSnapshot`, `SpineStats`, `DbspCircuit`, `MaterializedView`, `ViewSpineStats`.

---

### Component 7: SQL Engine (`REFRESH SYNC | ASYNC`, `EXPLAIN DBSP`, `src/sql/views.rs`)

#### [MODIFY] [stats.rs](file:///home/gigid/dev/fdb/src/sql/opt/stats.rs)
- Fix `RelNode::TopK` DBSP classification: mark `limit.is_none() && offset.is_some()` as `DbspCompat::BatchOnly("OFFSET without LIMIT")` alongside `limit.is_none() && !order_by.is_empty()`.
- Update `DbspCompat` doc comment to reflect that Phase 5's `validate_dbsp_plan` now actively enforces `DbspCompat` during `CREATE MATERIALIZED VIEW` and `EXPLAIN DBSP`.

#### [MODIFY] [binder.rs](file:///home/gigid/dev/fdb/src/sql/binder.rs)
- Add `ExplainMode::Dbsp`.
- Extend `BoundStatement::CreateMaterializedView` with `refresh_mode: ViewRefreshMode` and `sql_definition: String`.
- In `parse_and_bind`:
  - Recognize `EXPLAIN DBSP <sql>` alongside `EXPLAIN LOGICAL <sql>` (rejecting nested `EXPLAIN`).
  - Recognize optional `REFRESH SYNC` / `REFRESH ASYNC` immediately before `AS` in `CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> [REFRESH SYNC | ASYNC] AS <query>` (defaulting to `ViewRefreshMode::Sync`; rejecting unknown `REFRESH <mode>` with `Error::SqlParse`), capturing the query SQL slice after `AS` into `sql_definition`.

#### [MODIFY] [views.rs](file:///home/gigid/dev/fdb/src/sql/views.rs)
- Delete legacy `register_join_mv`, `sql_join_key`, `sql_timestamp_join_key`, `materialize_view_rows`, and hardcoded `Distinct`/`GroupBy`/`Join` matchers.
- Simplify `view_columns(view: &MaterializedView) -> Vec<ColumnMeta>` to return `view.output_columns().to_vec()`.
- Implement `create_dbsp_materialized_view(db, name, sql_definition, query, refresh_mode, if_not_exists) -> Result<()>`:
  - Lowers `query` via `lower_query(&query)?`, optimizes with `opt::optimize_with_config(raw, db, &OptimizeConfig { enable_access_paths: false, ..Default::default() })?`, and delegates to `db.create_materialized_view_from_graph(...)`.
- Implement `explain_dbsp_query(db, query, refresh_mode) -> Result<String>` used by `EXPLAIN DBSP`.

#### [MODIFY] [planner.rs](file:///home/gigid/dev/fdb/src/sql/planner.rs) & [executor.rs](file:///home/gigid/dev/fdb/src/sql/executor.rs)
- Update `PhysicalPlan::CreateMaterializedView` with `refresh_mode: ViewRefreshMode` and `sql_definition: String`.
- Handle `ExplainMode::Dbsp` in `plan_stmt_inner` for both `BoundStatement::Query(q)` (`Sync`) and `BoundStatement::CreateMaterializedView { query, refresh_mode, .. }` (respecting declared `refresh_mode`, without registering the view!).
- Update `EXPLAIN` physical display for `CreateMaterializedView` to include `refresh={refresh_mode:?}`.
- Update `PhysicalPlan::DropMaterializedView` in `executor.rs` to propagate `db.drop_view(name)?`.
- Update `prepared_view` in `executor.rs` to return `Result<Arc<MaterializedView>>`.
- Update `RelNode::ViewScan` lowering in `planner.rs` to read `v.output_columns()` directly.

---

### Component 8: CLI, Benchmarks, Docs & Test Migration

#### [MODIFY] [pax-bench.rs](file:///home/gigid/dev/fdb/src/bin/pax-bench.rs) & [fdb-sql.rs](file:///home/gigid/dev/fdb/src/bin/fdb-sql.rs)
- Migrate `pax-bench.rs` line 276 from `db.register_group_by_view(...)` to `db.create_materialized_view("sum_by_region", "SELECT region, COUNT(*), SUM(val) FROM items GROUP BY region", ViewRefreshMode::Sync)?` and `view.materialize_rows()?`.
- Update `fdb-sql.rs` help text to document `EXPLAIN DBSP` and `CREATE MATERIALIZED VIEW ... [REFRESH SYNC | ASYNC] AS ...`.

#### [MODIFY] [docs_tests.rs](file:///home/gigid/dev/fdb/tests/docs_tests.rs) & Markdown Documentation
- Add removed public identifiers to `FORBIDDEN_IDENTIFIERS` in `tests/docs_tests.rs`:
  - `"DistinctView"`, `"GroupByView"`, `"JoinView"`, `"RegisteredView"`, `"ViewScanSource"`, `"register_distinct_view"`, `"register_group_by_view"`, `"register_join_view"`.
- Update prose and diagrams in:
  - [`README.md`](file:///home/gigid/dev/fdb/README.md)
  - [`AGENTS.md`](file:///home/gigid/dev/fdb/AGENTS.md)
  - [`docs/DBSP_ZSETS.md`](file:///home/gigid/dev/fdb/docs/DBSP_ZSETS.md)
  - [`docs/STORAGE_FORMAT.md`](file:///home/gigid/dev/fdb/docs/STORAGE_FORMAT.md) (updated `"FDBR"` Format v1 header with `schema_crc32c` + `.spine` run files; remove the old "UNCHECKSUMMED in v1" caveat)
  - [`docs/SQL.md`](file:///home/gigid/dev/fdb/docs/SQL.md) (`REFRESH SYNC | ASYNC`, `EXPLAIN DBSP`, full composable SQL MVs)
  - [`docs/RUST_API.md`](file:///home/gigid/dev/fdb/docs/RUST_API.md) (`MaterializedView`, `ColumnarSpine`, `create_materialized_view`, `view_applied_commit_ts`, `wait_for_view_commit_ts`, `open_view_cdc_reader`)
  - [`docs/EXECUTION.md`](file:///home/gigid/dev/fdb/docs/EXECUTION.md) (`SpineScanSource`, `ColumnarSpine`)
  - [`docs/ARCHITECTURE.md`](file:///home/gigid/dev/fdb/docs/ARCHITECTURE.md)
  - [`docs/GLOSSARY.md`](file:///home/gigid/dev/fdb/docs/GLOSSARY.md)
  - [`docs/GETTING_STARTED.md`](file:///home/gigid/dev/fdb/docs/GETTING_STARTED.md)

#### [MODIFY] Existing Test Suites Using Legacy View APIs
- [`tests/dbsp_tests.rs`](file:///home/gigid/dev/fdb/tests/dbsp_tests.rs): Keep pure algebraic `ZSet`/`Delay`/`Integrate`/`Differentiate`/`IncrementalDistinct` tests intact; migrate `register_*_view` tests to `db.create_materialized_view(...)` + `view.materialize_rows()` / `view.last_delta()`.
- [`tests/group_commit_tests.rs`](file:///home/gigid/dev/fdb/tests/group_commit_tests.rs): Migrate `register_*_view` calls to `db.create_materialized_view(...)` and `db.drop_view(...)?.` (still exercising concurrent Tier-1 group commit + Tier-2 exact overflow fallback + `ALTER TABLE ADD COLUMN`!).
- [`tests/hint_sweeper_tests.rs`](file:///home/gigid/dev/fdb/tests/hint_sweeper_tests.rs), [`tests/concurrency_tests.rs`](file:///home/gigid/dev/fdb/tests/concurrency_tests.rs), [`tests/cdc_tests.rs`](file:///home/gigid/dev/fdb/tests/cdc_tests.rs): Migrate `register_*_view` calls to `db.create_materialized_view(...)`.
- [`tests/vectorized_exec_tests.rs`](file:///home/gigid/dev/fdb/tests/vectorized_exec_tests.rs): Update `assert!(db.drop_view("orders_by_cust").unwrap())` in `F-028`.
- [`tests/sql_transaction_tests.rs`](file:///home/gigid/dev/fdb/tests/sql_transaction_tests.rs) (line 340) & [`tests/sql_query_tests.rs`](file:///home/gigid/dev/fdb/tests/sql_query_tests.rs) (line 477): Previously asserted that `SELECT a_value FROM a JOIN b ...` and `SELECT g, COUNT(x + 1) FROM t GROUP BY g` were rejected by the legacy hardcoded view matcher; update those assertions to verify they now **succeed** and match ordinary SQL queries, and assert `Error::ViewNotIncremental` on genuinely non-incremental queries (`SELECT _row_id FROM t`, `SELECT x FROM t ORDER BY x`)!

---

## Comprehensive Verification Plan

### 1. New Unit Tests
- **`src/exec/spill/run_file.rs`:** `"FDBR"` Format v1 schema descriptor bit-flip -> `Error::SpillCorrupt`; non-zero `header[56..60]` reserved bytes or zeroed `schema_crc32c` (old unchecksummed layout) rejected as `Error::SpillCorrupt`; `BloomKeyExtractor::{FullKey, SortPrefix, JoinPrefix}` + `may_contain_prefix` zero false negatives & effective rejection.
- **`src/exec/spill/spine.rs`:**
  - `insert_delta` multi-level compaction (`L0 -> L1 -> L2 -> L3`) with exact zero-weight cancellation, negative weight preservation (for `EXCEPT`), `total_cmp` floats (`-0.0`, `+0.0`, `NaN`), `NULL` keys, and long `Utf8View`/`BinaryView` values.
  - Tiny `spine_mem_budget_bytes` (e.g., `16 KiB` / `64 KiB`) verifying on-disk `.spine` runs are created, `total_mem_bytes <= mem_budget_bytes`, `compactions > 0`, and all `.spine` files unlink cleanly on `Drop` (`active_file_count() == 0`, `memory_manager.used_bytes() == 0`).
  - `SpineSnapshot` isolation: take snapshot before mutating/compacting spine across 20 steps -> verify snapshot yields exact pre-mutation state while live spine yields post-mutation state.
  - `seek_prefix`, `get_exact_weight`, `first_positive_under_prefix` (`ASC` & `DESC`), and `first_n_expanded` across mixed in-memory + on-disk levels.
- **`src/dbsp/circuit.rs` & `src/dbsp/ops/`:**
  - Unit tests for every operator (`SpineDistinctOp`, `SpineBilinearJoinOp`, `SpineOuterJoinOp`, `SpineSemiJoinOp`, `SpineGroupByOp`, `SpineWindowOp`, `SpineTopKOp`) verifying `prepare_step` leaves state completely unchanged on error and `apply_prepared` produces exact incremental deltas.

### 2. New Integration & Property Test Suite ([`tests/dbsp_circuit_tests.rs`](file:///home/gigid/dev/fdb/tests/dbsp_circuit_tests.rs))
1. **DBSP Fundamental Algebraic Equivalence (`snapshot(t) == circuit(t)` across random/scripted DML):**
   - Run sequences of `INSERT`, `UPDATE`, `DELETE`, multi-table transactions, `ROLLBACK`s, and `ALTER TABLE ADD COLUMN` against base tables, asserting at **every single commit** `t` that `SELECT * FROM mv ORDER BY ...` matches full SQL re-execution of the defining query for:
     - Stateless filter + arithmetic/string/CASE projection (`WHERE`, expressions, `COALESCE`, `CAST`).
     - Multi-way (3-table) `INNER JOIN`, self-join (`t a JOIN t b`), `CROSS JOIN`, and `INNER JOIN` with non-equi `residual` predicates and mixed numeric (`INT32 = INT64 = UINT64 = FLOAT64`) + `Timestamp = VarChar` keys.
     - `LEFT JOIN` (with and without `residual` predicates, NULL keys, 0 → 1 → 2 → 1 → 0 right-side transitions).
     - `EXISTS` (`Semi`), `NOT EXISTS` (`Anti`), `IN (SELECT ...)`, and `NOT IN` (when non-nullable).
     - Set operations: `UNION ALL`, `UNION`, `EXCEPT` (negative weight transitions!), `INTERSECT`.
     - `GROUP BY` with expressions (`COUNT(x + 1)`, `SUM(a * b)`), `HAVING`, all-NULL `SUM` returning `NULL`, ungrouped `SELECT COUNT(*), SUM(x), MIN(x), MAX(x) FROM t` transitioning `empty -> non-empty -> empty`, `COUNT(DISTINCT x)` / `SUM(DISTINCT x)` / `AVG(DISTINCT x)`, retraction-safe `Min`/`Max` across `NULL`s and floats (`-0.0`, `+0.0`, `NaN`), and `SumF64` `NaN`/`Inf` insert+delete retraction!
     - `WINDOW` views (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `SUM`/`AVG`/`MIN`/`MAX` `OVER (PARTITION BY ... ORDER BY ...)`).
     - Bounded `TopK` views (`ORDER BY score DESC LIMIT 5 OFFSET 2`) across top-K entry, eviction, tie updates, and deletions.
     - Shared multi-consumer CTE views (`WITH cte AS (...) SELECT ... FROM cte a JOIN cte b ...`).
     - Cascading materialized views (`mv1` over `t`, `mv2` over `mv1` joined with `t2`; verify `DROP MATERIALIZED VIEW mv1` blocked until `mv2` dropped; verify `DROP TABLE t` blocked until both dropped!).
2. **Pre-Commit Overflow & Error Rejection (Sync Views):**
   - `SUM(INT64) overflow`, `SUM(UINT64) overflow`, division-by-zero in a downstream `Project` after `GroupBy`, and overflow inside a **cascading** `Sync` view (`mv2` over `mv1`) all abort the transaction cleanly BEFORE WAL commit, leaving base tables and every view untouched.
   - Cancelling integer weights within a single transaction (`-i64::MAX + 4`, `-10`, `+30`) succeed cleanly via exact `i256`.
3. **Out-of-Core `ColumnarSpine` Stress Test:**
   - Configure tiny `spine_mem_budget_bytes = 64 KiB` and `memory_limit_bytes = 4 MiB`.
   - Create multi-way join, high-cardinality `GROUP BY` with `MIN`/`MAX`, `WINDOW`, and `TopK` views; ingest and mutate 20,000+ rows across many transactions (including retractions and updates).
   - Assert `view.spine_stats().compactions > 0`, `view.spine_stats().total_disk_bytes > 0`, `db.stats().spine_compactions > 0`, exact match against full SQL recompute, and after `DROP MATERIALIZED VIEW` assert `db.memory_manager().used_bytes() == 0` and `db.spill_manager().active_file_count() == 0`!
4. **Concurrent OLTP Commits + Lock-Free View Queries + OLAP Memory Pressure:**
   - 4 OLTP writer threads committing transactions (under group commit) while 4 reader threads run `SELECT * FROM mv` and heavy spilling OLAP queries (`memory_limit_bytes = 2 MiB`) concurrently: verify zero deadlocks, zero `MemoryLimitExceeded` failures on OLTP commits, and exact final equivalence once writers join!
5. **`ViewRefreshMode::Async` Lag, Coalescing, Barriers & `CdcConfig::enabled = false`:**
   - With default `DbConfig::default()` (`cdc.enabled == false`), create `CREATE MATERIALIZED VIEW mv_async REFRESH ASYNC AS ...` (including an async view over a multi-way join and over another view!).
   - Commit bursts of transactions (including transactions touching unrelated tables and empty commits), call `db.wait_for_view_commit_ts("mv_async", target_ts, Some(Duration::from_secs(5)))`, assert `Ok(true)`, `db.view_applied_commit_ts("mv_async")? >= target_ts`, and exact match with full SQL!
   - Verify `Database::vacuum` reclaims dead base-table slots even if an async view lags behind; verify dropping an async view stops its worker promptly and unpins `CdcLog` watermarks; verify an overflow inside an async view records `last_error()` and causes `wait_for_view_commit_ts` to return `Err(...)` promptly instead of hanging.
6. **Live View Output Z-Set Streaming (`open_view_cdc_reader` & `open_view_cdc_reader_with_snapshot`):**
   - Subscribe to both `Sync` and `Async` views via `open_view_cdc_reader` and `open_view_cdc_reader_with_snapshot`; accumulate initial snapshot + streamed `CdcEntry::ViewZSetDelta` batches across inserts, updates, deletes, and rollbacks; assert accumulated Z-set equals live `SELECT * FROM mv` at every step!
   - Verify `next_batch_blocking` wakes on commit and returns `Ok(None)` cleanly when view is dropped or `Database` closes; verify slow subscriber eviction returns `Error::CdcSlotExpired` without OOMing.
7. **`EXPLAIN DBSP` & `Error::ViewNotIncremental` Matrix:**
   - Verify `EXPLAIN DBSP SELECT ...` and `EXPLAIN DBSP CREATE MATERIALIZED VIEW v REFRESH ASYNC AS ...` output `Stateless` vs `ColumnarSpine` annotations, `Sync` vs `Async`, and shared `refs=N`.
   - Verify `Error::ViewNotIncremental` for: `SELECT _row_id FROM t`, `SELECT x FROM t WHERE _row_id > 5`, `SELECT x FROM t ORDER BY x` (unbounded), `SELECT x FROM t OFFSET 5` (no `LIMIT`), `SELECT x FROM t WHERE x > $1` (params), `Sync` view referencing `Async` view, and unsupported `RANGE` numeric window frames.

---

## Verification Commands

```bash
cargo fmt --all -- --check
cargo clippy --locked --all-targets
cargo test --locked --all-targets
cargo test --locked --release --test dbsp_circuit_tests
cargo test --locked --release --test concurrency_tests
cargo test --locked --release --test group_commit_tests
cargo test --locked --test docs_tests
```
