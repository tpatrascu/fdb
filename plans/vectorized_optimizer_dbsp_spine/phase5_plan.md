# Phase 5 Implementation Plan: `ColumnarSpine` & Composable Out-of-Core DBSP Circuits

Implements **Phase 5** of [`specs/vectorized_optimizer_dbsp_spine_spec.md`](file:///home/gigid/dev/fdb/specs/vectorized_optimizer_dbsp_spine_spec.md) (§2, §7.2, §8.2–§8.4, §9.4, §10.1–§10.3, §11, §12).

Phase 5 introduces the out-of-core size-tiered LSM-spine (`ColumnarSpine` in `src/exec/spill/spine.rs`) and replaces `fdb`'s legacy hardcoded in-memory views (`DistinctView`, `GroupByView`, `JoinView`) with a general, composable **DBSP circuit DAG** (`DbspCircuit` in `src/dbsp/circuit.rs`) lowered mechanically from the optimized `PlanGraph`. Every stateful DBSP operator (`Distinct`, `Inner`/`Cross`/`Left`/`Semi`/`Anti` `Join`, `Aggregate` including `DISTINCT` and retraction-safe `Min`/`Max`, `Window`, and bounded `TopK`) stores its state in `ColumnarSpine`s that spill to checksummed `"FDBR"` `.spine` files under `ExecutionConfig::spine_mem_budget_bytes`. Views support both `ViewRefreshMode::Sync` (default, read-your-writes consistent on commit) and `ViewRefreshMode::Async` (optional background worker tailing `CdcReader` with causal barriers), lock-free streaming reads via `SpineScanSource`, live view output Z-set subscriptions via `open_view_cdc_reader`, and `EXPLAIN DBSP`.

Phase 5 updates `"FDBR"` Format v1 in place for OLAP spills, standalone `.run` files, and `.spine` files. The updated reader requires a checksummed run descriptor and rejects files written with the previous layout. Catalog persistence (`CatalogData::views`), atomic `views/v_<id>/manifest.current` checkpoints, and log-based recovery on `Database::open` remain in **Phase 6**, which can reuse the updated v1 layout through `SpineBacking` and `flush_all_to_disk`.

This plan uses `6db9252` as its implementation baseline, including the bounded spill readers, Z-set merge, and window replay from the Phase 4B remediation. [Phase 4B remediation report](../../review/31d4676/REMEDIATION_REPORT.md)

---

## Goal Description

1. **Checksummed `"FDBR"` Format v1 and bounded prefix merge (`src/exec/spill/`):**
   - Update Format v1 for every `.run` and `.spine` writer. Store the descriptor checksum in header bytes `[52..56]` and require `RUN_FLAG_HAS_DESCRIPTOR_CRC` on every read so previous layouts are rejected deterministically.
   - Add a persisted prefix Bloom policy, bounded retention of open `.spine` descriptors, and `finish_with_sync` for Phase 6. Extend the database-scoped `SpillManager` to create and sweep `s_<spine_id>_<run_id>.spine` files alongside `q_*.run`.
   - Extend the existing accounted merge with prefix bounds and an explicit full-row-key path for spine consolidation. Preserve the existing generic merge's bounded replay and checked weight order.
2. **Size-Tiered Out-of-Core `ColumnarSpine` (`src/exec/spill/spine.rs`, §8.4):**
   - Use immutable memory runs at L0/L1 and disk runs at L2 and above. Encode `full_key = prefix_key || full_row_tiebreaker` to consolidate a hot prefix with bounded memory. Share an immutable run list for constant-time `SpineSnapshot` clones and charge live run memory to `MemoryManager`.
   - Wire global `spine_compactions` telemetry into `DatabaseStats` and `ExecutionStats`.
3. **Composable `PlanGraph → DbspCircuit` Engine (`src/dbsp/circuit.rs`, `src/dbsp/ops/`, §10.1):**
   - Mechanically lower any valid optimized `PlanGraph` into a topological DAG of vectorized `ExecBatch` (`weights = Some`) operators sharing `VecExpr` verbatim with OLAP pipelines: `Scan` (with `pushed_filters` and schema-evolution projection), `ViewScan` (cascading views), `Values`, `Empty`, `Filter`, `Project`, `UnionAll`, `Negate`, `SpineDistinctOp`, `SpineBilinearJoinOp` (`Inner`/`Cross`), `SpineOuterJoinOp` (`Left`), `SpineSemiJoinOp` (`Semi`/`Anti`), `SpineGroupByOp` (exact integer and retractable binary64 subtotals for `SUM` and `AVG`, counts, `DISTINCT` aggregates, and `ASC`/`DESC`-spine `Min`/`Max`), `SpineWindowOp` with bounded partition replay, `SpineTopKOp`, and multi-consumer CTE fan-out (`ref_count > 1`).
   - Add `Error::ViewNotIncremental(String)` and reject `BatchOnly` constructs (`_row_id`, unbounded `ORDER BY` without `LIMIT`, `OFFSET` without `LIMIT`, query parameters, `Join(Single/Mark)`, unsupported `RANGE` numeric bounds, `Sync` view over `Async` view).
4. **Unified `MaterializedView`, Sync + Async Modes & View CDC Streaming (`src/dbsp/view.rs`, `src/cdc/`, `src/db.rs`, §9.4, §10.2–§10.3):**
   - Completely delete legacy `DistinctView`, `GroupByView`, `JoinView`, `RegisteredView`, and `Database::register_*_view*` (no backward-compat wrappers), replacing them with unified `MaterializedView`, `Database::create_materialized_view`, and updated `ViewRegistry`.
   - Prepare synchronous view updates before WAL durability using the optimistic group-commit path where it can stage the complete update, or exact `prepare_step` under `view_fallback_lock`. Stage 3 publishes pre-admitted state and output without further memory admission or spill I/O.
   - Implement `ViewRefreshMode::Async` backed by a synchronous per-view background thread tailing `CdcReader` (pinning `CdcLog::view_watermarks` so `cdc.should_record()` activates automatically even when `CdcConfig::enabled == false`), plus `Database::view_applied_commit_ts` and `Database::wait_for_view_commit_ts`.
   - Implement `Database::open_view_cdc_reader` and `open_view_cdc_reader_with_snapshot`, extending `CdcReader` and adding `CdcEntry::ViewZSetDelta` for live view Z-set subscriptions with bounded per-subscriber queues.
5. **SQL Frontend, `SpineScanSource` & `EXPLAIN DBSP` (`src/sql/`, `src/exec/pipeline/scan.rs`):**
   - Support `CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> [REFRESH SYNC | ASYNC] AS <query>` and `EXPLAIN DBSP <sql>` (`ExplainMode::Dbsp`).
   - Replace row-materializing `ViewScanSource` with lock-free streaming `SpineScanSource` over `SpineSnapshot` + `MergeCursor`.
   - Update `tests/docs_tests.rs` `FORBIDDEN_IDENTIFIERS`, docs, benchmarks, and tests.

---

## Architecture & Key Invariants

### 1. Updated `"FDBR"` Format v1 & Prefix-Keyed Spine Invariant
HEAD requires `[52..60]` to be zero and leaves the schema and sort descriptor outside CRC coverage. Phase 5 retains `RUN_VERSION = 1` and changes the layout for all run writers. The compatibility break also covers standalone files from `RunFileWriter::create_file`, which can outlive database-open spill cleanup. Recreate those files with the updated writer before using them on Phase 5. The block, sparse index, Bloom bitset, and footer encodings are carried forward. [Current storage format](../../docs/STORAGE_FORMAT.md) · [Standalone run regression](../../src/exec/spill/run_file.rs#L2471)

```text
File Header (64 bytes, updated Format v1):
  [0..4]   magic: "FDBR"
  [4..8]   version: u32 (= 1)
  [8..12]  flags: u32 (SORTED | HAS_WEIGHTS | HAS_BLOOM | HAS_DESCRIPTOR_CRC)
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

`RunFileReader::open_file` requires `version == RUN_VERSION`, the mandatory checksum flag, and zero reserved bytes at `[56..60]`. Bound the descriptor by the existing section checks and verify `crc32c(&schema_bytes) == schema_crc32c` before decoding. The descriptor includes the schema, sort order, and tagged Bloom key policy with the metadata needed to reproduce the indexed prefix after reopen. Return `Error::SpillCorrupt` for a missing flag, an unknown version, invalid descriptor fields, or a checksum mismatch. The flag distinguishes a previous-layout file from an updated file whose valid CRC32C happens to be zero. A pre-Phase 5 reader rejects the new flag. Phase 6 checkpoint opens use this same layout.

**Prefix + Full-Row Tiebreaker Key Design:**
Every entry stored in a `ColumnarSpine` uses a canonical, strictly injective key:
$$\text{full\_key} = \text{prefix\_key} \;\|\; \text{full\_row\_tiebreaker}$$
(When `key_spec == FullRow`, `full_key == prefix_key` with no duplication.)
- Encoded columns and canonical join components are self-delimiting. Use the existing encoders and their NULL and sort-direction rules. [Index keys](../../src/index/key.rs) · [Canonical join keys](../../src/exec/pipeline/join.rs)
  1. A row matches `P` when `full_key.starts_with(P)`. Use `[P, prefix_successor(P))` for an indexed seek, with an unbounded upper end for empty or all-`0xFF` prefixes. This covers the reserved NULL join sentinel as well as encoded column prefixes.
  2. Equal `(prefix, row)` tuples have byte-identical `full_key`s and are adjacent across all runs. The full-row-key merge needs one weight accumulator and one representative per key, plus the charged run heads and output batch. This avoids collecting every payload under a hot join prefix.
  3. `BlockedBloomFilter` indexes the slice selected by `BloomKeyExtractor` (`FullKey`, `SortPrefix`, or `JoinPrefix`). Consult the Bloom filter for a prefix only when the probe matches the indexed prefix layout. For an exact full-key lookup on a prefix-indexed run, extract the indexed prefix first. Fences still apply to the full key and to other prefix lengths.

### 2. `ColumnarSpine` Size-Tiered LSM Levels & Stage-3 Memory Safety
- **Levels:**
  - `L0`: recent immutable in-memory sorted runs (`Arc<MemSpineRun>`). Compacted into `L1` (in RAM) when `levels[0].len() >= LEVEL_FANOUT` (`4`).
  - `L1`: larger in-memory sorted runs. Flushed (along with `L0`) via the full-row-key merge into a sorted, weighted, Bloom-indexed `.spine` run at `L2` whenever:
    - `levels[1].len() >= LEVEL_FANOUT`, OR
    - `total_mem_bytes + incoming_bytes > spine_mem_budget_bytes`, OR
    - global `MemoryManager` reports `MemoryPressure::ShouldSpill` or `Error::MemoryLimitExceeded`.
  - `L2..Lk`: exponentially growing immutable on-disk `.spine` runs; level `i >= 2` merges into `i + 1` when `levels[i].len() >= LEVEL_FANOUT`, dropping old `Arc<RunFileReader>`s so unreferenced ephemeral `.spine` files unlink automatically once active `SpineSnapshot` readers finish.
  - **Oversized insert:** Admit sorting and consolidation workspace in bounded chunks. Spill sorted chunks and merge them into L2 when an incoming delta exceeds `spine_mem_budget_bytes`. An indivisible row or required workspace that exceeds available capacity can fail during preparation.
- **HTAP Isolation (Stage-3 Commit Safety):**
  - OLAP and DBSP share the existing `MemoryManager` hard cap. Before WAL submission, reserve the live and temporary bytes required by view preparation, including decoded block buffers, merge heads and output, codec workspace, indexes and Bloom filters, and publication metadata. Charge replacement runs alongside the live runs they replace. Existing snapshots and pending commits can hold charges until their owners release them.
  - Prepare and seal required spill or compaction runs before WAL submission. The prepared step owns the replacement state, output delta, and publication capacity. Build against immutable live state or an admitted overlay. Admission failure or spill I/O errors such as `ENOSPC` surface before WAL submission, with staged resources released if preparation or WAL fails.
  - Stage 3 publishes the already-admitted state and commit metadata. Publication performs no fallible allocation, block read, spill write, or compaction. Retire file owners that may unlink runs after leaving the publication lock. An OLAP query acquiring the remaining budget after admission cannot prevent publication. [Managed merge reads](../../src/exec/spill/merge.rs#L143) · [Global reservation cap](../../src/exec/spill/memory.rs#L161)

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
| `Join(Inner \| Cross)` | `SpineBilinearJoinOp` | 2 (`JoinPrefix` / `FullRow`) | Compute `ΔA ⋈ I(B)_{t-1}` and `(I(A)_{t-1} + ΔA) ⋈ ΔB` over snapshots and overlays. Apply the `VecExpr` residual and consolidate output before staging state changes. Use canonical `SqlNumber` and `Timestamp`/`VarChar` normalization. Skip NULLs unless `null_safe`. |
| `Join(Left)` | `SpineOuterJoinOp` | 2 (+ optional match-count) | Exact inner bilinear delta + NULL-padded `(l, NULLs)` transitions per affected left row (`old_matches == 0` ↔ `new_matches > 0`), with $O(1)$-key fast path when `residual` is empty and exact per-left-row match recomputation when `residual` is non-empty. Retains NULL-key left rows under sentinel `0xFF` so they always emit NULL-padded. |
| `Join(Semi \| Anti)` | `SpineSemiJoinOp` | 2 (+ optional match-count) | Same match-count transition engine as `Left`, emitting `l` on `0 ↔ >0` (`Semi`) or `>0 ↔ 0` (`Anti`). Powers `EXISTS`, `NOT EXISTS`, `IN (SELECT ...)`, `INTERSECT`. |
| `Aggregate` | `SpineGroupByOp` | 1 state spine + optional `Min`/`Max` (`ASC`/`DESC`) + optional `DISTINCT` spines | Store each group state as `(-1, old_state) + (+1, new_state)`. Use exact integer and finite binary64 subtotals with separate retractable `NaN` and infinity counts. Round and finalize with SQL semantics. Ungrouped aggregates start with `(0, NULL, ...)`. `Min`/`Max` seek the first positive row in `(group_key ASC, val ASC/DESC)` order. |
| `Window` | `SpineWindowOp` | 1 (`(PARTITION BY, ORDER BY)`) | For each touched partition, replay the old snapshot and the new overlay in sorted, bounded batches through the shared window evaluator. Consolidate `new - old` with spill when needed and stage the input change for publication. |
| `TopK` | `SpineTopKOp` | 1 (`ORDER BY`) | Requires `limit.is_some()`. Streams the positive-weight range `[offset, offset + limit)` from the old snapshot and new overlay, then consolidates `new - old`. |
| Shared `NodeId` (`ref_count > 1`) | Fan-out | None | Evaluates the producer once per step. Consumers clone admitted batches or independently replay a shared spill-backed delta. |
| Circuit root | `output_spine` | 1 (`FullRow`) | Stores the final `output_cols` projection. `SpineScanSource` clones the published snapshot in constant time and scans it independently. |

### 4. Two-Tier Commit Pipeline & Acyclic Lock Hierarchy
Both synchronous paths must complete fallible preparation before WAL submission. Keep per-view locks out of WAL `fdatasync`. Tier 2 may retain the database-level fallback serialization guard until publication.

- **Tier 1 (Optimistic Group Commit Fast Path):**
  - Start with non-cascading linear circuits (`Scan -> Filter/Project/UnionAll/Negate`). Pre-evaluate `VecExpr`s and stage an independently appendable, consolidated output run. Reserve space for its run slot, snapshot publication, and output delivery. Account for committed and pending weights in commit order. Use Tier 2 when the run would trigger compaction, publication resources are unavailable, or a reservation cannot prove the weight bounds.
  - Keep single-stage `Distinct`, `GroupBy`, and `InnerJoin` on Tier 2 until an optimistic path can prepare the complete state-dependent update against its ordered predecessors. `HeadroomReservation` and `JoinMassReservation` can prove arithmetic bounds for that path. Eligibility also requires fully staged probes, output, storage, and publication resources.
- **Tier 2 (Exact Non-Mutating Dry-Run Fallback):**
  - Used for deeply composed circuits (`Join -> GroupBy -> Project`, `Window`, `TopK`, `Left`/`Semi`/`Anti` joins, cascading `Sync -> Sync` views), when `group_commit.enabled == false`, or when Tier 1 returns `NeedsExactFallback`.
  - Acquire `db.view_fallback_lock`, drain in-flight Tier-1 reservations on affected views, and prepare each circuit in topological view order. Read the upstream prepared deltas for cascading views. Prepare replacement runs and publication resources without mutating live spines. SQL, admission, or I/O errors abort before Stage 1. On success, Stage 3 installs the prepared steps and publishes their snapshots under `commit_publish_state` in commit order.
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
- **OLAP view queries (`SELECT ... FROM mv`)** acquire `ViewRegistry::inner.read()` to clone `Arc<MaterializedView>` and `output_snapshot.read()` to clone `SpineSnapshot`. Release both locks before scanning.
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

### Component 1: Error Variant, Updated `"FDBR"` Format v1, Spill/Memory & Prefix Merge

#### [MODIFY] [error.rs](file:///home/gigid/dev/fdb/src/error.rs)
- Add `Error::ViewNotIncremental(String)` with `Display` formatting `"materialized view query is not incrementalizable: {msg}"`.

#### [MODIFY] [memory.rs](file:///home/gigid/dev/fdb/src/exec/spill/memory.rs)
- Use `try_grow` for fallible preparation and the existing reservation transfer operations for prepared state. Carry charges with Arrow buffers, indexes, and files until their last owner drops. Use bounded merge and writer workspace within the hard cap. At publication, transfer admitted ownership or install immutable handles using slots reserved before WAL submission.

#### [MODIFY] [manager.rs](file:///home/gigid/dev/fdb/src/exec/spill/manager.rs)
- Add `pub fn create_spine_file(&self, spine_id: u64, run_id: u64) -> Result<(Arc<SpillFile>, File)>` and `alloc_spine_id(&self) -> u64`. Use the existing database-scoped namespace, exclusive creation, Unix `0600` permissions, and RAII `SpillFile` ownership for `s_<spine_id>_<run_id>.spine`.
- Extend `is_spill_file_name` to recognize `s_<spine_id>_<run_id>.spine` alongside `q_<query_id>_<seq>.run`. Sweep orphan files under the existing namespace lock. Keep Phase 6 checkpoint directories outside this sweep.

#### [MODIFY] [run_file.rs](file:///home/gigid/dev/fdb/src/exec/spill/run_file.rs)
- Keep `RUN_VERSION: u32 = 1`. Set `RUN_FLAG_HAS_DESCRIPTOR_CRC` on every writer, including managed OLAP, private aggregate, standalone, and spine runs. Reserve bit 3 for this flag. Document that all readers require the updated Format v1 layout.
- Add `BloomKeyExtractor` enum:
  ```rust
  #[derive(Debug, Clone, PartialEq, Eq)]
  pub enum BloomKeyExtractor {
      FullKey,
      SortPrefix(Vec<(DataType, SortKeyDir)>),
      JoinPrefix(Vec<DataType>),
  }
  ```
  Scan self-delimiting leading key components in $O(\text{prefix\_len})$ without allocating. Recognize the reserved NULL join sentinel. Reject malformed encoded keys before inserting them into the Bloom filter.
- Add the Bloom policy to run creation (default `FullKey`). Keep managed OLAP readers on the identity-checked reopen path. Allow spine readers to retain a descriptor when a bounded descriptor budget admits it, and use the same reopen path when the budget is exhausted. Reads use positional I/O in either case.
- Encode the Bloom policy in the descriptor and store `crc32c(&schema_desc)` in `header[52..56]`. Validate the mandatory flag and verify the checksum before descriptor decoding. Preserve the existing section bounds, managed read reservations, and lifetime checks.
- Add `RunFileWriter::create_spine(spill_mgr, spine_id, run_id, schema, options, reservation) -> Result<Self>` and `RunFileWriter::finish_with_sync(self, stats, sync_data: bool) -> Result<Arc<RunFileReader>>`. When requested, call `file.sync_data()?` after finalizing blocks, index, Bloom filter, footer, and header.
- Insert each extracted prefix into the Bloom filter, skipping consecutive identical prefixes. `may_contain_prefix` checks the run fences and consults the persisted Bloom policy only for a matching probe layout. `may_contain_key` derives the indexed prefix from a full key when the run uses a prefix filter.

#### [MODIFY] [merge.rs](file:///home/gigid/dev/fdb/src/exec/spill/merge.rs)
- Reuse the generic `ZSetConsolidate` hash grouping, reservation-backed batch ownership, and replay for equal keys with distinct payloads. Preserve first-seen output order and incremental checked `i64` addition for existing callers. [Bounded generic merge](../../src/exec/spill/merge.rs#L740)
- Add a spine-only full-row-key merge path selected by the key contract, where equal encoded keys guarantee identical payloads. Accumulate with checked `i128` and discard zeros. Check `i64` at the final logical batch boundary. Intermediate merges, including compaction over a subset of runs, can emit multiple signed `i64` pieces for a key so they preserve cancellation with the remaining runs. Continue charging decoded run heads, representative rows, and returned batches.
- Apply the prefix upper bound while choosing heap heads and refilling runs. Seek to `prefix`, use `prefix_successor(prefix)` when present, and stop before decoding a block whose minimum key reaches that bound. Preserve cancellation and zero-weight filtering. A block overlapping the bound may still require decoding.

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
  - `SpineSnapshot` (`Clone`, `Send + Sync`): `{ schema: SchemaRef, runs: Arc<[SpineRun]>, memory: Arc<MemoryManager>, target_batch_size: usize }`. Clone the shared run list in constant time and scan without holding a view lock.
    - `scan_all(&self, cancelled: &AtomicBool) -> Result<SpineScanIter>` streams consolidated non-zero batches through the full-row-key merge.
    - `seek_prefix_iter(&self, prefix: &[u8], cancelled: &AtomicBool) -> Result<SpineScanIter>` filters runs with fences and Bloom policy, binary searches a single memory run when possible, and otherwise starts a prefix-bounded merge over matching runs.
    - `get_exact_weight(&self, full_key: &[u8]) -> Result<i128>` uses `may_contain_key`, then binary searches a memory run or seeks to candidate disk blocks. Sum with checked `i128` across every occurrence, including weight pieces spanning block boundaries.
    - `first_positive_under_prefix(&self, prefix: &[u8]) -> Result<Option<(RecordBatch, usize)>>`: specialized $O(\log B)$ fast helper for `Min`/`Max` spines returning the very first consolidated row with `weight > 0` under `prefix`!
    - Stream a bounded range of positive-weight rows from a snapshot for `SpineTopKOp`, counting multiplicities toward offset and limit.
  - `SpineStats`: `{ total_mem_bytes: usize, total_disk_bytes: u64, mem_runs: usize, disk_runs: usize, compactions: u64 }`.
  - `ColumnarSpine`:
    - Fields: `schema`, `key_spec`, `levels: Vec<Vec<SpineRun>>`, `mem_budget_bytes`, `total_mem_bytes`, `memory: Arc<MemoryManager>`, `backing: SpineBacking`, `target_batch_size: usize`, `compactions: u64`, `global_compactions: Option<Arc<AtomicU64>>`.
    - `prepare_delta` encodes keys per `key_spec` and delegates to `prepare_keyed_delta`. Both accept bounded batches, producing an owned prepared spine update without mutating live levels.
    - `prepare_keyed_delta` removes zero weights, compacts sparse views, and sorts admitted chunks by `full_key`. Consolidate with checked `i128`, retaining signed weight pieces across intermediate merges when needed. Validate final logical weights for touched keys before publication whenever the operator exposes `i64` weights.
    - Charge input buffers, encoded keys, and metadata before allocation. Stage L0 or L1 runs when admitted. Under spine budget or global pressure, stage bounded L0/L1 flushing to L2 and required higher-level compactions. Seal the replacement runs and reserve their publication slots before returning the prepared update.
    - `apply_prepared` installs admitted runs or swaps prebuilt levels, updates the shared run snapshot and compaction counters, and hands retired resources back for cleanup outside the publication lock. An `insert_delta` convenience path can prepare and install immediately for callers outside the durable commit path.
    - `snapshot(&self) -> SpineSnapshot` clones the current shared run list.
    - `flush_all_to_disk(&mut self, sync_data: bool) -> Result<Vec<Arc<RunFileReader>>>` (Phase 6 checkpoint hook).
    - `stats(&self) -> SpineStats`.

#### [MODIFY] [mod.rs](file:///home/gigid/dev/fdb/src/exec/spill/mod.rs) & [mod.rs](file:///home/gigid/dev/fdb/src/exec/mod.rs)
- Declare `pub mod spine;` and re-export `ColumnarSpine`, `SpineBacking`, `SpineKeySpec`, `SpineRun`, `SpineScanIter`, `SpineSnapshot`, `SpineStats`, `BloomKeyExtractor`.

---

### Component 3: Shared Pipeline Helpers & Lock-Free `SpineScanSource`

#### [MODIFY] [join.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/join.rs)
- Make `pub(crate) fn encode_join_key_value(val: &Value, null_safe: bool, out: &mut Vec<u8>) -> bool` accessible so `src/dbsp/ops/join.rs` shares the exact canonical numeric/null-safe join-key encoding verbatim with OLAP `HashJoin`.

#### [MODIFY] [window.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/window.rs)
- Extract a shared evaluator for sorted partition input and bounded batch output. Reuse the RAM peer and column evaluation for admitted small partitions, and the `WindowPartition` spool and `SpilledWindowRows` replay for oversized partitions. Put memory admission, cancellation, peer grouping, frame evaluation, and offset handling on the shared paths. When required frame state exceeds the available budget, propagate the same execution error during view preparation. [Existing spill replay](../../src/exec/pipeline/window.rs#L284)

#### [MODIFY] [scan.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/scan.rs), [plan.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/plan.rs), [mod.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/mod.rs), [batch.rs](file:///home/gigid/dev/fdb/src/exec/batch.rs)
- Replace `ViewScanSource` / `ViewScanLocal` with **`SpineScanSource`** / **`SpineScanLocal`**:
  - On first `next_batch`, validates view `registration_id` via `prepared_view(db, &self.view_name, self.registration_id)?`, clones an immutable `SpineSnapshot`, and constructs a full-row-key merge bounded by `ctx.reserve_memory("spine_scan_cursor")`. Release the snapshot lock before scanning.
  - Streams batches lazily:
    - Fast path when all weights in the batch equal `1`: drops `weights` with zero row copying.
    - General path skips non-positive weights and expands positive weights with `arrow_select::take::take_record_batch`. Keep a cursor and remaining multiplicity across calls and admit one bounded output chunk at a time.
    - Aligns column schema to `self.output_schema` (`F-003` exact schema match), applies optional pushed `VecExpr` filter, compacts sparse views, and updates `ctx.stats.add_rows_scanned`.
  - Update `SourceDesc::ViewScan` in `plan.rs` to construct `SpineScanSource` (keep `EXPLAIN` output `MaterializedViewScan [view=...]` or `SpineScan [view=...]` consistent with existing explain tests — verify `tests/sql_optimizer_tests.rs` and `tests/vectorized_exec_tests.rs` for any string assertions on `MaterializedViewScan`!).
  - Update doc comment in `src/exec/batch.rs:782` to remove the stale `ViewScanSource` mention.

---

### Component 4: Composable DBSP Circuit Operators & Lowering (`src/dbsp/`)

#### [NEW] [mod.rs](file:///home/gigid/dev/fdb/src/dbsp/ops/mod.rs)
- Common helpers shared across spine-backed DBSP operators:
  - Consolidate delta batches by full-row key with checked `i128` accumulation and `i64` output weights. Use admitted in-memory batches for small deltas and immutable spill-backed deltas for larger ones. The circuit, cascading views, and root publication consume or replay these deltas in bounded batches.
  - `encode_batch_full_keys(batch) -> Result<EncodedKeys>`.
  - Expand positive weights on demand for windows, view scans, and TopK, carrying the remaining multiplicity across bounded batches. TopK can skip multiplicities that fall entirely before its offset.
  - `SpineFactory`: closure/struct holding `memory: Arc<MemoryManager>`, `backing: SpineBacking`, `mem_budget_bytes: usize`, `target_batch_size: usize`, `global_compactions: Option<Arc<AtomicU64>>` so every operator creates `ColumnarSpine`s cleanly with unique `spine_id`s.

Each stateful operator prepares its input spine replacements and output delta together. Its publication method consumes the prepared update without performing probes, encoding keys, inserting batches, or compacting live levels.

#### [NEW] [distinct.rs](file:///home/gigid/dev/fdb/src/dbsp/ops/distinct.rs)
- `SpineDistinctOp`:
  - Owns 1 `ColumnarSpine` (`SpineKeySpec::FullRow`).
  - `prepare_step(&self, delta: &ExecBatch) -> Result<PreparedDistinctStep>`:
    - Consolidates `delta` by full row.
    - Queries `old_w = self.spine.snapshot().get_exact_weight(key)?` for each distinct row in `delta`.
    - Computes `new_w = old_w + dw` (verifying `i64` fit if `new_w != 0`).
    - Builds emitted `out_delta` (`+1` when `old_w <= 0 && new_w > 0`, `-1` when `old_w > 0 && new_w <= 0`).
  - Return the staged input spine update and the prepared output delta.

#### [NEW] [join.rs](file:///home/gigid/dev/fdb/src/dbsp/ops/join.rs)
- Shared key encoder `encode_join_side_keys(batch, key_exprs, null_safe, key_casts, keep_null_sentinel) -> Result<(ExecBatch, EncodedKeys, Vec<Vec<u8>>)>`:
  - Evaluates `VecExpr` equi-keys, applies `Timestamp`/`VarChar` cast when needed, encodes canonical keys via `encode_join_key_value` (shared from `exec/pipeline/join.rs`), appends `encode_row_key_columns` tiebreaker, and skips NULL non-null-safe rows (unless `keep_null_sentinel == true` for `Left`/`Anti` left side, where sentinel prefix `0xFF` keeps them addressable and non-matching!).
- `SpineBilinearJoinOp` (`JoinKind::Inner` and `JoinKind::Cross`):
  - Owns `left_spine: ColumnarSpine` and `right_spine: ColumnarSpine` (`SpineKeySpec::External` with `BloomKeyExtractor::JoinPrefix`, or `FullRow` for `Cross`).
  - `prepare_step(&self, d_left, d_right)`:
    - Computes exact bilinear output using `left_snap` and `right_snap` without mutating spines:
      1. For each distinct join key `k` in `d_left`, stream `right_snap.seek_prefix_iter(k)` to form `(d_left_k ⋈ right_k)` batches. Multiply and accumulate in checked `i128` across all three bilinear terms.
      2. For each distinct join key `k` in `d_right`, stream `left_snap.seek_prefix_iter(k)` for `(left_k ⋈ d_right_k)` and join the two input deltas for `(d_left_k ⋈ d_right_k)` using bounded batches.
      3. Evaluates optional `residual: Vec<VecExpr>` on joined pairs, consolidates output rows (cancelling opposing weights, validating final `i64` output weight).
  - Return the staged left and right spine updates and the prepared output delta. `delta_weight_mass` can supply arithmetic bounds for an optimistic path once it can stage the complete update.
- `SpineOuterJoinOp` (`JoinKind::Left`) & `SpineSemiJoinOp` (`JoinKind::Semi` / `JoinKind::Anti`):
  - Own `left_spine: ColumnarSpine` (retaining NULL-key left rows under sentinel `0xFF`) and `right_spine: ColumnarSpine`.
  - `prepare_step(&self, d_left, d_right)`:
    - Computes inner bilinear matches (for `Left`) AND exact per-left-row match-count transitions across all keys touched by `d_left` or `d_right`:
      - Fast path when `residual.is_empty()`: right-side match count depends only on key `k` (`old_rc`, `new_rc`). Stream `left_snap.seek_prefix_iter(k)` when `d_right` changes `k`'s match count across `0 ↔ >0`.
      - General path when `!residual.is_empty()`: evaluates `residual` over `(left_rows_for_k, old_right_rows_for_k)` and `(new_left_rows_for_k, new_right_rows_for_k)` to compute exact `old_matches(l)` and `new_matches(l)` per affected left row `l`.
    - Emits exact `(l, NULLs)` retractions/insertions for `Left`, or exact `l` retractions/insertions for `Semi`/`Anti`, consolidating output delta before returning.
  - Return both staged spine updates and the prepared output delta.

#### [MODIFY] [exact_float_sum.rs](../../src/exec/pipeline/agg/exact_float_sum.rs)
- Share finite binary64 decomposition and round-to-nearest-even finalization with DBSP. Retain the OLAP subtotal's existing non-finite handling and spill encoding. Its special flags latch `NaN` and infinities and can discard subsequent finite terms. The retractable view accumulator tracks all finite contributions independently and uses checked counters for non-finite values. [SQL aggregate semantics](../../docs/SQL.md#65-aggregate-functions)

#### [NEW] [agg.rs](file:///home/gigid/dev/fdb/src/dbsp/ops/agg.rs)
- `SpineGroupByOp`:
  - Supports `CountStar`, `Count`, `Sum` (`Int32`/`Int64` -> `Int64`, `UInt64` -> `UInt64`, `Float32`/`Float64` -> `Float64`), `Avg` (-> `Float64`), `Min`, `Max`, BOTH with `distinct == false` and `distinct == true`, and BOTH grouped (`!group_by.is_empty()`) and ungrouped (`group_by.is_empty()`).
  - **Backing `ColumnarSpine`s:**
    1. `state_spine: ColumnarSpine`: keyed by `group_key` (`SortPrefix` without tiebreaker needed on lookup, plus full state row as payload):
       - Stores `[group_cols..., total_weight_i128_bytes(VarBytes), agg_state_cols...]` where:
         - `Count`/`CountNonNull`: `count_i128` (`VarBytes` 16B)
         - `SumI64`/`SumU64`: `sum_i256` (`VarBytes` 32B) + `non_null_i128` (`VarBytes` 16B)
         - `SumF64`: exact signed binary64 subtotal in units of `2^-1074`, plus `non_null_i128`, `nan_i128`, `pos_inf_i128`, and `neg_inf_i128`.
         - `Avg`: `int_sum_i256`, the same exact finite binary64 subtotal, and the same counts.
         - `Min`/`Max`: value read from dedicated sorted `extremum_spines[i]`
       - State updates emit `(-1, old_state_row) + (+1, new_state_row)` into `state_spine` so LSM compaction eliminates obsolete states automatically.
    2. `extremum_spines: Vec<Option<ColumnarSpine>>`: for each `Min` agg, a `ColumnarSpine` keyed by `(group_key ASC, arg_val ASC NULLS LAST)`; for each `Max` agg, keyed by `(group_key ASC, arg_val DESC NULLS LAST)`. Finding the new `MIN`/`MAX` after retraction calls `first_positive_under_prefix(group_key)` ($O(\log B)$, 1 row!).
    3. `distinct_spines: Vec<Option<ColumnarSpine>>`: for each `distinct == true` non-`Min`/`Max` agg, a `ColumnarSpine` keyed by `(group_key, arg_val)` tracking per-(group, value) multiplicity and feeding `+1`/`-1` transitions into the group's accumulator only on `0 ↔ >0` crossings!
  - **Floating-point updates and finalization:** Apply signed multiplicities to the exact finite subtotal before rounding. Derive and check the accumulator width against the supported absolute weight mass. Encode the subtotal canonically in the group state row so equal states consolidate across spill and compaction. Apply the same input coercion and `DISTINCT` identity as OLAP. Finalize with canonical NaN for any NaN or both signs of infinity, the surviving infinity otherwise, and ties-to-even rounding for finite totals. An exact finite zero becomes positive zero. For `AVG`, round the floating subtotal, add the integer subtotal converted to `Float64`, then divide by the count converted to `Float64`, preserving the canonical NaN result.
  - **Empty-table ungrouped semantics (`group_by.is_empty()`):**
    - `initialize_empty_state()` emits the single initial SQL row `(0 for Count/CountStar, NULL for Sum/Avg/Min/Max)` with weight `+1`!
    - On subsequent steps, when `total_weight` transitions `0 -> >0` or `>0 -> 0`, retracts old row (`-1`) and emits new row (`+1`), matching `SELECT COUNT(*), SUM(x) FROM t` on empty tables 100%!
  - **Checked overflow & Tier-1 headroom bounds:**
    - `prepare_step(&self, delta)` validates every touched group's `Count` (`i64`), `SumI64` (`i64`), and `SumU64` (`u64`) outputs from exact `i128`/`i256` accumulators (returning `Error::SqlExec("COUNT overflow" | "SUM(INT64) overflow" | "SUM(UINT64) overflow")`) without mutating any spine!
    - Arithmetic headroom also applies to an optimistic path if it can stage the complete group update against ordered predecessors. Use exact preparation for grouped updates until that condition is met.

#### [NEW] [window.rs](file:///home/gigid/dev/fdb/src/dbsp/ops/window.rs)
- `SpineWindowOp`:
  - Owns 1 `ColumnarSpine` (`SpineKeySpec::External` with key = `partition_key || order_key || full_row_tiebreaker` and `BloomKeyExtractor::SortPrefix(partition_types)`).
  - `prepare_step(&self, delta)`:
    - Evaluate `partition_by` and `order_by` expressions and sort the admitted delta by the spine key, using spill as needed. Enumerate touched partitions in key order. Preserve the SQL peer key separately from the full-row tiebreaker.
    - For each touched partition, use `seek_prefix_iter` for the old snapshot and a bounded full-row-key overlay merge for the new state. Feed each ordered stream to the shared window evaluator, expanding positive multiplicities in charged chunks and using its spill replay for oversized partitions.
    - Feed signed old and new window output into the bounded full-row consolidator. Return the resulting delta for streaming downstream and stage the input spine update. Release temporary replay files when their last consumer drops them.

#### [NEW] [topk.rs](file:///home/gigid/dev/fdb/src/dbsp/ops/topk.rs)
- `SpineTopKOp`:
  - Stores constant `limit: usize`, `offset: usize`, `order_by: Vec<SortKeySpec>`, and 1 `ColumnarSpine` keyed by `order_key || full_row_tiebreaker`.
  - `prepare_step(&self, delta)`:
    - Use the spine's full-row-key merge to read the old snapshot and the overlay with the sorted delta. Stream the positive-weight range `[offset, offset + limit)` from each into the bounded delta consolidator with opposite signs.
  - Return the staged input spine update and the prepared output delta.

#### [NEW] [circuit.rs](file:///home/gigid/dev/fdb/src/dbsp/circuit.rs)
- `StreamId(pub usize)` and `CircuitCommitMode`:
  - `OptimisticLinear` for non-cascading stateless DAGs that can stage an independent output run and reserve its publication resources.
  - `ExactFallback` for stateful and cascading circuits and for linear updates that exceed optimistic admission or weight bounds.
- `validate_dbsp_plan(graph: &PlanGraph, meta: &PlanMeta, db: &Database, refresh_mode: ViewRefreshMode) -> Result<()>`:
  - Verifies zero remaining `RelNode::Apply`, zero `MirExpr::Param` anywhere in the graph, zero `DbspCompat::BatchOnly` nodes (turning `BatchOnly(reason)` into `Error::ViewNotIncremental(reason)`), validates `TopK` (`limit.is_some()`, constant non-negative `limit`/`offset`), validates `Window` frame bounds, validates `Join` key-type compatibility, and rejects `Sync` view depending on an `Async` view!
- `lower_plan_graph_to_circuit(graph, meta, db, refresh_mode, spine_factory) -> Result<DbspCircuit>`:
  - Walks `graph.topological_order()`, lowering each `NodeId` to its `CircuitOp` with `ColId -> positional slot` maps and `VecExpr` compilation (reusing `MirExpr::to_bound_expr` + `VecExpr::from_bound`!).
  - Handles `Scan::pushed_filters`, `Scan` column capture (recording `TableId`, `schema_version`, `captured_cols`, and `TableSchema` defaults for `AddColumn` padding), shared `NodeId` fan-out (`ref_count > 1`), and final `output_cols` alignment projection.
  - Builds `output_spine: ColumnarSpine` (`SpineKeySpec::FullRow`) with exact `output_schema`.
  - Runs `initialize_empty_state()` so `Values` and empty-table ungrouped `Aggregate`s immediately populate `output_spine`.
- Methods on `DbspCircuit`:
  - `prepare_step` evaluates the topological update from table batches and replayable upstream view deltas. It stages every affected spine, the published output snapshot, the output delta, and publication resources in a `PreparedCircuitStep`.
  - `apply_prepared` consumes `PreparedCircuitStep`, installs the staged state, and returns the admitted output delta and retired owners. Its signature is infallible. Use the same preparation interface for synchronous commits, async workers, and seeding.
  - `snapshot_output(&self) -> SpineSnapshot`
  - `explain_dbsp(&self, refresh_mode: ViewRefreshMode) -> String` (formatted topological DAG listing each `StreamId`, `Stateless` vs `ColumnarSpine(N spines, key=...)`, `refs=K`, and `Refresh: Sync | Async`)
  - `spine_stats(&self) -> ViewSpineStats`
  - `flush_all_spines_to_disk(&mut self, sync_data: bool) -> Result<()>` (Phase 6 readiness).

#### [MODIFY] [mod.rs](file:///home/gigid/dev/fdb/src/dbsp/mod.rs)
- Add `pub mod circuit;` and `pub mod ops;`. Keep `pub mod operator; pub mod view; pub mod zset;`.

---

### Component 5: Unified `MaterializedView`, `ViewRegistry`, Async Worker & View CDC (`src/dbsp/view.rs`, `src/cdc/`)

#### [MODIFY] [mod.rs](file:///home/gigid/dev/fdb/src/cdc/mod.rs), [codec.rs](file:///home/gigid/dev/fdb/src/cdc/codec.rs), [log.rs](file:///home/gigid/dev/fdb/src/cdc/log.rs), [reader.rs](file:///home/gigid/dev/fdb/src/cdc/reader.rs)
- In `src/cdc/mod.rs`, add `CdcEntry::ViewZSetDelta { view_id: ViewId, view_name: String, delta: SpineSnapshot }`. Each entry represents one commit's consolidated delta and exposes it in bounded batches through `scan_all()`. Use a replayable snapshot handle so a commit can contain an oversized window delta while `CdcBatch` still represents one atomic event.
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
  - `publish(commit_ts, txn_id, delta)` enqueues a cloned handle and precomputed size into admitted queue slots. Cap both pending commits and retained delta bytes, including spill-backed deltas. Expire an over-limit subscriber and release its queued handles outside the publication lock. Enroll a snapshot subscriber atomically at a published commit boundary. It can receive subsequent handles using the same pre-admitted queue contract.
  - `close()` wakes all waiting subscribers cleanly so they drain buffered items and return `Ok(None)`.
- **Implement `MaterializedView`:**
  - Immutable metadata: `view_id: ViewId`, `registration_id: u64`, `name: String`, `sql_definition: String`, `refresh_mode: ViewRefreshMode`, `output_columns: Vec<ColumnMeta>`, `output_schema: SchemaRef`, `source_table_ids: Vec<TableId>`, `source_view_ids: Vec<ViewId>`, `optimized_graph: Arc<PlanGraph>` (enables inlining when an `Async` view references an existing view!).
  - Concurrency & state:
    - `reservations: Mutex<ViewReservationState>` + `reservations_cv: Condvar` (for Tier-1 optimistic group-commit bounds).
    - `circuit: Mutex<CircuitState>` (`DbspCircuit`, `last_delta: Option<SpineSnapshot>`, `steps: u64`).
    - `output_snapshot: RwLock<SpineSnapshot>` is replaced on publication. Readers clone its shared run list in constant time under a brief read lock, then scan independently.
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
  - `prepare_for_group_commit(deltas: &HashMap<TableId, ExecBatch>) -> Result<Option<PreparedGroupCommitViews>>` stages Tier-1 updates and reserves publication capacity in canonical `ViewId` order. Release all partial optimistic reservations before entering Tier 2.
  - `commit_deltas_with_publish(deltas: &HashMap<TableId, ExecBatch>, commit_fn)` prepares Tier-2 updates in topological order, passing replayable deltas to cascaded views. Stage 3 installs the prebuilt updates under `commit_publish_state` and stamps `applied_commit_ts` and the CDC handles with the assigned commit metadata.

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
    5. Captures `seed_ts = self.latest_commit_ts()`. If `seed_ts > 0`, streams existing rows for every subscribed `TableId` via `PaxRangeCursor` and every direct `Sync` `ViewScan` via `upstream.snapshot_output().scan_all()`. Seed the circuit with bounded batches and the same prepare/install path. Reset `steps = 0` and `last_delta = None` before registration.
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
  - Finish view preparation before submitting WAL. Pass `(commit_ts, txn_id)` into view publication inside `CommitSlotGuard::finish_ok`. Drop staged resources on WAL failure. Release retired snapshots and file owners outside the publication lock.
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
  - [`docs/STORAGE_FORMAT.md`](file:///home/gigid/dev/fdb/docs/STORAGE_FORMAT.md) (updated `"FDBR"` Format v1 header, mandatory descriptor-checksum flag, persisted Bloom key policy, `.spine` lifecycle, and the standalone run compatibility break)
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
- **`src/exec/spill/run_file.rs`:** Round-trip the updated Format v1 across standalone, managed OLAP, private aggregate, and spine runs. Reject a previous-layout fixture and a header missing the flag with an otherwise valid header CRC. Reject non-zero reserved bytes and structure-preserving descriptor corruption. Check prefix Bloom results after reopen and compaction for `FullKey`, `SortPrefix`, and `JoinPrefix`, including shorter probes and the NULL sentinel.
- **`src/exec/spill/merge.rs`:** Keep the generic hot-key replay, reservation, cancellation, and intermediate overflow regression tests. Cover spine-only cancellation of signed weights across blocks and runs, final weight overflow, and prefix cutoffs for RAM and disk. Assert that the cursor skips disk blocks whose minimum key reaches the exclusive bound.
- **`src/exec/spill/spine.rs`:**
  - `insert_delta` multi-level compaction (`L0 -> L1 -> L2 -> L3`) with exact zero-weight cancellation, negative weight preservation (for `EXCEPT`), `total_cmp` floats (`-0.0`, `+0.0`, `NaN`), `NULL` keys, and long `Utf8View`/`BinaryView` values.
  - Tiny `spine_mem_budget_bytes` (e.g., `16 KiB` / `64 KiB`) verifying on-disk `.spine` runs are created, `total_mem_bytes <= mem_budget_bytes`, `compactions > 0`, and all `.spine` files unlink cleanly on `Drop` (`active_file_count() == 0`, `memory_manager.used_bytes() == 0`).
  - `SpineSnapshot` isolation: take snapshot before mutating/compacting spine across 20 steps -> verify snapshot yields exact pre-mutation state while live spine yields post-mutation state.
  - Cover `seek_prefix_iter`, `get_exact_weight`, `first_positive_under_prefix` in both sort directions, and bounded positive-weight range scans across mixed in-memory and on-disk levels.
- **`src/dbsp/circuit.rs` & `src/dbsp/ops/`:**
  - Unit tests for every operator (`SpineDistinctOp`, `SpineBilinearJoinOp`, `SpineOuterJoinOp`, `SpineSemiJoinOp`, `SpineGroupByOp`, `SpineWindowOp`, `SpineTopKOp`) verify that preparation failure leaves live state unchanged and `apply_prepared` installs exact deltas. Inject admission, spill-write, and WAL failures at their respective boundaries. Check that reservations and staged files are released and that publication requires no allocation or spill I/O.
  - Test exact floating subtotals with weighted insertions and retractions, loss-of-significance cases such as `1e16 + 1 - 1e16`, exact zero, and finite values inserted while NaN or infinity is present. Retract the special values and compare the resulting `SUM` and `AVG` bits with ordinary SQL.

### 2. New Integration & Property Test Suite ([`tests/dbsp_circuit_tests.rs`](file:///home/gigid/dev/fdb/tests/dbsp_circuit_tests.rs))
1. **DBSP Fundamental Algebraic Equivalence (`snapshot(t) == circuit(t)` across random/scripted DML):**
   - Run sequences of `INSERT`, `UPDATE`, `DELETE`, multi-table transactions, `ROLLBACK`s, and `ALTER TABLE ADD COLUMN` against base tables, asserting at **every single commit** `t` that `SELECT * FROM mv ORDER BY ...` matches full SQL re-execution of the defining query for:
     - Stateless filter + arithmetic/string/CASE projection (`WHERE`, expressions, `COALESCE`, `CAST`).
     - Multi-way (3-table) `INNER JOIN`, self-join (`t a JOIN t b`), `CROSS JOIN`, and `INNER JOIN` with non-equi `residual` predicates and mixed numeric (`INT32 = INT64 = UINT64 = FLOAT64`) + `Timestamp = VarChar` keys.
     - `LEFT JOIN` (with and without `residual` predicates, NULL keys, 0 → 1 → 2 → 1 → 0 right-side transitions).
     - `EXISTS` (`Semi`), `NOT EXISTS` (`Anti`), `IN (SELECT ...)`, and `NOT IN` (when non-nullable).
     - Set operations: `UNION ALL`, `UNION`, `EXCEPT` (negative weight transitions!), `INTERSECT`.
     - `GROUP BY` with expressions (`COUNT(x + 1)`, `SUM(a * b)`), `HAVING`, all-NULL `SUM` returning `NULL`, ungrouped aggregates across empty and non-empty states, and `COUNT`, `SUM`, and `AVG` with `DISTINCT`. Check `Min`/`Max` across `NULL`s, signed zeros, and NaN. Compare floating `SUM` and `AVG` bitwise across insertion order, compaction, and retractions.
     - `WINDOW` views (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `SUM`/`AVG`/`MIN`/`MAX` `OVER (PARTITION BY ... ORDER BY ...)`). Use an explicit tie-breaker for order-sensitive results. Include peer groups and offsets that span replay blocks.
     - Bounded `TopK` views (`ORDER BY score DESC LIMIT 5 OFFSET 2`) across top-K entry, eviction, tie updates, and deletions.
     - Shared multi-consumer CTE views (`WITH cte AS (...) SELECT ... FROM cte a JOIN cte b ...`).
     - Cascading materialized views (`mv1` over `t`, `mv2` over `mv1` joined with `t2`; verify `DROP MATERIALIZED VIEW mv1` blocked until `mv2` dropped; verify `DROP TABLE t` blocked until both dropped!).
2. **Pre-Commit Overflow & Error Rejection (Sync Views):**
   - `SUM(INT64) overflow`, `SUM(UINT64) overflow`, division-by-zero in a downstream `Project` after `GroupBy`, and overflow inside a **cascading** `Sync` view (`mv2` over `mv1`) all abort the transaction cleanly BEFORE WAL commit, leaving base tables and every view untouched.
   - Cancelling integer weights within a single transaction (`-i64::MAX + 4`, `-10`, `+30`) succeed cleanly via exact `i256`.
3. **Out-of-Core `ColumnarSpine` Stress Test:**
   - Configure tiny `spine_mem_budget_bytes = 64 KiB` and `memory_limit_bytes = 4 MiB`.
   - Create multi-way join, high-cardinality `GROUP BY` with `MIN`/`MAX`, `WINDOW`, and `TopK` views; ingest and mutate 20,000+ rows across many transactions (including retractions and updates).
   - Change a single window partition larger than the global memory cap. Verify that old and overlaid partitions spill, and that the consolidated delta can exceed the cap and still flow through a downstream operator and a CDC reader in bounded chunks. Compare each result with full SQL recomputation and assert that tracked reservations stay within the cap.
   - Assert `view.spine_stats().compactions > 0`, `view.spine_stats().total_disk_bytes > 0`, `db.stats().spine_compactions > 0`, exact match against full SQL recompute, and after `DROP MATERIALIZED VIEW` assert `db.memory_manager().used_bytes() == 0` and `db.spill_manager().active_file_count() == 0`!
4. **Concurrent OLTP Commits + Lock-Free View Queries + OLAP Memory Pressure:**
   - Run 4 OLTP writers and 4 readers with group commit, live view scans, and heavy spilling OLAP queries under a 2 MiB cap. Verify progress and exact final equivalence for all successful commits. Hold an old snapshot during compaction and verify its charges and files are released when the snapshot drops.
   - Pause a commit after view admission, let OLAP reserve the remaining budget, then resume WAL and verify that the durable commit publishes without further allocation or spilling. Force hard-cap exhaustion and a spill I/O failure separately during preparation. Verify clean pre-WAL failure, unchanged base tables and views, and successful retry after pressure clears.
5. **`ViewRefreshMode::Async` Lag, Coalescing, Barriers & `CdcConfig::enabled = false`:**
   - With default `DbConfig::default()` (`cdc.enabled == false`), create `CREATE MATERIALIZED VIEW mv_async REFRESH ASYNC AS ...` (including an async view over a multi-way join and over another view!).
   - Commit bursts of transactions (including transactions touching unrelated tables and empty commits), call `db.wait_for_view_commit_ts("mv_async", target_ts, Some(Duration::from_secs(5)))`, assert `Ok(true)`, `db.view_applied_commit_ts("mv_async")? >= target_ts`, and exact match with full SQL!
   - Verify `Database::vacuum` reclaims dead base-table slots even if an async view lags behind; verify dropping an async view stops its worker promptly and unpins `CdcLog` watermarks; verify an overflow inside an async view records `last_error()` and causes `wait_for_view_commit_ts` to return `Err(...)` promptly instead of hanging.
6. **Live View Output Z-Set Streaming (`open_view_cdc_reader` & `open_view_cdc_reader_with_snapshot`):**
   - Subscribe to both `Sync` and `Async` views via `open_view_cdc_reader` and `open_view_cdc_reader_with_snapshot`. Scan each `CdcEntry::ViewZSetDelta` handle in bounded batches and apply the whole delta at the matching commit boundary. Assert snapshot-plus-delta equivalence to live SQL across inserts, updates, deletes, and rollbacks.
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
