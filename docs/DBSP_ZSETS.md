# DBSP Z-Sets and Incremental Materialized Views (`crates/fdb-query/src/dbsp/`, `src/dbsp/`)

`fdb` implements **DBSP (Database Stream Processor)** Z-sets ([Budiu et al., VLDB 2023](https://www.vldb.org/pvldb/vol16/p1601-budiu.pdf)) in [`crates/fdb-query/src/dbsp/`](../crates/fdb-query/src/dbsp/) (operators and circuits) and [`src/dbsp/`](../src/dbsp/) (the views of a database) as **Layer 3** on top of purely relational PAX storage (Layer 1) and the commit-ordered logical Z-set CDC stream (Layer 2). Base-table leaves carry no per-slot weight column; instead, each commit consolidates row mutations into pure Z-set deltas (`ExecBatch` with signed `i64` weights) and feeds them to unified out-of-core spine-backed materialized views (`MaterializedView`, backed by `DbspCircuit` and size-tiered `ColumnarSpine`s) — either inline at commit Stage 3 (`ViewRefreshMode::Sync`) or via a background worker tailing `CdcReader` (`ViewRefreshMode::Async`).

- Logical CDC stream, durable slots, and commit-time delta consolidation: [CDC.md](CDC.md).
- Full SQL dialect, planner, and CLI reference: [SQL.md](SQL.md), [SQL_INTERNALS.md](SQL_INTERNALS.md).
- Out-of-core execution and shared columnar run files: [EXECUTION.md](EXECUTION.md), [STORAGE_FORMAT.md](STORAGE_FORMAT.md).
- Embedding `fdb` in Rust: [RUST_API.md](RUST_API.md).

---

## Understand Z-set algebra and concrete representations

A **Z-set** over a tuple domain $A$ is a finite-support function $f: A \to \mathbb{Z}$, stored as `(key, weight: i64)` entries where:

- `weight > 0` represents inserting copies of a tuple (`+1` for a single row insert),
- `weight < 0` represents retracting copies of a tuple (`-1` for a single row delete),
- `weight == 0` represents absence (**zero-weight elimination**: keys whose weight sums to `0` are deleted immediately from maps),
- an `UPDATE` `old_row -> new_row` is simply `(-1, old_row) + (+1, new_row)`.

Z-sets form an **Abelian group** (`AbelianGroup` in [`zset.rs`](../crates/fdb-query/src/dbsp/zset.rs)) under pointwise addition: $(A + B) + C = A + (B + C)$, $A + B = B + A$, $A + 0 = A$, and $A + (-A) = 0$.

### Concrete representations ([`zset.rs`](../crates/fdb-query/src/dbsp/zset.rs))

| Type | Backing structure | Zero-weight invariant | Primary role |
| --- | --- | --- | --- |
| `ZSet<K>` | `BTreeMap<K, i64>` (`Weight = i64`) | Enforced by `ZSet::insert` (removes entry on `new_w == 0`) | Algebraic multiset / delta over totally ordered keys (`OrdValue`, `RowTuple`, tuples). Implements `AbelianGroup`, `distinct`, `filter`, `map`, `flat_map`, `index_by`. |
| `IndexedZSet<K, V>` | `BTreeMap<K, ZSet<V>>` | Enforced by `IndexedZSet::insert` (removes inner group when empty) | Key-partitioned Z-set powering $O(\min(|A|, |B|) \log \max)$ `equi_join` in `IncrementalJoin`. Implements `AbelianGroup`. |
| `ArrowZSetBatch` | `{ batch: RecordBatch, weights: Int64Array }` | Not enforced structurally; `to_zset` / `collect_indexed_weights` skip `0` and cancel opposing weights | Columnar Arrow representation for commit deltas and snapshot seeding (`from_unweighted`, `from_weighted_rows`), zero-copy `project`, vectorized `filter_by_predicate` (`arrow_select::filter`), and `scale` / `neg`. |

**Total ordering of values (`OrdValue` in [`types.rs`](../crates/fdb-query/src/types.rs)):** `RowTuple` is `Vec<OrdValue>`. `OrdValue` defines a total order across all `Value` variants using IEEE-754 `f32::total_cmp` / `f64::total_cmp` (so `-0.0 < +0.0` and `NaN` values order deterministically by bit pattern) and exact `Value::Null == Value::Null` equality.

---

## Compare per-operator state and complexity

Every operator in [`operator.rs`](../crates/fdb-query/src/dbsp/operator.rs) and live view wrapper in [`view.rs`](../src/dbsp/view.rs) stores its state in memory. Let:

- $|\Delta|$ = number of rows/entries in the input delta batch,
- $|U|$ = number of distinct non-zero keys in an operator's integrated state,
- $|G|$ = number of active groups in `IncrementalGroupBy`,
- $|U_g|$ = number of distinct non-null values in group $g$ for a `Min` or `Max` aggregate,
- $|L|, |R|$ = total entries in the left and right `IndexedZSet` states of `IncrementalJoin` (with $|L_K|, |R_K|$ distinct join keys and $|L_k|, |R_k|$ rows matching key $k$),
- $|O|$ = number of distinct output rows emitted in the current step.

### Stream and relational operators ([`operator.rs`](../crates/fdb-query/src/dbsp/operator.rs))

| Operator | Internal state representation | Memory complexity | `step()` time complexity | Notes |
| --- | --- | --- | --- | --- |
| `Delay<T>` ($z^{-1}$) | `prev: T` | $O(\|S_{t-1}\|)$ | $O(1)$ (`std::mem::replace`) | Starts at `T::zero()`. |
| `Integrate<T>` ($I$) | `acc: T` | $O(\|I\|)$ | $O(\|\Delta\| \log \|I\|)$ for `ZSet` / `IndexedZSet` | Computes $I(s)_t = \sum_{i \le t} s_i$. |
| `Differentiate<T>` ($D$) | `delay: Delay<T>` | $O(\|S_{t-1}\|)$ | $O(\|S_t\| \log \|S_t\| + \|S_{t-1}\| \log \|S_t\|)$ | Clones snapshot into `Delay` and computes `snapshot.sub(&prev)`. |
| `IncrementalFilter<K, F>` ($\sigma_P$) | Stateless (`pred: F`) | $O(1)$ | $O(\|\Delta\| \log \|\Delta\|)$ on `ZSet`; $O(\|\Delta\|)$ columnar via `ArrowZSetBatch::filter_by_predicate` | Linear: $\Delta(\sigma_P(Z)) = \sigma_P(\Delta Z)$. |
| `IncrementalMap<K1, K2, F>` | Stateless (`mapper: F`) | $O(1)$ | $O(\|\Delta\| \log \|\Delta\|)$ on `ZSet`; $O(1)$ zero-copy column slice via `ArrowZSetBatch::project` | Linear: $\Delta(\text{map}(f, Z)) = \text{map}(f, \Delta Z)$; collisions fold automatically. |
| `IncrementalDistinct<K>` | `integral: BTreeMap<K, i128>` | $O(\|U\|)$ | $O(\|\Delta\| \log \|U\|)$ | Tracks widened `i128` input multiplicity so consolidating many rows never overflows `i64`; emits $\Delta \in \{-1, 0, +1\}$ via $\mathbf{1}[I_{t-1}(k)+\Delta_t(k) > 0] - \mathbf{1}[I_{t-1}(k) > 0]$. Removes keys at `0`. `current_distinct()` is $O(\|U\| \log \|U\|)$. |
| `IncrementalJoin<K, V1, V2>` | `left_integral: IndexedZSet<K, V1>`, `right_integral: IndexedZSet<K, V2>` | $O(\|L\| + \|R\|)$ | $O\big(\|\Delta A\| \log \|L\| + \|\Delta B\| \log \|R\| + \sum_{k} (\log \|R_K\| + \|\Delta A_k\| \cdot \|R_k\| \log \|O\|) + \sum_{k} (\log \|L_K\| + \|\Delta B_k\| \cdot \|L_k\| \log \|O\|)\big)$ | Evaluates the bilinear derivative $(\Delta A \bowtie \Delta B) + (I(A)_{t-1} \bowtie \Delta B) + (\Delta A \bowtie I(B)_{t-1})$; `equi_join` iterates the smaller map's key set. |
| `IncrementalGroupBy` | `groups: BTreeMap<RowTuple, GroupEntry>` where `GroupEntry { total_weight: i128, accs: Vec<AggAcc> }` | $O\big(\|G\| + \sum_{g \in G} \sum_{\text{min/max}} \|U_g\|\big)$ | $O\big(\|\Delta\| (\log \|G\| + \sum_{\text{min/max}} \log \|U_g\|)\big)$ | Touches only groups present in $\Delta$. Emits `(-1, (k, old))` and/or `(+1, (k, new))` only when `old != new`. Prunes groups when `total_weight == 0`. `snapshot()` is $O(\|G\| \log \|G\|)$ (plus `Min`/`Max` scans if negative weights exist). |

### Per-aggregate accumulator state in `IncrementalGroupBy` (`AggAcc` in [`operator.rs`](../crates/fdb-query/src/dbsp/operator.rs))

| `AggSpec` | Backing accumulator (`AggAcc`) | Space per group | Per-row update | Output `AggValue` & edge-case behavior |
| --- | --- | --- | --- | --- |
| `Count` | `i128` | $O(1)$ (16 B) | $O(1)$ (`*c += w`) | `AggValue::Count(i64)` — checked `i64::try_from`, errors with `COUNT overflow` if out of `i64` range. |
| `CountNonNull { col }` | `i128` | $O(1)$ (16 B) | $O(1)$ (skips `Value::Null`) | `AggValue::Count(i64)` — checked `i64::try_from`. |
| `SumI64 { col }` | `arrow_buffer::i256` | $O(1)$ (32 B) | $O(1)$ (`Int32`/`Int64`: `*sum += v * w`) | `AggValue::SumI64(i64)` — exact `i256` intermediate, checked `i64` output (`SUM(INT64) overflow`). **Note:** does not track non-null count, so a live group whose rows all have `NULL` yields `0` rather than `NULL`. |
| `SumF64 { col }` | `RetractableFloatSum` | Fixed size | Add the weighted value exactly | Round at output. Retracting a NaN or infinity removes its contribution. |
| `AvgF64 { col }` | `i256` integer sum, `RetractableFloatSum` and `i128` count | Fixed size | Track integer and floating inputs separately | Return NULL for nonpositive weight. Otherwise divide the combined sum by the count. |
| `Min { col }` | `multiset: BTreeMap<OrdValue, i128>` | $O(\|U_g\|)$ | $O(\log \|U_g\|)$ (ignores `NULL`; removes entry at `0`) | `AggValue::Min(Option<OrdValue>)` — first entry with `weight > 0` ($O(1)$ amortized when all weights $> 0$, $O(\|U_g\|)$ worst case if negative weights exist); `None` (`NULL`) if none. |
| `Max { col }` | `multiset: BTreeMap<OrdValue, i128>` | $O(\|U_g\|)$ | $O(\log \|U_g\|)$ (ignores `NULL`; removes entry at `0`) | `AggValue::Max(Option<OrdValue>)` — last entry with `weight > 0` (`iter().rev().find(...)`); `None` (`NULL`) if none. |

### Live spine-backed operators and `MaterializedView` ([`crates/fdb-query/src/dbsp/ops/`](../crates/fdb-query/src/dbsp/ops/), [`circuit.rs`](../crates/fdb-query/src/dbsp/circuit/mod.rs), [`view.rs`](../src/dbsp/view.rs))

Live materialized views compile any incrementalizable optimizer `PlanGraph` into a topological `DbspCircuit` whose stateful operators store integrated state in out-of-core size-tiered `ColumnarSpine`s ([`spine.rs`](../crates/fdb-query/src/exec/spill/spine/mod.rs)) bounded by `ExecutionConfig::spine_mem_budget_bytes` (default 32 MiB) and the shared `MemoryManager`:

| Component | Spine key layout | Role & out-of-core behavior |
| --- | --- | --- |
| `SpineDistinctOp` | `FullRow` | Tracks exact `i64` input multiplicities across L0..Lk runs and emits $\Delta \in \{-1, 0, +1\}$ on $0 \leftrightarrow >0$ transitions. |
| `SpineBilinearJoinOp` / `SpineOuterJoinOp` / `SpineSemiJoinOp` | `JoinPrefix` (encoded join key + full-row tiebreaker, Bloom-indexed on key prefix) | Supports `Inner`, `Cross`, `Left`, `Full`, `Semi`, and `Anti` joins with NULL sentinels, `IS NOT DISTINCT FROM`, residual predicates, simultaneous left+right mutations, and bounded block-pair tiling. |
| `SpineGroupByOp` | `SortPrefix` on group key (+ `DISTINCT` / `MIN`/`MAX` secondary spines) | Supports `COUNT(*)`, `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `BOOL_*`, `BIT_*`, `ARG_MIN`, `ARG_MAX`, `ARRAY_AGG`, `STRING_AGG`, `VAR_*` and `STDDEV_*`, with `FILTER` and `DISTINCT` where SQL allows them. Bitwise aggregates count each bit, so that rows can leave again. `ARG_*`, `ARRAY_AGG` and `STRING_AGG` keep their inputs sorted in a secondary spine. The last two rebuild a changed group's result from it. Variances keep a count and the retractable exact sums of `x` and `x²`, and share the final step with batch queries, so a view returns the same bits. Also checked `arrow_buffer::i256` integer overflow pre-WAL, retraction-exact `RetractableFloatSum` (exact cancellation + `NaN`/`±Inf` recovery), and empty-table ungrouped SQL semantics. |
| `SpineWindowOp` | Self-delimiting partition prefix + order keys + full-row tiebreaker | Re-evaluates only partitions touched by $\Delta$ using the shared `WindowPartition` / `WindowPartitionEvaluator` (with spilled partition replay under tight memory caps). |
| `SpineTopKOp` | `OrderKey` + full-row tiebreaker | Maintains the full sorted multiset spine and diffs `positive_range_iter(offset, limit)` across old and new snapshots. Each scan prepares at most `offset + limit` rows at once. If the window is full and every change sorts after its last row, neither scan runs. Some views keep [only the first rows](#limit-views-that-keep-only-the-first-rows). |
| `MaterializedView` | Output `FullRow` `ColumnarSpine` + immutable `SpineSnapshot` | Lock-free `snapshot_output()` / `SpineScanSource` reads, Tier-1 lock-free optimistic group-commit path for non-cascading `OptimisticLinear` views, Tier-2 exact topological pre-WAL preparation (`ViewRegistry::commit_deltas_with_publish`) with retired file drops strictly outside `commit_publish_state`, `REFRESH ASYNC` background workers, and bounded `open_view_cdc_reader` fan-out (`ViewCdcHub`). |

`EXPLAIN DBSP` inspects the lowered graph without evaluating it. View creation calls `bootstrap_from_snapshot` once. Each table supplies the union of required columns to all its scans. Each scan maps those slots to its own schema, including the zero-column case, and stages spillable input. Aggregates finalize only after the full snapshot has been staged. Live deltas and async CDC replay use the original table slots. Bound table versions and view registrations survive optimization, even if `LIMIT 0` removes the scan.

A view with [`contents = none`](SQL.md#views-without-contents) has a circuit without the output spine, and only `OptimisticLinear` circuits allow that. It uses both tiers in the same way, skips the L0 and weight limits of the output, and hands its delta to `ViewCdcHub`. The locks are the same, because they also keep the changes in commit order.

### `LIMIT` views that keep only the first rows

A view with `REFRESH SYNC` and a `LIMIT` keeps only the first `OFFSET + LIMIT` rows of its input and 1,000 spare ones, if the input is one table with columns, expressions and `WHERE`, and no native function. `EXPLAIN DBSP` then says `keeps the first rows`. Its memory depends on the limit and not on the table. All other views keep their whole input.

- **The rule:** all rows up to a boundary are there, and nothing after it. The boundary is a key in the order of the view, with the whole row as its end. Changes after it are dropped. With more than twice the normal number of rows, the boundary moves back.
- **Refill after a commit:** when fewer than half of the spare rows are left, the committing thread reads the first rows again after its commit, without holding up other writers. It applies what was committed meanwhile, up to 1 MiB of changes. A failure does not matter.
- **Refill during a commit:** if one commit removes more than all spare rows, it reads them before it goes on. This takes as long as the query of the view. On the test computer, that was about 30 ms for a million rows.
- **Rows are read** by the query engine with the `ORDER BY` and limit of the view, or by the path that fills other views if an index finds few enough rows, or if the last rows have the same order key.
- **After a crash,** replaying the log can use up the rows of a saved view, because the table as it was then is gone. The view and those that read it are then filled anew.
- **Opening the database** reads the rows of such a view once to count them. Other views read nothing then.

`DatabaseStats::view_seeds` counts these reads as `commit_refills`, `post_commit_refills` and `replay_refills`.

Join keys use the [shared comparison rules](../crates/fdb-query/src/exec/join_core.rs). Ordinary NULL components exclude candidates before timestamp parsing. The two bilinear terms consolidate simultaneous changes before a fallible residual runs. An empty TopK limit skips key evaluation and staging.

**Many changed rows.** The changed rows of a step come in the order of their keys. The first one looks up its rows with an iterator of its own. From the second one on, a cursor stays open for each side and keeps the blocks that it has read, and the pairs of several keys are passed on together. If less than half of the memory limit is free, nothing is kept between two lookups. Blocks of runs on disk hold at most 128 KiB of rows, because a lookup decodes a whole block.

---

## Check spine and durable run status

Live materialized views are backed by **out-of-core `ColumnarSpine`s** ([`crates/fdb-query/src/exec/spill/spine/mod.rs`](../crates/fdb-query/src/exec/spill/spine/mod.rs)) writing checksummed `"FDBR"` Format v1 `.spine` runs (with mandatory `RUN_FLAG_HAS_DESCRIPTOR_CRC`, `schema_crc32c`, persisted Bloom policies, and bounded FD caching) under `<db_dir>/tmp_spill/`. Checkpoints copy that state to `<db_dir>/views/`.

| Component | Location | Current status in `fdb` |
| --- | --- | --- |
| `ColumnarSpine`, `SpineSnapshot`, `ExecutionConfig::spine_mem_budget_bytes` & `DatabaseStats::spine_compactions` | [`spine.rs`](../crates/fdb-query/src/exec/spill/spine/mod.rs), [`db.rs`](../src/db/mod.rs) | Active for all materialized views: L0–Lk size-tiered compaction, prefix-bounded `MergeMode::SpineConsolidate`, Bloom prefix pruning, and orphan `.spine` sweeping on open. |
| `ColumnarBlock` (`FLAG_HAS_WEIGHTS`, `FLAG_HAS_KEYS`) & `"FDBR"` Format v1 `RunFileWriter` / `RunFileReader` | [`block.rs`](../crates/fdb-query/src/exec/block.rs), [`run_file.rs`](../crates/fdb-query/src/exec/spill/run_file/mod.rs) | Active for both `.run` spills and `.spine` runs with mandatory `RUN_FLAG_HAS_DESCRIPTOR_CRC` and persisted `BloomKeyExtractor` policies. |
| `ViewRefreshMode::{Sync, Async}` & `CdcLog::update_view_watermark` | [`view.rs`](../src/dbsp/view.rs), [`log.rs`](../src/cdc/log.rs) | Active: `REFRESH ASYNC` spawns a background worker tailing `CdcReader` and pinning its transitive source tables in the `CdcLog` automatically under default `CdcCaptureMode::Auto`. |
| Durable `CatalogData::views` & `views/v_<id>/manifest.current` checkpoints | [`meta.rs`](../src/page/meta.rs), [`checkpoint.rs`](../src/dbsp/checkpoint.rs), [`view_recovery.rs`](../src/db/view_recovery.rs) | Active: see [Keep views across restarts](#keep-views-across-restarts). |

---

## Trace the materialized view lifecycle

The diagram below traces a view from registration through commit-time maintenance, querying, drop, and database reopen ([`db.rs`](../src/db/mod.rs), [`view.rs`](../src/dbsp/view.rs)).

```mermaid
flowchart TB
    CREATE["Create and populate a materialized view\nPhase A under the write gate validates stamps, pins a snapshot and CDC watermark,\nand enrolls Sync upstream subscriptions at that cut.\nPhase B scans and replays bounded CDC bursts outside the gate.\nPhase B also writes the first checkpoint.\nPhase C rechecks continuity and stamps, logs the catalog, starts any Async worker and registers."]

    LIVE["Live Spine-Backed State in ViewRegistry\nQueryable lock-free via SELECT ... FROM view_name (SpineScanSource)\nStreamable via open_view_cdc_reader[_with_snapshot]\nProtected from DROP TABLE and dependent DROP MATERIALIZED VIEW (Error::SqlExec);\nALTER TABLE ADD COLUMN allowed"]

    COMMIT["Maintain on Commit (TxnState::commit)\n1. Consolidate pending_deltas -> ExecBatch per TableId\n   and find the views that can read these rows\n2. Tier-1 fast path (group commit + non-cascading OptimisticLinear):\n   ViewRegistry::prepare_for_group_commit reserves L0/weight headroom lock-free\n   Tier-2 exact path (stateful/cascading/tight headroom): per-view fallback_locks +\n   ViewRegistry::commit_deltas_with_publish prepares & spills pre-WAL\n3. Stage 3 (commit_publish_state, strict commit_ts order):\n   publish_commit -> cdc.append_committed -> infallible swap (apply_views)\n   Drop commit_publish_state BEFORE dropping retired spine runs/files"]

    ASYNC["Async Refresh Worker (ViewRefreshMode::Async)\nTails CdcReader (coalescing bursts when no view CDC subscriber),\nprepares & swaps circuit off the OLTP commit path, advances its CDC position"]

    ABORT["Transaction Abort / Rollback\nDrops prepared/reserved view steps; view state is never mutated"]

    DROP["Drop\nDROP MATERIALIZED VIEW [IF EXISTS] / Database::drop_view\nChecks dependent views and 6C view slots, logs new catalog omitting view + view_retention,\nunregisters under checkpoint_gate.read() -> commit_ddl_gate.write(), joins async worker,\nwaits for WAL sync, releases pins & disables unshared tables in CDC, reclaims sealed segments & view files"]

    REOPEN["Close & Reopen Database\nReplan each view in the catalog, open its checkpoint runs,\nreplay the CDC frames after the checkpoint"]

    CREATE --> LIVE
    LIVE -- "committed write (Sync)" --> COMMIT
    COMMIT --> LIVE
    LIVE -- "committed write via CDC (Async)" --> ASYNC
    ASYNC --> LIVE
    LIVE -- "aborted write" --> ABORT
    ABORT --> LIVE
    LIVE --> DROP
    LIVE --> REOPEN
    REOPEN --> LIVE
```

Key behavioral details verified in [`db.rs`](../src/db/mod.rs) and [`view.rs`](../src/dbsp/view.rs):

- **Read-your-writes consistency (`Sync`):** Synchronous views swap their pre-prepared spine updates inside `CommitSlotGuard::finish_ok` under `commit_publish_state` in strict `commit_ts` order immediately after MVCC commit publication and CDC append. Retired `.spine` runs and evicted CDC handles are dropped strictly *after* releasing `commit_publish_state`.
- **Views that a commit cannot concern are not called:** If each scan of a table has a filter `column = constant`, a row with another value there cannot change the view. The circuit collects these conditions when it is lowered ([`scan_keys.rs`](../crates/fdb-query/src/dbsp/circuit/scan_keys.rs)). For each table, the registry has a map from a column and a value to the `Sync` views ([`readers.rs`](../src/dbsp/readers.rs)), and a commit looks up the values in its old and new rows. Whenever it is not certain that the filter discards a row without an error, the view is called.
- **Commits come before async refresh under memory pressure:** If preparing a synchronous view is refused memory while an async view exists, the commit pauses the async workers, waits up to one second for their current steps to end and prepares that view once more. Paused workers give back unapplied frames and replay them from the CDC log. Nothing is published before the retry. A second refusal still fails the commit.
- **Async refresh shares the spill budget:** A step refused by `exec.max_spill_bytes` publishes nothing. While session temporary tables, spilling queries or other views hold part of the budget, the worker replays the step once some of it is released. With no other holder, or when the step cannot fit beside the view's own runs, the view fails with `SpillLimitExceeded`.
- **Async refresh waits in a full database:** A step refused with `Error::DatabaseFull` publishes nothing either. The worker tries again until there is room. It may use a part of the [reserve](OPERATIONS.md#a-full-database), because the CDC log cannot go before the view has applied it.
- **Panic safety:** `apply_views` runs inside `catch_unwind` after `*finished = true`, so a panic during view application never undoes an already-committed transaction and never poisons `commit_publish_state`.
- **Schema evolution safety:** `DbspCircuit`'s `Scan` operators bind explicit column indices and defaults at creation time, so later `ALTER TABLE ADD COLUMN` operations widen base-table deltas while existing views continue projecting their original columns cleanly.
- **Drop protection:** `Database::drop_table` checks `self.views.has_views_for_table(table_id)` and `Database::drop_view` checks for dependent materialized views, rejecting either with `Error::SqlExec`.

---

A synchronous seed samples the publication frontier after all synchronous swaps, including commits with no matching upstream delta. It merges base and upstream changes at the same commit timestamp. During base-table bootstrap, `bootstrap_view_circuit` ephemerally inspects live secondary and primary indexes (including bounded `IN` / `OR` lists from row-level rights predicates) and reads only matching `RowId`s when an index beats a full PAX scan, without storing any index dependency in the persistent circuit; `ViewSeedStats::index_seeded_scans` and `ViewSeedStats::full_seeded_scans` count both paths. The private circuit admits frame decoding, retained data, table bookkeeping and concatenation through prepare. Under pressure it can prepare a smaller prefix of complete commits and rewind to the first unapplied frame. An oversized commit fails before registration. A tail found at registration is replayed at once under the gate when it fits one burst: at most 256 commits and an eighth of the memory limit, capped at 4 MiB. A longer tail sends the seed back outside the gates for as long as each round shrinks the lag by a quarter. If writers keep pace for two rounds, the rest of the tail is replayed under the gate in bounded bursts. `ViewSeedStats` reports the lag in commits and log bytes, and `max_gate_time`, the longest single hold of the write gate.

If an upstream queue expires, history is lost or the gated replay is refused memory, a healthy log allows one fresh off-gate snapshot. Persistent discontinuity, repeated refusal, degraded recording or insufficient space for upstream enrollment can still force a **full scan under the write gate**. Writers can stall for that scan.

If the view has a [time limit](SQL.md#limit-the-time-of-a-view), each piece of work under the gate has the same limit. A replay of the tail that is stopped goes on outside the gate and is tried again. The third time, and for a stopped scan at once, the creation fails with `ViewTooSlow`. `ViewSeedStats::gated_timeouts` counts them.

The seed retains direct dependencies and rechecks registration identities before publication.

A flush queues with exact writers before waiting for existing reservations. New optimistic writers cannot overtake the queue. DROP binds removal intent to a single registration after checking dependents. Commit preparation may skip that registration. Other cancellation errors propagate before WAL.

## Keep views across restarts

`CREATE MATERIALIZED VIEW` and `DROP MATERIALIZED VIEW` are durable when they return, without a database checkpoint. The catalog stores the text, the output names, and the schema version and column count of every table it reads.

A **checkpoint** holds the contents of every spine in the view's circuit at one commit: the output and all operator state. The first one is written while the view is created. Later ones come from:

- `Database::checkpoint_view(name)`, for one view. It returns the commit the checkpoint covers. An async view is saved at what its worker has applied, without waiting for the latest commit.
- `Database::checkpoint()` and SQL `CHECKPOINT`, for all views, before the WAL is reset. If a view cannot be saved, the call fails and the WAL stays as it was. An exception is a [full database](OPERATIONS.md#a-full-database): the view keeps its last checkpoint, and the call goes on.
- A background thread, once the CDC log has grown by `ExecutionConfig::view_checkpoint_delta_bytes` (64 MiB by default, `0` disables it).

Commits stop only while the immutable run lists are copied. Writing the files happens outside all commit locks. A checkpoint writes the full contents of every spine that changed since the last one and reuses the files of the others. For a large view with constant small changes the threshold therefore sets the write amplification. Closing the database does not checkpoint.

**Dependent views.** Checkpointing a sync view includes all sync views that read from it, at the same commit. They are published children first, so a parent's checkpoint is never newer than a child's. Async views read only base tables and are saved on their own.

**Opening.** `Database::open` plans each view again from its saved text and columns. Statistics, indexes and columns added since do not affect the plan. It opens the checkpoint's runs, which reads only their metadata, and applies the CDC frames after the checkpoint:

- Sync views are up to date when `open` returns. The replay happens inside `open`, one commit at a time. In a local sample with two views it took about 1 ms per commit of 10 rows, so a long tail of small commits can take longer than computing the views again. Checkpoint more often if that matters.
- Async workers read their frames in the background. Use `wait_for_view_commit_ts` as usual.

The base tables are not read, so vacuuming them does not matter. The CDC log records and pins only each view's transitive source tables (automatically disabling any unshared source table when the view is dropped, and recording nothing for constant views). This is the cost of an old checkpoint: the log cannot release the history of those source tables after it. Subscriptions opened with `open_view_cdc_reader` after a restart start there and never report replayed changes.

A view is computed from its tables again, at the latest commit, when

- it has no checkpoint yet, because the process ended before the first one was written
- the history for one of its transitive source tables after the checkpoint was evicted by retention (`max_retention_bytes` or `max_retention_secs`) or lost (missing history on one table reseeds only views depending on that table)
- committed changes in the WAL could not be moved to the CDC log during this open
- a sync view it reads from was computed again at a later commit than its own checkpoint

`DatabaseStats::view_recovery` counts restored views, replayed frames, these four reasons and the rows scanned for them. A damaged checkpoint is not one of the reasons: `open` fails with `Error::ViewCheckpointCorrupt` and changes nothing. See [Operations](OPERATIONS.md#restore-or-rebuild-a-materialized-view).

### Views that are not kept

A view created with `IN MEMORY` takes no part in any of this. Its spines keep their runs in memory
that only this view uses, and merge them there instead of writing `.spine` files. No checkpoint is
written, and `REFRESH SYNC` views need no CDC history: a transaction keeps its changes until the
commit has applied them.

### Stop a view that takes too long

Everything that computes the changes of a view polls a flag. [`dbsp/step.rs`](../src/dbsp/step.rs) is the only place that sets and clears it, for one of three reasons:

- **The view is dropped or the database closes.** The flag stays set.
- **The view has used up its [time limit](SQL.md#limit-the-time-of-a-view).** The end of the step clears the flag, so a view whose commit fails can go on. The end of a creation, for which commits wait, counts as a step.
- **The statement was [cancelled](RUST_API.md#cancel-a-statement).** The commit fails, no view is evicted, and the end of the step clears the flag.

The exact path uses one flag per view, which all its operators and spines share, because only one exact step runs at a time. Several commits can be on the fast path at once, so each has its own flag, and `DROP` sets all of them.

The thread `fdb-view-steps` measures the steps. It starts with the first view that has a time limit, reads the CPU clock of the committing thread, and sleeps until the limit could be reached. Without a running step it does not wake up. Commits of views without a limit do none of this.

A loop that can run for more than a few milliseconds has to look at the flag. Encoding keys, sorting, copying batches and evaluating expressions get no flag passed. They use [`exec/stop.rs`](../crates/fdb-query/src/exec/stop.rs), which finds the flag of the current step through the thread.

The runs are merged in levels, like those on disk. The largest run is left out as long as it is larger
than all others together, so a few changes never rewrite the contents of a view. Once the others hold
more than half of its size, everything is merged into one run in a single commit. The smaller merges
of all views share a budget of 512 KiB per commit. What does not fit waits for a later commit, unless a
spine has 24 runs or more. Merges of the first level and those of up to 16 KiB never wait.

If a commit cannot prepare its change to such a view within the limit, the
view's runs are merged and the change is prepared once more. If that fails too, or if the query of
the view fails, the view is evicted as part of the commit, together with the in-memory views that
read it. Errors of storage, such as reading the changes of a durable view, still fail the commit. See
[In-memory views](SQL.md#in-memory-views).

### Replicate a view

`create_view_cdc_slot_with_snapshot` copies a view to another system and keeps the copy current across restarts and disconnections. See [durable view subscriptions](CDC.md#durable-view-subscriptions) for the API and the consumer's duties. For the view this means:

- Its output is written to `views/v_<id>/cdc/` by one background thread per view, once for all slots.
- While a usable slot exists, a checkpoint is published only when the output is durable through the same commit. Otherwise a restart could not compute the missing output. A writer that cannot write, for example on a full disk, therefore makes `CHECKPOINT` of the view fail, and the WAL and the CDC log keep their history.
- If live repair detects a damaged checkpoint, lost input history or a base frame that cannot fit even with the whole memory budget, the writer durably expires affected slots. Checkpoints can then proceed. Temporary memory pressure and I/O failures keep the fence in place.
- `Database::open` continues the output log where it ended, and computes only the rest. If a view has to be computed from its tables again, changes are lost, and the slots that missed them expire first.
- An async view normally combines commits that queue up while its worker is busy. With a usable slot it applies them one by one, so it can fall behind a fast writer. Check `view_cdc_stats`, use a sync view, or drop the slot.

An async view whose worker failed, for example on integer overflow, keeps its last checkpoint and fails again at the same commit after a reopen. Until it is dropped, it holds back CDC retention.

## Use materialized views from Rust and SQL

### Rust API example ([`view.rs`](../src/dbsp/view.rs), [`db.rs`](../src/db/mod.rs))

```rust
use fdb::{ColumnDef, DataType, Database, DbConfig, Value, ViewRefreshMode};

let db = Database::open("/path/to/db", DbConfig::default())?;
let sales = db.create_table(
    "sales",
    vec![
        ColumnDef::new("dept", DataType::VarChar, false),
        ColumnDef::new("amount", DataType::Int64, true),
        ColumnDef::new("active", DataType::Bool, false),
    ],
)?;

// Create and seed a live spine-backed MaterializedView (also queryable via SQL)
let view = db.create_materialized_view(
    "active_dept_stats",
    "SELECT dept, COUNT(*), COUNT(amount), SUM(amount), AVG(amount), MIN(amount), MAX(amount) \
     FROM sales WHERE active = true GROUP BY dept",
    ViewRefreshMode::Sync,
)?;

let mut txn = db.begin_txn();
let r1 = txn.insert(
    sales,
    vec![Value::VarChar("eng".into()), Value::Int64(100), Value::Bool(true)],
)?;
txn.insert(
    sales,
    vec![Value::VarChar("eng".into()), Value::Int64(250), Value::Bool(true)],
)?;
txn.commit()?;

// Lock-free snapshot + incremental delta inspection
assert_eq!(view.materialize_rows()?.len(), 1);
assert_eq!(view.steps(), 1);

let mut txn = db.begin_txn();
txn.delete(sales, r1)?;
txn.commit()?;

assert_eq!(view.steps(), 2);
// last_delta() holds (-1, old_agg_row) and (+1, new_agg_row)
assert!(view.last_delta().is_some());
```

Key `Database` methods ([`db.rs`](../src/db/mod.rs)):
- `create_materialized_view(name, sql_query, refresh_mode) -> Result<Arc<MaterializedView>>`
- `get_view(name) -> Option<Arc<MaterializedView>>`, `list_views() -> Vec<String>`, `drop_view(name) -> Result<bool>`
- `view_applied_commit_ts(name) -> Result<u64>`, `wait_for_view_commit_ts(name, target_ts, timeout) -> Result<bool>`
- `open_view_cdc_reader(name) -> Result<CdcReader>`, `open_view_cdc_reader_with_snapshot(name) -> Result<(CdcReader, SpineSnapshot)>` for changes while the process runs. [`SqlSession`](RUST_API.md#follow-a-view-with-the-rights-of-a-user) has the same for a user
- `create_view_cdc_slot_with_snapshot(slot, name)` and [others](CDC.md#durable-view-subscriptions) for changes across restarts

### Accepted and rejected SQL shapes ([`views.rs`](../src/sql/views.rs), [`circuit.rs`](../crates/fdb-query/src/dbsp/circuit/mod.rs))

`CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> [(column, ...)] [REFRESH SYNC | ASYNC] AS <query>` must run outside an explicit `BEGIN` transaction block. Any query whose optimized `PlanGraph` contains no `DbspCompat::BatchOnly` nodes is accepted (including projections, filters, expressions, `DISTINCT`, multi-way `INNER`/`CROSS`/`LEFT`/`RIGHT`/`FULL`/`SEMI`/`ANTI` joins, `LATERAL` table functions, `GROUP BY` + `HAVING` + aggregates including `DISTINCT`, `FILTER` and `SUM(UINT64)`, `WINDOW` functions, `ORDER BY ... LIMIT K [OFFSET M]`, `UNION`/`INTERSECT`/`EXCEPT` with or without `ALL`, `WITH` CTEs, recursion without `USING KEY`, and views over views).

Non-incremental shapes are rejected with `Error::ViewNotIncremental`:
- Unbounded `ORDER BY` without `LIMIT`, or `OFFSET` without `LIMIT`
- `_row_id` references or positional query parameters (`$1`)
- Un-decorrelated `Apply`, scalar subqueries (`Join(Single)`), or expression-position mark joins (`Join(Mark)`)
- ASOF equality comparisons requiring deferred cross-family evaluation
- `MODE`
- Keyed recursion (`USING KEY`)
- `random()` and `setseed()`
- `REFRESH SYNC` view depending on a `REFRESH ASYNC` view

Use `EXPLAIN DBSP <sql>` to inspect the compiled `DbspCircuit` topology or verify incrementalizability before creating a view.

---

## Walk through a worked numeric retraction in `GroupBy`

This walkthrough traces every internal `GroupEntry` mutation and output Z-set delta produced by `IncrementalGroupBy` ([`operator.rs`](../crates/fdb-query/src/dbsp/operator.rs)) for the following table and materialized view:

```sql
CREATE TABLE sales (
    id BIGINT NOT NULL,
    dept VARCHAR NOT NULL,
    amount BIGINT,
    active BOOL NOT NULL
);

CREATE MATERIALIZED VIEW active_dept_stats AS
SELECT
    dept,
    COUNT(*) AS cnt,
    COUNT(amount) AS non_null_cnt,
    SUM(amount) AS total,
    AVG(amount) AS avg_amt,
    MIN(amount) AS lo,
    MAX(amount) AS hi
FROM sales
WHERE active = true
GROUP BY dept;
```

### Step 1: Initial inserts (duplicate `MIN`, all-`NULL` group, and filtered row)

```sql
INSERT INTO sales VALUES
    (1, 'eng', 100, true),
    (2, 'eng', 250, true),
    (3, 'eng', 100, true),
    (4, 'ops', NULL, true),
    (5, 'eng', 999, false);
```

1. **Vectorized pre-filter (`WHERE active = true`):** Row `(5, 'eng', 999, false)` is dropped by `ArrowZSetBatch::filter_by_predicate` before `IncrementalGroupBy` runs. Four rows reach the operator, each with weight `+1`.
2. **Internal `groups` state after Step 1:**
   - Group `['eng']`: `total_weight = 3`, `Count = 3`, `CountNonNull = 3`, `SumI64 = 450`, `AvgF64 = (int_sum: 450, float_sum: 0.0, non_null_weight: 3)`, `Min.multiset = {100: 2, 250: 1}`, `Max.multiset = {100: 2, 250: 1}`.
   - Group `['ops']`: `total_weight = 1`, `Count = 1`, `CountNonNull = 0`, `SumI64 = 0`, `AvgF64 = (int_sum: 0, float_sum: 0.0, non_null_weight: 0)`, `Min.multiset = {}`, `Max.multiset = {}`.
3. **Output Z-set delta (`view.last_delta()`):**
   - `(+1, ('eng', [3, 3, 450, 150.0, 100, 250]))`
   - `(+1, ('ops', [1, 0, 0, NULL, NULL, NULL]))` *(note: `SUM(amount)` is `0` on the all-`NULL` group, while `AVG`, `MIN`, `MAX` are `NULL`)*

### Step 2: `UPDATE` retracts the current `MAX` (`250 -> 150`)

```sql
UPDATE sales SET amount = 150 WHERE id = 2;
```

1. **Input Z-set delta after filter:** `(-1, (2, 'eng', 250, true))` and `(+1, (2, 'eng', 150, true))`. Group `['ops']` is never touched.
2. **`prepare_step` snapshots `old_outputs['eng']`:** `Some([3, 3, 450, 150.0, 100, 250])`.
3. **`apply_step` folds both delta rows into `groups['eng']`:**
   - `total_weight`: $3 + (-1) + (+1) = 3$.
   - `Count`: $3 - 1 + 1 = 3$; `CountNonNull`: $3 - 1 + 1 = 3$.
   - `SumI64`: $450 + 250(-1) + 150(+1) = 350$.
   - `AvgF64`: `int_sum = 350`, `non_null_weight = 3` $\implies 350 / 3 \approx 116.66666666666667$.
   - `Min`/`Max` multisets: key `250` transitions $1 + (-1) = 0$ and is **removed** from the `BTreeMap`; key `150` is inserted with weight `+1` $\implies \{100: 2, 150: 1\}$. Reading `Max` via `iter().rev().find(|(_, &w)| w > 0)` immediately returns `150` in $O(\log |U_g|)$ without rescanning `sales`.
4. **Output Z-set delta (`view.last_delta()`):**
   - `(-1, ('eng', [3, 3, 450, 150.0, 100, 250]))`
   - `(+1, ('eng', [3, 3, 350, 116.66666666666667, 100, 150]))`

### Step 3: `DELETE` one duplicate `MIN` row (`id = 1`, `amount = 100`)

```sql
DELETE FROM sales WHERE id = 1;
```

1. **Input delta:** `(-1, (1, 'eng', 100, true))`.
2. **`groups['eng']` update:**
   - `total_weight`: $3 - 1 = 2$; `Count = 2`; `CountNonNull = 2`.
   - `SumI64`: $350 - 100 = 250$; `AvgF64`: $250 / 2 = 125.0$.
   - `Min`/`Max` multisets: key `100` drops from $2 \to 1$ (remains present!) $\implies \{100: 1, 150: 1\}$, so `MIN` **stays `100`** and `MAX` stays `150`.
3. **Output Z-set delta:**
   - `(-1, ('eng', [3, 3, 350, 116.66666666666667, 100, 150]))`
   - `(+1, ('eng', [2, 2, 250, 125.0, 100, 150]))`

### Step 4: `DELETE` the second `100` row (`id = 3`) — `MIN` advances to `150`

```sql
DELETE FROM sales WHERE id = 3;
```

1. **Input delta:** `(-1, (3, 'eng', 100, true))`.
2. **`groups['eng']` update:**
   - `total_weight`: $2 - 1 = 1$; `Count = 1`; `CountNonNull = 1`.
   - `SumI64`: $250 - 100 = 150$; `AvgF64`: $150 / 1 = 150.0$.
   - `Min`/`Max` multisets: key `100` transitions $1 - 1 = 0$ and is **removed** $\implies \{150: 1\}$, exposing `MIN = 150` in $O(\log |U_g|)$.
3. **Output Z-set delta:**
   - `(-1, ('eng', [2, 2, 250, 125.0, 100, 150]))`
   - `(+1, ('eng', [1, 1, 150, 150.0, 150, 150]))`

### Step 5: `DELETE` the final `'eng'` row (`id = 2`) — group vanishing

```sql
DELETE FROM sales WHERE id = 2;
```

1. **Input delta:** `(-1, (2, 'eng', 150, true))`.
2. **`groups['eng']` update:** `total_weight` reaches $1 - 1 = 0$. In `IncrementalGroupBy::apply_step`, `total_weight == 0` triggers `self.groups.remove(&key)` and produces `new_val = None`.
3. **Output Z-set delta (retraction only, no `+1`):**
   - `(-1, ('eng', [1, 1, 150, 150.0, 150, 150]))`
4. **Final `SELECT * FROM active_dept_stats ORDER BY dept;`:**

```text
+------+-----+--------------+-------+---------+------+------+
| dept | cnt | non_null_cnt | total | avg_amt | lo   | hi   |
+------+-----+--------------+-------+---------+------+------+
| ops  | 1   | 0            | 0     | NULL    | NULL | NULL |
+------+-----+--------------+-------+---------+------+------+
(1 row(s))
```

---

## Run a view without a database

[`LocalView`](../crates/fdb-query/src/local.rs) runs the same `DbspCircuit` over rows that an app passes. Both kinds of views get their circuit from [`view_plan.rs`](../crates/fdb-query/src/dbsp/view_plan.rs), so they accept the same SQL and their plans are the same.

| | `MaterializedView` | `LocalView` |
| --- | --- | --- |
| Changes come from | Commits | `apply` |
| State | In memory and in files, or only in memory | Only in memory, in a pool of its own |
| A step does not fit into memory | The state is merged, then the commit fails or an in-memory view is evicted | The state is merged, then `apply` fails and the view stays as it was |
| Parameters | None | `$1` and so on, as values that a view keeps |
| Merging | All views share what one commit may merge | Each view has as much for each `apply` |

With the same limit, both have room for about the same number of changes. [RUST_API.md](RUST_API.md#views-without-a-database-localrs) shows how to use it.

## Related documentation

- [CDC.md](CDC.md) — Commit-time Z-set delta consolidation, `.clog` segments, durable slots, and crash-safe consumers.
- [SQL.md](SQL.md) — Full SQL reference including `CREATE / DROP MATERIALIZED VIEW`, `SHOW TABLES`, and `DESCRIBE`.
- [SQL_INTERNALS.md](SQL_INTERNALS.md) — Binder, logical IR, and optimizer internals.
- [EXECUTION.md](EXECUTION.md) — Vectorized Arrow pipelines, memory budgets, and out-of-core `.run` spill files.
- [STORAGE_FORMAT.md](STORAGE_FORMAT.md) — `ColumnarBlock`, `.clog`, `.run`, and `CatalogData` on-disk layouts.
- [ARCHITECTURE.md](ARCHITECTURE.md) — Where the DBSP engine fits in `fdb`'s layered architecture.


## Recursive and temporal maintenance

Incremental views support recursive CTEs with any number of anchors and steps, steps that read the CTE more than once (non-linear recursion), and mutually recursive groups. A step may keep the CTE on the preserved side of a `LEFT JOIN` or test it with `EXISTS` and `NOT EXISTS`. The anchors are evaluated as one union. Keyed iteration (`USING KEY`) raises `Error::ViewNotIncremental`, including for `EXPLAIN DBSP`. A keyed replacement can invalidate earlier derivations. The batch state index does not track those dependencies. A recursion that depends on an outer row through `LATERAL` is maintained as one recursion over all outer rows. Maintenance uses the database round limit and preserves its error kind, count and limit when reporting a terminal failure.

The [fixed point](../crates/fdb-query/src/dbsp/ops/fixed_point.rs) keeps, for each member of the group, round-keyed candidate counts, including suppressed discoveries. UNION also indexes discovery rounds. Removing a bridge revisits exclusions at later rounds so unsupported cycles disappear. Only the consolidated outer change reaches readers.

For a band, probe the left delta against old right state and the right delta against new left state. Consolidate transient pairs before checking fallible predicates. For ASOF, evaluate the left delta against old winners and apply winner changes to new left rows. The earlier next live timestamp from the two timelines ends each changed interval. The two traces use the ordinary join checkpoint slots.

Finite rolling frames merge affected centers in partition order and seek additional context. For a frame from `c - P` through `c + Q`, an edit at `t` affects centers from `t - Q` through `t + P`. Only those centers contribute to the old and new difference. Nonlocal groups replay the partition. [Event-time reclamation](OPERATIONS.md#event-time-floors) touches auxiliary traces only.

### Native scalar functions in incremental views

Only `IMMUTABLE` native scalar functions are permitted in materialized views and `LocalView`s (checked before optimization so dead branches and unused CTEs are also rejected with `Error::ViewNotIncremental`).

- **Operator coverage and minimal evaluation:** Native calls work across filters, projections, joins, temporal band/`ASOF` joins, grouping/aggregates/aggregate `FILTER`, `DISTINCT`, `TopK`, windows, and linear recursive CTEs. Fixed-width projections size columns from types without a row-0 probe; joins promote immutable native equality keys so only changed rows and matching pairs evaluate; `TopK` and `Window` carry computed values in state so unchanged rows are never re-evaluated.
- **Immutability contract:** Incremental maintenance retracts an updated or deleted row by re-evaluating the view expression on the old row values. Because `fdb` cannot prove purity of arbitrary machine code, **violating `IMMUTABLE` (returning different outputs for the same inputs across calls or restarts) can produce mismatched retractions and corrupt view state**, requiring the affected views to be dropped and recreated.
- **Execution context and retry:** Stored views execute native functions under their creator's principal (`EXECUTE` right), preserved through async inlining, nested views, and parameterized views. Before a commit step, relevant idle workers are pre-woken, and single-call views signal `last_use`. Immutable view calls perform at most **one batch-boundary retry** in a fresh worker on `UdfFailure::Crash` or per-part `Timeout` before any results reach operators (never retrying row errors, invalid outputs, launch refusals, cancellations, or exhausted step budgets).
- **Failure outcomes and step time limits:** On final failure during normal operation, a durable `REFRESH SYNC` view fails the entire commit before durable publication; an `IN MEMORY` view is evicted (`Error::ViewEvicted`, published only if the commit succeeds); a durable `REFRESH ASYNC` view halts its maintenance worker and surfaces its typed error to readers; and a `LocalView` returns the error with its previous state intact. For in-memory views with `limit_step_ms` (or per-user caps), `StepTimer` accounts for blocked UDF wait time (pool queue, throttle backoff, startup, and response waits) without double-counting host polling spins and can expire a view while blocked.
- **Independent recovery and blocked views:** On `Database::open`, UP-21 rights/creator checks run before UDF availability checks. If `udf.enabled = false`, affected views and their dependents are marked blocked for that open without launching workers or persisting a failure flag; reopening with `udf.enabled = true` lets them catch up. If a native function fails, is missing, or cannot start during replay or reseed, the failing view and its descendants are isolated, recorded in the catalog's reserved blocked-view flags, and kept unreadable while healthy siblings recover normally and writes to affected base tables fail with `Error::ViewBlocked` until the host drops the blocked views in dependency order. Unrelated catalog, checkpoint, WAL, CDC, or I/O corruption remains fatal on open.
