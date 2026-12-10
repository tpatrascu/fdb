# DBSP Z-Sets and Incremental Materialized Views (`src/dbsp/`)

`fdb` implements **DBSP (Database Stream Processor)** Z-sets ([Budiu et al., VLDB 2023](https://www.vldb.org/pvldb/vol16/p1601-budiu.pdf)) in [`src/dbsp/`](../src/dbsp/) as **Layer 3** on top of purely relational PAX storage (Layer 1) and the commit-ordered logical Z-set CDC stream (Layer 2). Base-table leaves carry no per-slot weight column; instead, each commit consolidates row mutations into pure Z-set deltas (`ArrowZSetBatch`) and applies them in strict `commit_ts` order to live in-memory materialized views (`DistinctView`, `GroupByView`, `JoinView`) in $O(|\Delta|)$ work per touched key.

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

Z-sets form an **Abelian group** (`AbelianGroup` in [`mod.rs`](../src/dbsp/mod.rs)) under pointwise addition: $(A + B) + C = A + (B + C)$, $A + B = B + A$, $A + 0 = A$, and $A + (-A) = 0$.

### Concrete representations ([`zset.rs`](../src/dbsp/zset.rs))

| Type | Backing structure | Zero-weight invariant | Primary role |
| --- | --- | --- | --- |
| `ZSet<K>` | `BTreeMap<K, i64>` (`Weight = i64`) | Enforced by `ZSet::insert` (removes entry on `new_w == 0`) | Algebraic multiset / delta over totally ordered keys (`OrdValue`, `RowTuple`, tuples). Implements `AbelianGroup`, `distinct`, `filter`, `map`, `flat_map`, `index_by`. |
| `IndexedZSet<K, V>` | `BTreeMap<K, ZSet<V>>` | Enforced by `IndexedZSet::insert` (removes inner group when empty) | Key-partitioned Z-set powering $O(\min(|A|, |B|) \log \max)$ `equi_join` in `IncrementalJoin`. Implements `AbelianGroup`. |
| `ArrowZSetBatch` | `{ batch: RecordBatch, weights: Int64Array }` | Not enforced structurally; `to_zset` / `collect_indexed_weights` skip `0` and cancel opposing weights | Columnar Arrow representation for commit deltas and snapshot seeding (`from_unweighted`, `from_weighted_rows`), zero-copy `project`, vectorized `filter_by_predicate` (`arrow_select::filter`), and `scale` / `neg`. |

**Total ordering of values (`OrdValue` in [`types.rs`](../src/types.rs)):** `RowTuple` is `Vec<OrdValue>`. `OrdValue` defines a total order across all `Value` variants using IEEE-754 `f32::total_cmp` / `f64::total_cmp` (so `-0.0 < +0.0` and `NaN` values order deterministically by bit pattern) and exact `Value::Null == Value::Null` equality.

---

## Compare per-operator state and complexity

Every operator in [`operator.rs`](../src/dbsp/operator.rs) and live view wrapper in [`view.rs`](../src/dbsp/view.rs) stores its state in memory. Let:

- $|\Delta|$ = number of rows/entries in the input delta batch,
- $|U|$ = number of distinct non-zero keys in an operator's integrated state,
- $|G|$ = number of active groups in `IncrementalGroupBy`,
- $|U_g|$ = number of distinct non-null values in group $g$ for a `Min` or `Max` aggregate,
- $|L|, |R|$ = total entries in the left and right `IndexedZSet` states of `IncrementalJoin` (with $|L_K|, |R_K|$ distinct join keys and $|L_k|, |R_k|$ rows matching key $k$),
- $|O|$ = number of distinct output rows emitted in the current step.

### Stream and relational operators ([`operator.rs`](../src/dbsp/operator.rs))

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

### Per-aggregate accumulator state in `IncrementalGroupBy` (`AggAcc` in [`operator.rs`](../src/dbsp/operator.rs))

| `AggSpec` | Backing accumulator (`AggAcc`) | Space per group | Per-row update | Output `AggValue` & edge-case behavior |
| --- | --- | --- | --- | --- |
| `Count` | `i128` | $O(1)$ (16 B) | $O(1)$ (`*c += w`) | `AggValue::Count(i64)` — checked `i64::try_from`, errors with `COUNT overflow` if out of `i64` range. |
| `CountNonNull { col }` | `i128` | $O(1)$ (16 B) | $O(1)$ (skips `Value::Null`) | `AggValue::Count(i64)` — checked `i64::try_from`. |
| `SumI64 { col }` | `arrow_buffer::i256` | $O(1)$ (32 B) | $O(1)$ (`Int32`/`Int64`: `*sum += v * w`) | `AggValue::SumI64(i64)` — exact `i256` intermediate, checked `i64` output (`SUM(INT64) overflow`). **Note:** does not track non-null count, so a live group whose rows all have `NULL` yields `0` rather than `NULL`. |
| `SumF64 { col }` | `f64` | $O(1)$ (8 B) | $O(1)$ (`Float64`/`Float32`/`Int64`: `*sum += v * w`) | `AggValue::SumF64(OrdValue(Float64))` — yields `0.0` on all-`NULL` groups. **Retraction caveat:** floating-point addition/subtraction is non-associative, so adding and later retracting large values can leave IEEE-754 rounding drift, and adding/retracting `NaN` or `±Inf` produces `NaN`. |
| `AvgF64 { col }` | `int_sum: i256`, `float_sum: f64`, `non_null_weight: i128` | $O(1)$ (56 B) | $O(1)$ (`Int32`/`Int64`/`UInt64` → `int_sum`; `Float32`/`Float64` → `float_sum`) | `AggValue::AvgF64(Option<OrdValue>)` — returns `None` (`NULL`) when `non_null_weight <= 0`, else `(int_sum + float_sum) / non_null_weight`. Integer columns are exact under retraction. |
| `Min { col }` | `multiset: BTreeMap<OrdValue, i128>` | $O(\|U_g\|)$ | $O(\log \|U_g\|)$ (ignores `NULL`; removes entry at `0`) | `AggValue::Min(Option<OrdValue>)` — first entry with `weight > 0` ($O(1)$ amortized when all weights $> 0$, $O(\|U_g\|)$ worst case if negative weights exist); `None` (`NULL`) if none. |
| `Max { col }` | `multiset: BTreeMap<OrdValue, i128>` | $O(\|U_g\|)$ | $O(\log \|U_g\|)$ (ignores `NULL`; removes entry at `0`) | `AggValue::Max(Option<OrdValue>)` — last entry with `weight > 0` (`iter().rev().find(...)`); `None` (`NULL`) if none. |

### Live view wrapper state ([`view.rs`](../src/dbsp/view.rs))

| View | Extra state beyond inner operator | Concurrency & overflow control |
| --- | --- | --- |
| `DistinctView` | `last_delta: ZSet<RowTuple>`, `steps: u64`, `predicate`, `projection` / `full_projection` (captures schema width at creation) | Single `RwLock<DistinctViewState>`; `prepare_delta` runs lock-free before acquiring write lock in Stage 3. |
| `GroupByView` | `last_delta: ZSet<(RowTuple, Vec<AggValue>)>`, `steps: u64`, `GroupByReservationState { in_flight, reserved_pos: Vec<i256>, reserved_neg: Vec<i256> }` | Lock order `reservations -> inner`. Under group commit, `try_reserve_for_group_commit` reserves worst-case `i256` headroom across all in-flight transactions without holding `inner` across WAL `fdatasync`, falling back to serialized exact `prepare_batches` (`Database::view_fallback_lock`) only near `i64::MIN`/`i64::MAX`. |
| `JoinView` | `materialized: ZSet<(OrdValue, RowTuple, RowTuple)>` (full materialized join output, adding $O(\|L \bowtie R\|)$ memory!), `last_delta`, `steps: u64`, `source_projections`, optional `map_key: JoinKeyTransform`, `JoinReservations { current: [u128; 2], pending: [u128; 2], in_flight }` | Lock order `reservations -> inner`. `try_reserve` bounds total absolute weight mass $(L_{\text{cur}} + L_{\text{pend}} + L_\Delta) \cdot (R_{\text{cur}} + R_{\text{pend}} + R_\Delta) \le \text{i64::MAX}$ so concurrent group commits skip per-row `i256` checking; falls back to `prepare_exact` + `checked_delta` near `i64::MAX`. SQL joins install `sql_join_key` (drops `NULL` keys and canonicalizes numeric types via `SqlNumber`) or `sql_timestamp_join_key`. |

---

## Check spine and durable run status

**`src/dbsp/` currently has no spine or on-disk durable run implementation.** All operator state (`ZSet`, `IndexedZSet`, `IncrementalDistinct`, `IncrementalJoin`, `IncrementalGroupBy`) and live views (`DistinctView`, `GroupByView`, `JoinView`) reside entirely in memory (`BTreeMap`s) inside `Database::views` (`ViewRegistry`) and are not persisted across database restarts.

However, several shared building blocks designed for future durable spines and async views already exist in adjacent modules:

| Component | Location | Current status in `fdb` |
| --- | --- | --- |
| `ExecutionConfig::spine_mem_budget_bytes` (`DEFAULT_SPINE_MEM_BUDGET_BYTES` = 32 MiB) & `ExecutionStats::spine_compactions` | [`src/exec/mod.rs`](../src/exec/mod.rs) | Validated (`> 0`) on `Database::open`, but not yet wired to `src/dbsp/`; `spine_compactions` is always `0` in SQL execution. |
| `ColumnarBlock` (`FLAG_HAS_WEIGHTS`, `FLAG_HAS_KEYS`) & `RunFileWriter` / `RunFileReader` | [`codec.rs`](../src/cdc/codec.rs), [`run_file.rs`](../src/exec/spill/run_file.rs) | Used today for ephemeral OLAP spill `.run` files (Format v1); future durable `.spine` files will require a format revision adding checksum coverage over the schema and sort descriptor (see [`run_file.rs`](../src/exec/spill/run_file.rs)). |
| `MergeCursor` with `MergeMode::ZSetConsolidate` | [`merge.rs`](../src/exec/spill/merge.rs) | Implemented and used by the spill/merge layer; ready to consolidate weighted sorted runs with zero-weight elimination. |
| `ViewCatalogEntry`, `CatalogData::views`, and `ViewRefreshMode::{Sync, Async}` | [`meta.rs`](../src/page/meta.rs), [`db.rs`](../src/db.rs) | Wire format exists on the catalog page and `Database` preserves `views_catalog` on `persist_catalog()`, but `register_*_view` does not write entries to `CatalogData::views` and `Database::open` does not restore views. |
| `CdcLog::update_view_watermark` / `remove_view_watermark` | [`log.rs`](../src/cdc/log.rs) | Pin hooks exist in `CdcLog::plan_gc` for future async views tailing `CdcReader`, but synchronous in-memory views do not register CDC watermarks. |

---

## Trace the materialized view lifecycle

The diagram below traces a view from registration through commit-time maintenance, querying, drop, and database reopen ([`db.rs`](../src/db.rs), [`view.rs`](../src/dbsp/view.rs)).

```mermaid
flowchart TB
    CREATE["Create & Populate\nDatabase::register_*_view / CREATE MATERIALIZED VIEW\n1. Acquire checkpoint_gate.read() + commit_ddl_gate.write()\n   (drains all in-flight commits)\n2. Validate table columns & ColumnPredicate;\n   capture schema projections (full_projection / source_projections)\n3. If latest_commit_ts() > 0: scan visible rows via\n   seed_view_zset_batches_locked -> ArrowZSetBatch::from_unweighted\n   and apply to the new view\n4. Arm monotonic delta_recording_armed latch\n5. Insert Arc view handle into Database::views (ViewRegistry)"]

    LIVE["Live State in ViewRegistry (RAM)\nQueryable via SELECT * FROM view_name or view.snapshot()\n(takes only view inner.read(), never blocked by WAL sync)\nProtected from DROP TABLE (Error::SqlExec);\nALTER TABLE ADD COLUMN allowed (views project captured cols)"]

    COMMIT["Maintain on Commit (TxnState::commit)\n1. Consolidate pending_deltas -> ArrowZSetBatch per TableId\n2. Fast path (group commit enabled): ViewRegistry::prepare_for_group_commit\n   reserves i64 headroom without holding view locks across WAL fdatasync\n   (Drop releases reservations automatically if WAL commit fails)\n   Fallback (near i64 bounds or group commit off): view_fallback_lock +\n   ViewRegistry::commit_deltas_with_publish\n3. Stage 3 (commit_publish_state, strict commit_ts order):\n   publish_commit -> cdc.append_committed -> apply_views() inside catch_unwind"]

    ABORT["Transaction Abort / Rollback\nDrops ReservedGroupByDelta / ReservedJoinDelta;\nview state is never mutated"]

    DROP["Drop\nDROP MATERIALIZED VIEW [IF EXISTS] / Database::drop_view\nAcquires commit_ddl_gate.write(), removes view from ViewRegistry;\nmemory freed once existing readers release Arc"]

    REOPEN["Close & Reopen Database\nDatabase::open starts with an empty ViewRegistry;\nviews are NOT persisted and must be re-registered"]

    CREATE --> LIVE
    LIVE -- "committed write on source table" --> COMMIT
    COMMIT --> LIVE
    LIVE -- "aborted write" --> ABORT
    ABORT --> LIVE
    LIVE --> DROP
    LIVE --> REOPEN
```

Key behavioral details verified in [`db.rs`](../src/db.rs) and [`view.rs`](../src/dbsp/view.rs):

- **Read-your-writes consistency:** Synchronous views are applied inside `CommitSlotGuard::finish_ok` under `commit_publish_state` in strict `commit_ts` order immediately after MVCC commit publication and CDC append. Any query starting after `commit()` returns observes the updated view.
- **Panic safety:** `apply_views()` runs inside `catch_unwind` after `*finished = true`, so a panic during view application never undoes an already-committed transaction and never poisons `commit_publish_state` (`next_publish_ts` still advances before unwinding resumes).
- **Schema evolution safety:** `DistinctView` records `full_projection = Some(0..n_cols)` when `projection` is `None`, and `JoinView` records `source_projections = Some([0..left_cols, 0..right_cols])` at registration time. Later `ALTER TABLE ADD COLUMN` operations widen base-table deltas, and existing views project back to their original columns cleanly.
- **Table drop protection:** `Database::drop_table` checks `self.views.has_views_for_table(table_id)` and rejects with `Error::SqlExec("cannot drop table '<name>' because materialized views depend on it")`.

---

## Use materialized views from Rust and SQL

### Rust API example ([`view.rs`](../src/dbsp/view.rs), [`db.rs`](../src/db.rs))

```rust
use fdb::{AggSpec, ColumnDef, ColumnPredicate, DataType, Database, DbConfig, Value};

let db = Database::open("/path/to/db", DbConfig::default())?;
let sales = db.create_table(
    "sales",
    vec![
        ColumnDef::new("dept", DataType::VarChar, false),
        ColumnDef::new("amount", DataType::Int64, true),
        ColumnDef::new("active", DataType::Bool, false),
    ],
)?;

// Register and seed a live GroupByView (also queryable via SQL as `SELECT * FROM active_dept_stats`)
let view = db.register_group_by_view(
    "active_dept_stats",
    sales,
    Some(ColumnPredicate::Eq {
        col: 2,
        value: Value::Bool(true),
    }),
    vec![0], // GROUP BY dept
    vec![
        AggSpec::Count,
        AggSpec::CountNonNull { col: 1 },
        AggSpec::SumI64 { col: 1 },
        AggSpec::AvgF64 { col: 1 },
        AggSpec::Min { col: 1 },
        AggSpec::Max { col: 1 },
    ],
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

// Instant snapshot + incremental delta inspection
assert_eq!(view.snapshot().len(), 1);
assert_eq!(view.steps(), 1);

let mut txn = db.begin_txn();
txn.delete(sales, r1)?;
txn.commit()?;

assert_eq!(view.steps(), 2);
// last_delta() holds (-1, old_agg_row) and (+1, new_agg_row)
assert_eq!(view.last_delta().len(), 2);
```

All three registration methods follow the same pattern on `Database` ([`db.rs`](../src/db.rs)):
- `register_distinct_view(name, table_id, predicate, projection) -> Result<Arc<DistinctView>>`
- `register_group_by_view(name, table_id, predicate, group_cols, specs) -> Result<Arc<GroupByView>>`
- `register_join_view(name, left_table_id, left_key_col, right_table_id, right_key_col) -> Result<Arc<JoinView>>`
- Inspection and removal: `get_view(name)`, `list_views()`, `drop_view(name) -> bool`.

### Accepted SQL shapes for `CREATE MATERIALIZED VIEW` ([`views.rs`](../src/sql/views.rs))

`CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> AS <select>` must run outside an explicit `BEGIN` transaction block. Both `DROP MATERIALIZED VIEW [IF EXISTS] <name>` and `DROP VIEW [IF EXISTS] <name>` remove a registered view ([`binder.rs`](../src/sql/binder.rs)).

| Target DBSP view | Accepted SQL query shape | Details & caveats |
| --- | --- | --- |
| `DistinctView` | `SELECT DISTINCT <plain_cols> FROM <base_table> [WHERE <simple_pred>]` | `<plain_cols>` must be plain user columns (or `*`, no expressions, no `_row_id`); column aliases are preserved. |
| `GroupByView` (grouped) | `SELECT <g1>, <g2>, ..., <agg1>, <agg2>, ... FROM <base_table> [WHERE <simple_pred>] GROUP BY <g1>, <g2>, ...` | All `GROUP BY` columns must be plain base-table columns and must appear **first** in `SELECT` in the **exact same order**, followed by zero or more aggregates (`COUNT(*)`, `COUNT(col)`, `SUM(col)`, `AVG(col)`, `MIN(col)`, `MAX(col)`) over plain user columns. `SUM` requires `INT32`, `INT64`, `FLOAT32`, or `FLOAT64`. |
| `GroupByView` (global ungrouped) | `SELECT <agg1>, <agg2>, ... FROM <base_table> [WHERE <simple_pred>]` | Because `BoundSelect::is_grouped()` is `has_aggregates \|\| !group_by.is_empty()` ([`binder.rs`](../src/sql/binder.rs)), global aggregates compile to `GroupByView` with `group_cols = []`. **Caveat:** when the table (or filtered subset) is empty, `GroupByView` prunes the empty group and returns **0 rows** instead of a single `(0, NULL, ...)` row. |
| `JoinView` | `SELECT * FROM <t1> [INNER] JOIN <t2> ON <t1>.<k1> = <t2>.<k2>` | Single `INNER JOIN` between two base tables (including self-joins `t AS a JOIN t AS b`), no `WHERE` / `GROUP BY` / `DISTINCT`, single equality predicate on non-system columns whose types match, are numeric-promotable, or are `TIMESTAMP`/`VARCHAR`. `SELECT` must output every user column of `t1` then `t2` in schema order (either `SELECT *` or explicit column list in exact order with optional aliases). `NULL` keys never match (`sql_join_key`). |

**Allowed `WHERE` predicates** (via `try_to_view_predicate` in [`expr.rs`](../src/sql/expr.rs)):
- Column-vs-constant comparisons: `=`, `!=` / `<>`, `<`, `<=`, `>`, `>=` (either `col OP const` or `const OP col`, where `const` has no column references and no `$1` parameters; constant expressions like `10 + 5` fold at create time).
- Null checks on a plain column: `col IS NULL`, `col IS NOT NULL`.
- Boolean combinators over allowed predicates: `AND`, `OR`.
- **Not** supported in `WHERE`: bare boolean column (`WHERE active` — write `WHERE active = true`), `NOT`, `BETWEEN`, `IN (...)`, `LIKE`, column-to-column comparisons (`a = b`), arithmetic on columns (`amount + 1 > 10`), subqueries, or `_row_id`.

### Rejected SQL shapes and exact error messages ([`binder.rs`](../src/sql/binder.rs), [`executor.rs`](../src/sql/executor.rs), [`views.rs`](../src/sql/views.rs))

| Rejected SQL shape / condition | Error variant & verbatim message |
| --- | --- |
| Non-materialized `CREATE VIEW v AS ...` | `Error::SqlPlan`: `"use CREATE MATERIALIZED VIEW to create a live DBSP view"` |
| Executed inside `BEGIN ...` transaction | `Error::SqlExec`: `"CREATE MATERIALIZED VIEW cannot be executed inside an explicit transaction block"` |
| View name collides with an existing base table | `Error::SqlPlan`: `"cannot create materialized view '<name>': a table with that name already exists"` |
| View name already exists (without `IF NOT EXISTS`) | `Error::SqlPlan`: `"materialized view '<name>' already exists"` |
| `WITH` CTE, `ORDER BY`, `LIMIT`, or `OFFSET` | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW does not support WITH, ORDER BY, LIMIT, or OFFSET"` |
| Set operations (`UNION`, `INTERSECT`, `EXCEPT`) | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW currently requires a single SELECT query"` |
| `HAVING` clause | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW does not support HAVING"` |
| Missing `FROM` clause (e.g. `SELECT 1`) | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW requires a FROM clause"` |
| Source is another materialized view | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW over another view '<vn>' is not yet supported"` |
| Source is a CTE or derived subquery | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW requires a base table source"` |
| `WHERE` references `_row_id` | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW WHERE clause cannot reference system columns"` |
| `WHERE` uses unsupported expression (`WHERE active`, `BETWEEN`, `IN`, `LIKE`, `NOT`, `a = b`, `$1`) | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW WHERE clause must use simple column comparisons (=, !=, <, <=, >, >=, IS [NOT] NULL, AND, OR)"` |
| `GROUP BY` item is an expression or `_row_id` | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW GROUP BY items must be plain base-table columns"` |
| `GROUP BY` columns listed in wrong order in `SELECT` | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW SELECT must list GROUP BY columns first in order, followed by aggregates"` |
| Aggregate listed before all `GROUP BY` columns (or `GROUP BY` column omitted before an aggregate) | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW SELECT must list all GROUP BY columns before aggregate functions"` |
| `GROUP BY` column omitted at end of `SELECT` (no aggregates after it) | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW SELECT must include every GROUP BY column"` |
| `DISTINCT` inside an aggregate (`COUNT(DISTINCT col)`) | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW does not support DISTINCT inside aggregate functions"` |
| `SUM` on non-int/non-float column (e.g. `VARCHAR`, `UINT64`, `BOOL`) | `Error::SqlPlan`: `"SUM in materialized view unsupported for type <TYPE>"` |
| Aggregate argument is an expression or `_row_id` (`SUM(amount + 1)`) | `Error::SqlPlan`: `"aggregate argument in CREATE MATERIALIZED VIEW must be a plain base-table column"` |
| Non-plain expression in `SELECT` of a `GROUP BY` view | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW with GROUP BY only supports plain group columns and COUNT/SUM/AVG/MIN/MAX"` |
| Expression or `_row_id` in `SELECT DISTINCT` | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW SELECT DISTINCT only supports plain base-table columns"` |
| Plain `SELECT col FROM t` (no `DISTINCT`, no `GROUP BY`/aggregates, no `JOIN`) | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW supports: (1) SELECT DISTINCT ..., (2) SELECT <group_cols>, <agg> GROUP BY ..., or (3) SELECT * FROM t1 JOIN t2 ON t1.k = t2.k"` |
| Multi-table join (`>= 2` joins), or join with `WHERE` / `GROUP BY` / `DISTINCT` | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW join supports a single INNER JOIN between two base tables without WHERE/GROUP BY/DISTINCT"` |
| Non-inner join (`LEFT`, `RIGHT`, `FULL`, `CROSS`) | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW join only supports INNER JOIN"` |
| Join source is a view / derived table / CTE | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW join requires base tables"` |
| Join missing `ON` clause | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW join requires an ON t1.col = t2.col clause"` |
| Join `ON` has multiple `AND` predicates | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW join requires a single equi-join key predicate (t1.k = t2.k)"` |
| Join `ON` uses non-equality operator (`<`, `!=`, etc.) | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW join ON clause must be an equality comparison"` |
| Join `ON` is not `col_a = col_b` (e.g. expression or literal) | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW join ON clause must be col_a = col_b"` |
| Join `ON` compares two columns from the same table | `Error::SqlPlan`: `"join ON clause must compare one column from the left table with one column from the right table"` |
| Join `ON` uses `_row_id` | `Error::SqlPlan`: `"join key cannot be a system column"` |
| Join `SELECT` projects a subset or reorders columns | `Error::SqlPlan`: `"CREATE MATERIALIZED VIEW join must select all source columns in order"` |
| Incompatible join key column types (e.g. `VARCHAR` vs `INT64`) | `Error::SqlPlan`: `"cannot join <LEFT_TYPE> and <RIGHT_TYPE> in a materialized view"` |

---

## Walk through a worked numeric retraction in `GroupBy`

This walkthrough traces every internal `GroupEntry` mutation and output Z-set delta produced by `IncrementalGroupBy` ([`operator.rs`](../src/dbsp/operator.rs)) for the following table and materialized view:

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

## Related documentation

- [CDC.md](CDC.md) — Commit-time Z-set delta consolidation, `.clog` segments, durable slots, and crash-safe consumers.
- [SQL.md](SQL.md) — Full SQL reference including `CREATE / DROP MATERIALIZED VIEW`, `SHOW TABLES`, and `DESCRIBE`.
- [SQL_INTERNALS.md](SQL_INTERNALS.md) — Binder, logical IR, and optimizer internals.
- [EXECUTION.md](EXECUTION.md) — Vectorized Arrow pipelines, memory budgets, and out-of-core `.run` spill files.
- [STORAGE_FORMAT.md](STORAGE_FORMAT.md) — `ColumnarBlock`, `.clog`, `.run`, and `CatalogData` on-disk layouts.
- [ARCHITECTURE.md](ARCHITECTURE.md) — Where the DBSP engine fits in `fdb`'s layered architecture.
