# DBSP Z-Sets & Incremental View Maintenance in `fdb`

`fdb` integrates **DBSP (Database Stream Processor)** Z-sets ([Budiu et al., VLDB 2023](https://www.vldb.org/pvldb/vol16/p1601-budiu.pdf)) natively into the WAL, the transaction commit path, the logical Z-set CDC log, and the Apache Arrow execution layer. Base-table storage itself stays purely relational: PAX leaves carry no Z-set weight column, and multiplicities exist only in the delta stream (see [§2](#2-three-layer-architecture--logical-z-set-cdc-integration)).

Instead of bolting on an external CDC pipeline, **every table in `fdb` is naturally a stream of Z-set deltas**, enabling $O(|\Delta|)$ incremental maintenance of filters, projections, distinct sets, group-by aggregations, and multi-table equi-joins directly inside the database.

---

## 1. Algebraic Foundations

A **Z-set** over a tuple domain $A$ is a finite-support function $f: A \to \mathbb{Z}$, represented as a collection of `(key, weight: i64)` pairs where:
- `weight = +1` denotes inserting one copy of a tuple,
- `weight = -1` denotes deleting (retracting) one copy of a tuple,
- `weight = 0` denotes absence (**zero-weight elimination**: keys reaching weight `0` are never stored),
- An **update** `old_row -> new_row` is simply `(-w, old_row) + (+w, new_row)`.

Z-sets form an **Abelian group** (`AbelianGroup` trait in [`src/dbsp/mod.rs`](../src/dbsp/mod.rs)):
- Associativity: $(A + B) + C = A + (B + C)$
- Commutativity: $A + B = B + A$
- Identity: $A + 0 = A$
- Inverse: $A + (-A) = 0$

### Three Concrete Representations in `fdb` ([`src/dbsp/zset.rs`](../src/dbsp/zset.rs))

| Type | Backing Structure | Primary Role |
| :--- | :--- | :--- |
| **`ZSet<K>`** | `BTreeMap<K, i64>` (zero-eliminating) | Algebraic multiset / delta over totally ordered keys (`OrdValue`, `RowTuple`, tuples) |
| **`IndexedZSet<K, V>`** | `BTreeMap<K, ZSet<V>>` | Key-partitioned Z-set enabling $O(\min(|A|, |B|) \log \max)$ equi-joins |
| **`ArrowZSetBatch`** | `{ batch: RecordBatch, weights: Int64Array }` | Columnar Arrow representation for zero-copy linear filtering (`arrow_select::filter`), projection (`RecordBatch::project`), and weight scaling |

> **Total Ordering of Floating-Point Values (`OrdValue`)**: In [`src/types.rs`](../src/types.rs), `OrdValue` wraps `Value` using IEEE-754 `f32::total_cmp` / `f64::total_cmp` and bit-level hashing so rows containing floats or `NULL`s can safely serve as `ZSet` and `IndexedZSet` keys.

---

## 2. Three-Layer Architecture & Logical Z-Set CDC Integration

`fdb` separates OLTP storage from Z-set change streams and incremental views across three clean layers:

1. **Layer 1 — Pure Relational PAX B+ Tree (`data.pax` + `wal.log`):** Base tables store relational rows (`row_ids`, `xmin`, `xmax`, user columns) with zero per-slot Z-set weight overhead. OLTP `VACUUM` reclaims dead row versions independently of CDC or view lag.
2. **Layer 2 — Pure Z-Set Logical CDC Log (`src/cdc/`, `<db_dir>/cdc/`):** Enabled by default (`DbConfig::cdc.enabled = true`). Every committed transaction consolidates its mutations per table (`+1` insert, `-1` delete, `-1`/`+1` update, zero-weight self-cancellation) into pure Feldera-style Z-set `ExecBatch` deltas (`weights: Some(Int64Array)`), logs bounded `WalRecord::LogicalDeltaChunk`s atomically alongside `TxnCommit` in `wal.log`, and appends committed frames to `<db_dir>/cdc/seg_*.clog` in strict `commit_ts` order. DDL events (`CreateTable`, `AddColumn`, `DropTable`) are ordered on the same `commit_ts` timeline.
3. **Layer 3 — DBSP Views (`src/dbsp/`):** Synchronous materialized views (`DistinctView`, `GroupByView`, `JoinView`) receive the same consolidated Z-set deltas in strict `commit_ts` order during Stage 3 commit publication; external consumers and future async views tail `<db_dir>/cdc/` via `Database::open_cdc_reader`, `Database::create_cdc_slot_with_snapshot`, and `Database::open_cdc_slot`.

### Gap-Free Snapshot + CDC Tail Bootstrap

Calling `Database::create_cdc_slot_with_snapshot(name, table_filter)` atomically aligns an MVCC `OwnedTransaction` snapshot (`read_ts`) with a durable `CdcSlot` (`acked_commit_ts == read_ts`), guaranteeing the exact equivalence:

$$\text{snapshot}(\text{read\_ts}) + \sum_{t > \text{read\_ts}} \Delta_{\text{CDC}}(t) = \text{current\_table\_state}$$

### Segment Rotation & Retention Decoupled from `VACUUM`
- `.clog` segments rotate at `CdcConfig::segment_size_bytes` (default 64 MiB), sealing a sparse `(commit_ts, file_offset)` index for $O(\log B)$ seeks.
- Old sealed segments are reclaimed once all durable CDC slots (and view watermarks) acknowledge past `max_commit_ts`, or evicted oldest-first when `CdcConfig::max_retention_bytes` (default 4 GiB) is exceeded (raising `Error::CdcSlotExpired` for abandoned slots).

---

## 3. Incremental Stream & Relational Operators ([`src/dbsp/operator.rs`](../src/dbsp/operator.rs))

### Primitive Stream Operators
- **`Delay<T>` ($z^{-1}$)**: Outputs the previous step's value (initially `T::zero()`).
- **`Integrate<T>` ($I$)**: Accumulates deltas into the running state: $I(s)_t = \sum_{i \le t} s_i$.
- **`Differentiate<T>` ($D$)**: Produces deltas from successive snapshots: $D(s)_t = s_t - s_{t-1}$.
- Fundamental inverse property: $I(D(s)) = s$ and $D(I(s)) = s$.

### Linear Operators (Stateless, $O(|\Delta|)$)
Because linear operators satisfy $L(A + B) = L(A) + L(B)$, their incremental form is identical to the operator itself:
- **`IncrementalFilter`** ($\sigma_P(\Delta Z)$) — also accelerated column-wise via `ArrowZSetBatch::filter_by_predicate`.
- **`IncrementalMap`** ($\text{map}(f, \Delta Z)$) — also accelerated via zero-copy `ArrowZSetBatch::project`.

### Incremental Distinct (`IncrementalDistinct<K>`)
Maintains the integrated input multiplicity $I(z)$ and emits $\Delta \text{distinct}(z)_t \in \{-1, 0, +1\}$ in $O(|\Delta|)$ time by checking only keys touched by $\Delta z$:

$$\Delta \text{distinct}(k) = \mathbf{1}[I(z)_{t-1}(k) + \Delta z_t(k) > 0] - \mathbf{1}[I(z)_{t-1}(k) > 0]$$

- Transition `0 -> 2` emits `+1`.
- Transition `2 -> 1` emits `0` (no spurious output!).
- Transition `1 -> 0` emits `-1`.

### Bilinear Incremental Equi-Join (`IncrementalJoin<K, V1, V2>`)
Maintains integrated left and right `IndexedZSet`s ($I(A)_{t-1}, I(B)_{t-1}$) and evaluates the exact DBSP bilinear derivative on simultaneous deltas $(\Delta A_t, \Delta B_t)$:

$$\Delta(A \bowtie B)_t = (\Delta A_t \bowtie \Delta B_t) + (I(A)_{t-1} \bowtie \Delta B_t) + (\Delta A_t \bowtie I(B)_{t-1})$$

Handles inserts, updates, and deletions on **both** tables (including within the same transaction!) in $O(|\Delta A| + |\Delta B|)$ proportional to matching join keys.

### Retraction-Safe Incremental Group-By (`IncrementalGroupBy`)
Maintains per-group state `BTreeMap<RowTuple, GroupEntry>` and touches only group keys present in $\Delta$:
- **`Count`**: Linear sum of weights ($\sum w$). **`CountNonNull`** does the same over non-null values only.
- **`SumI64` / `SumF64`**: Linear weighted sum ($\sum v \cdot w$).
- **`AvgF64`**: Linearly lifted pair $(\sum v \cdot w, \sum_{\text{non-null}} w)$.
- **`Min` / `Max`**: Maintains a per-group ordered multiset (`BTreeMap<OrdValue, Weight>`). Deleting the current minimum or maximum cleanly exposes the next live value in $O(\log |G_k|)$ without rescanning the table!
- **Group Vanishing**: A group is retained only while its `total_weight` (an `i128` accumulator, so no sequence of `i64` deltas can overflow it) stays positive. Once it is no longer positive the group is pruned and a `-1` retraction is emitted for its old aggregate row.

---

## 4. Live Materialized Views Usage Example ([`src/dbsp/view.rs`](../src/dbsp/view.rs))

```rust
use fdb::{AggSpec, ColumnDef, ColumnPredicate, DataType, Database, DbConfig, Value};

let db = Database::open("/tmp/my_fdb", DbConfig::default())?;
let sales = db.create_table("sales", vec![
    ColumnDef::new("dept", DataType::VarChar, false),
    ColumnDef::new("amount", DataType::Int64, false),
    ColumnDef::new("active", DataType::Bool, false),
])?;

// Register a live incremental view (automatically seeded from existing rows if any)
let view = db.register_group_by_view(
    "active_dept_stats",
    sales,
    Some(ColumnPredicate::Eq { col: 2, value: Value::Bool(true) }),
    vec![0], // GROUP BY dept
    vec![
        AggSpec::Count,
        AggSpec::SumI64 { col: 1 },
        AggSpec::AvgF64 { col: 1 },
        AggSpec::Min { col: 1 },
        AggSpec::Max { col: 1 },
    ],
)?;

// Subsequent commits update `view` in O(|Δ|) time automatically!
let mut txn = db.begin_txn();
let r1 = txn.insert(sales, vec![Value::VarChar("eng".into()), Value::Int64(250), Value::Bool(true)])?;
txn.commit()?;

// Query the materialized aggregate state instantaneously:
let results = view.snapshot();
```

---

## 5. SQL Integration (`CREATE MATERIALIZED VIEW`)

Live DBSP views are also directly accessible from SQL via [`src/sql/views.rs`](../src/sql/views.rs) (see [SQL.md](SQL.md) for full details):

```sql
CREATE MATERIALIZED VIEW active_dept_stats AS
SELECT dept, COUNT(*) AS cnt, SUM(amount) AS total, MAX(amount) AS peak
FROM sales
WHERE active = true
GROUP BY dept;

-- Subsequent committed SQL INSERT/UPDATE/DELETE statements update the view in O(|Δ|)
INSERT INTO sales VALUES ('eng', 250, true);
SELECT * FROM active_dept_stats ORDER BY total DESC;

-- Remove the live view
DROP MATERIALIZED VIEW active_dept_stats;
```

Supported SQL materialized view forms map 1-to-1 onto `DistinctView` (`SELECT DISTINCT ...`), `GroupByView` (`SELECT <group_cols>, <agg> ... GROUP BY ...`), and `JoinView` (`SELECT * FROM t1 JOIN t2 ON t1.k = t2.k`). Any view registered either via SQL or via `Database::register_*_view` is immediately queryable via `SELECT * FROM <view_name>` and listed by `SHOW TABLES`. Views are maintained in memory and are not restored by reopening the database.

---

## Related Documentation
- [CDC.md](CDC.md) — The logical Z-set CDC log that carries these deltas: commit path, durable slots and readers, gap-free bootstrap, retention, and configuration.
- [SQL.md](SQL.md) — `CREATE MATERIALIZED VIEW` syntax, supported shapes, and the SQL engine around them.
- [STORAGE_FORMAT.md](STORAGE_FORMAT.md) — `.clog` segment, frame and manifest byte layouts (§8).
- [ARCHITECTURE.md](ARCHITECTURE.md) — Where the CDC log and the DBSP layer sit in the layered design.
