# DBSP Z-Sets & Incremental View Maintenance in `fdb`

`fdb` integrates **DBSP (Database Stream Processor)** Z-sets ([Budiu et al., VLDB 2023](https://www.vldb.org/pvldb/vol16/p1601-budiu.pdf)) natively into the storage format, MVCC engine, Apache Arrow execution layer, and transaction commit path.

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

## 2. Three Native Storage Integrations

### A. Push-Based Commit Delta Streams (`Transaction::commit`)
Every active `Transaction` accumulates its logical row mutations (`+w` insert, `-w` delete, `-w`/`+w` update, `+delta_w` weight change):
- Aborted or dropped transactions discard their pending deltas without notifying any view.
- On `commit()`, `Transaction` builds a columnar `ArrowZSetBatch` per modified table, acquires `commit_order_lock` to assign `commit_ts` and dispatch deltas in **strict commit-timestamp order** to `ViewRegistry`, ensuring concurrent transactions never deliver out-of-order updates to stateful views (like joins or min/max aggregates).

### B. Pull-Based Storage-Native MVCC Time-Range Diffs (`Database::diff_zset`)
Because `fdb` uses append-only in-page MVCC (`xmin`/`xmax` arrays inside PAX leaf pages), the storage layer can extract exact historical Z-set deltas over any unvacuumed timestamp window `(from_ts, to_ts]` **with zero external CDC log**:

```mermaid
flowchart LR
    LEAF["PAX Leaf (Arrow Buffer Snapshot)"] --> SCAN["TxnManager::build_diff_weights(from_ts, to_ts)"]
    SCAN --> C1["xmin ∈ (from, to] only  ⇒  +w"]
    SCAN --> C2["xmax ∈ (from, to] only  ⇒  -w"]
    SCAN --> C3["both xmin & xmax ∈ (from, to]  ⇒  0 (self-cancelled!)"]
    C1 --> TAKE["arrow_select::take_record_batch"]
    C2 --> TAKE
    TAKE --> OUT["ArrowZSetBatch { RecordBatch, Int64Array }"]
```

Differences borrow the configured leaf chunk size from `DbConfig::scan` and read overflow payloads only for rows with nonzero delta weights. While extraction is active, its starting timestamp protects the remaining history from reclamation. Historical snapshots similarly protect their requested timestamp until extraction finishes.

This satisfies the fundamental snapshot-diff invariant (verified in [`tests/mvcc_tests.rs`](../tests/mvcc_tests.rs)):

$$\text{snapshot\_zset}(t_1) + \text{diff\_zset}(t_1, t_2) = \text{snapshot\_zset}(t_2)$$

### C. Unified On-Disk Z-Set Tables (Every Table is a Z-Set!)
Every table created via `db.create_table(name, columns)` unconditionally stores a 16-byte aligned **`weights: [i64; N]`** system column directly inside every PAX leaf page alongside `row_ids`, `xmin`, and `xmax`:
- Projects **zero-copy** as an Arrow `Int64Array` (`_weight`) on every table.
- Standard `txn.insert(table_id, values)` simply inserts with `weight = +1`; `txn.insert_weighted(table_id, values, weight)` inserts with any non-zero signed multiplicity.
- `txn.add_weight(table_id, row_id, delta_w)` works on every table:
  - If `old_weight + delta_w == 0`, automatically marks the slot deleted (`xmax = own_txn_id`) — **on-disk zero-weight elimination**.
  - Same-transaction weight changes mutate `weights[slot]` in-place (`WalRecord::UpdateWeight`); cross-transaction changes create a new MVCC version.
- Base tables, SQL bags, CDC ingestion logs, and persisted DBSP materialized views all share the exact same WAL-logged, MVCC-versioned PAX B+ tree format.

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
- **`Count`**: Linear sum of weights ($\sum w$).
- **`SumI64` / `SumF64`**: Linear weighted sum ($\sum v \cdot w$).
- **`AvgF64`**: Linearly lifted pair $(\sum v \cdot w, \sum_{\text{non-null}} w)$.
- **`Min` / `Max`**: Maintains a per-group ordered multiset (`BTreeMap<OrdValue, Weight>`). Deleting the current minimum or maximum cleanly exposes the next live value in $O(\log |G_k|)$ without rescanning the table!
- **Group Vanishing**: When a group's `total_weight` drops to `0`, the group is pruned and a `-1` retraction is emitted for its old aggregate row.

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

Supported SQL materialized view forms map 1-to-1 onto `DistinctView` (`SELECT DISTINCT ...`), `GroupByView` (`SELECT <group_cols>, <agg> ... GROUP BY ...`), and `JoinView` (`SELECT * FROM t1 JOIN t2 ON t1.k = t2.k`). Any view registered either via SQL or via `Database::register_*_view` is immediately queryable via `SELECT * FROM <view_name>` and listed by `SHOW TABLES`.
