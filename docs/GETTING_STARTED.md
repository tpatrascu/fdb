# Getting started with `fdb-sql`

Run the commands from the repository root with a Rust toolchain that supports edition 2024.
The tutorial uses a fresh directory and keeps its path in `db_dir` for every command below.
Each step builds on the previous one, so you can paste the blocks from top to bottom and compare
your terminal output with the captured results.

> **Tip:** To avoid recompiling on each step or seeing Cargo build lines before query output, run
> `cargo build --locked --bin fdb-sql --bin pax-inspect` once up front (or pass `-q` to
> `cargo run`). By default `fdb-sql` creates databases with 32 KiB pages (`DEFAULT_PAGE_SIZE` in
> [page/mod.rs](../src/page/mod.rs)); pass `--page-size 8192|16384|32768|65536` when creating a new
> directory if you want a different page size ([fdb-sql.rs](../src/bin/fdb-sql.rs)).

---

## Create and populate a database

```bash
db_dir="$(mktemp -d)"
cargo run --locked --bin fdb-sql -- "$db_dir" <<'SQL'
CREATE TABLE items (id INT NOT NULL, category VARCHAR NOT NULL, price INT);
CREATE INDEX idx_cat_price ON items (category, price);
INSERT INTO items VALUES
    (1, 'book', 10), (2, 'book', 20), (3, 'book', 30), (4, 'game', 45);
SELECT id, price FROM items
WHERE category = 'book' AND price >= 15 AND price < 35
ORDER BY id;
SQL
```

Captured output:

```text
CREATE TABLE
CREATE INDEX
4 row(s) affected
+----+-------+
| id | price |
+----+-------+
| 2  | 20    |
| 3  | 30    |
+----+-------+
(2 row(s))
```

The last result has two rows in `id` order. Every `CREATE`, `INSERT`, `UPDATE`, and `DELETE` outside
an explicit `BEGIN` block runs in autocommit mode ([executor.rs](../src/sql/executor.rs)), so the
table, index, and four rows are durable as soon as `fdb-sql` exits.

---

## Inspect how the query runs

Use `EXPLAIN` to inspect the physical execution pipelines and `EXPLAIN LOGICAL` to inspect the
optimized logical `PlanGraph` IR before target lowering ([planner.rs](../src/sql/planner.rs)).

```bash
cargo run --locked --bin fdb-sql -- "$db_dir" -c "
EXPLAIN SELECT id, price FROM items
WHERE category = 'book' AND price >= 15 AND price < 35
ORDER BY id;"
```

Captured output:

```text
+-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
| QUERY PLAN                                                                                                                                                                                            |
+-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
| Pipeline #0 [sort_0]:                                                                                                                                                                                 |
|   IndexScan [table=items, index=idx_cat_price, unique=false, eq_prefix=['book'], range=[15,35), projection=[0, 1, 2], row_id=false, filters=[(category = 'book') AND (price >= 15) AND (price < 35)]] |
|   -> Project [cols=2]                                                                                                                                                                                 |
|   => Sort [spool=#0, keys=1]                                                                                                                                                                          |
| FinalPipeline:                                                                                                                                                                                        |
|   SpoolSource [spool=#0, ordered=true]                                                                                                                                                                |
+-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
(6 row(s))
```

How to read this plan:

- `IndexScan` uses `idx_cat_price` because `category = 'book'` fixes the leading index column
  (`eq_prefix=['book']`) and `price >= 15 AND price < 35` bounds the second column
  (`range=[15,35)`).
- `projection=[0, 1, 2]` fetches all three columns (`id`, `category`, `price`) from the PAX leaf so
  the scan can re-verify the predicate against visible MVCC row versions, then `-> Project [cols=2]`
  keeps only `id` and `price`.
- `=> Sort [spool=#0, keys=1]` orders the result by `id` (which is not the index key order) into
  spool `#0`, and `FinalPipeline` streams rows out of `SpoolSource`.

Compare that with the optimized logical plan:

```bash
cargo run --locked --bin fdb-sql -- "$db_dir" -c "
EXPLAIN LOGICAL SELECT id, price FROM items
WHERE category = 'book' AND price >= 15 AND price < 35
ORDER BY id;"
```

Captured output:

```text
+--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
| QUERY PLAN                                                                                                                                                                                                               |
+--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
| Output: [c0(id), c2(price)]                                                                                                                                                                                              |
| n2: TopK [order=[c0(id) ASC], est_rows=1.0]                                                                                                                                                                              |
|   n1: Project [exprs=[c0:=c0(id), c2:=c2(price)], est_rows=1.0]                                                                                                                                                          |
|     n0: Scan [table=items, cols=[u0->c0(id), u1->c1(category), u2->c2(price)], index=idx_cat_price(eq=1, range=(true,true)), filters=[(c1(category) = 'book') AND (c2(price) >= 15) AND (c2(price) < 35)], est_rows=1.0] |
+--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
(4 row(s))
```

In the logical IR ([ir/mod.rs](../src/sql/ir/mod.rs)), `RelNode::TopK` represents any `ORDER BY`
with an optional `LIMIT`/`OFFSET`; target lowering in [planner.rs](../src/sql/planner.rs) turns it
into a full `Sort` sink when there is no `LIMIT`, and into a bounded `TopK` sink when `LIMIT` is
present. See [SQL.md](SQL.md#reading-explain-output) and [SQL_INTERNALS.md](SQL_INTERNALS.md) for
more on reading plans.

---

## Roll back a change and reopen

Keep a transaction inside a single `fdb-sql` invocation because each process creates its own
`SqlSession` ([mod.rs](../src/sql/mod.rs)).

```bash
cargo run --locked --bin fdb-sql -- "$db_dir" <<'SQL'
BEGIN;
UPDATE items SET price = 99 WHERE id = 2;
SELECT price FROM items WHERE id = 2;
ROLLBACK;
SELECT price FROM items WHERE id = 2;
CHECKPOINT;
SQL
```

Captured output:

```text
BEGIN
1 row(s) affected
+-------+
| price |
+-------+
| 99    |
+-------+
(1 row(s))
ROLLBACK
+-------+
| price |
+-------+
| 20    |
+-------+
(1 row(s))
CHECKPOINT (lsn=23)
```

The first `SELECT` returns `99` inside the transaction (transactions always read their own writes).
The second returns `20` after `ROLLBACK`. `CHECKPOINT` flushes dirty pages and the CDC log and
truncates the WAL so on-disk state is clean for inspection.

Reopen the database in a new process and verify the on-disk files:

```bash
cargo run --locked --bin fdb-sql -- "$db_dir" -c \
  "SELECT COUNT(*) AS items FROM items; SELECT price FROM items WHERE id = 2;"
cargo run --locked --bin pax-inspect -- "$db_dir" verify
```

Captured output (`<db_dir>` stands for your `$db_dir` path):

```text
+-------+
| items |
+-------+
| 4     |
+-------+
(1 row(s))
+-------+
| price |
+-------+
| 20    |
+-------+
(1 row(s))
Verifying 4 pages in <db_dir>...
  [OK] All 4 pages passed CRC32C verification.
  [OK] Table 'items' B+ tree verified (1 leaves, fence keys & sibling links intact).
  [OK] Index 'idx_cat_price' B+ tree verified (1 leaves, key bounds & sibling links intact).
  [OK] Free list verified (0 free pages).
  [OK] WAL verified (2 frames, all CRC32C valid).
  [OK] Index page ownership verified (1 pages across 1 indexes, no orphans).
  [OK] No CDC log present (<db_dir>/cdc), skipped.
Verification PASSED.
```

After reopening, the count is `4` and item `2` still costs `20`. `pax-inspect verify` exits with
status `0` when all page, tree, free-list, WAL, and CDC checks pass.

---

## Create an index and watch `EXPLAIN` switch plans

To see the optimizer switch from a full table scan (`PaxMorselSource`) to a secondary index lookup
(`IndexScan`), create a second table `orders` with a `PRIMARY KEY` on `order_id`, query it by
`customer` before indexing `customer`, then add `idx_orders_customer` and run `EXPLAIN` again.

```bash
cargo run --locked --bin fdb-sql -- "$db_dir" <<'SQL'
CREATE TABLE orders (
    order_id INT PRIMARY KEY,
    item_id INT NOT NULL,
    customer VARCHAR NOT NULL,
    qty INT NOT NULL
);
INSERT INTO orders VALUES
    (101, 1, 'alice', 2),
    (102, 2, 'bob', 1),
    (103, 3, 'alice', 3),
    (104, 4, 'carol', 1),
    (105, 1, 'bob', 4);
EXPLAIN SELECT order_id, item_id, qty FROM orders WHERE customer = 'alice';
CREATE INDEX idx_orders_customer ON orders (customer);
SHOW INDEXES ON orders;
EXPLAIN SELECT order_id, item_id, qty FROM orders WHERE customer = 'alice';
SQL
```

Captured output:

```text
CREATE TABLE
5 row(s) affected
+-------------------------------------------------------------------------------------------------------+
| QUERY PLAN                                                                                            |
+-------------------------------------------------------------------------------------------------------+
| PaxMorselSource [table=orders, projection=[0, 1, 2, 3], row_id=false, filters=[(customer = 'alice')]] |
| -> Project [cols=3]                                                                                   |
+-------------------------------------------------------------------------------------------------------+
(2 row(s))
CREATE INDEX
+---------------------+------------+----------+--------+---------+
| index_name          | table_name | columns  | unique | primary |
+---------------------+------------+----------+--------+---------+
| orders_pkey         | orders     | order_id | true   | true    |
| idx_orders_customer | orders     | customer | false  | false   |
+---------------------+------------+----------+--------+---------+
(2 row(s))
+---------------------------------------------------------------------------------------------------------------------------------------------------------------+
| QUERY PLAN                                                                                                                                                    |
+---------------------------------------------------------------------------------------------------------------------------------------------------------------+
| IndexScan [table=orders, index=idx_orders_customer, unique=false, eq_prefix=['alice'], projection=[0, 1, 2, 3], row_id=false, filters=[(customer = 'alice')]] |
| -> Project [cols=3]                                                                                                                                           |
+---------------------------------------------------------------------------------------------------------------------------------------------------------------+
(2 row(s))
```

Notice three details:

1. Declaring `order_id INT PRIMARY KEY` automatically created the unique primary-key B+ tree index
   `orders_pkey` ([executor.rs](../src/sql/executor.rs)).
2. Before `idx_orders_customer` existed, filtering on `customer = 'alice'` used `PaxMorselSource`
   ([scan.rs](../src/exec/pipeline/scan.rs)), which scans PAX leaves in morsels with vectorized
   predicate pushdown.
3. After `CREATE INDEX idx_orders_customer ON orders (customer)`, `CREATE INDEX` backfilled the
   five existing rows into the secondary B+ tree and access-path extraction
   ([access_path.rs](../src/sql/opt/access_path.rs)) immediately chose `IndexScan` with
   `eq_prefix=['alice']`.

---

## Query across tables with joins and aggregates

Now combine `orders` and `items` with `INNER JOIN`, compute per-customer totals with `GROUP BY`,
filter aggregated groups with `HAVING`, and inspect the multi-pipeline execution plan.

```bash
cargo run --locked --bin fdb-sql -- "$db_dir" <<'SQL'
SELECT
    o.customer,
    COUNT(*) AS order_count,
    SUM(o.qty) AS total_units,
    SUM(o.qty * i.price) AS total_spend
FROM orders AS o
INNER JOIN items AS i ON o.item_id = i.id
GROUP BY o.customer
HAVING SUM(o.qty * i.price) >= 50
ORDER BY total_spend DESC;

EXPLAIN SELECT
    o.customer,
    COUNT(*) AS order_count,
    SUM(o.qty * i.price) AS total_spend
FROM orders AS o
INNER JOIN items AS i ON o.item_id = i.id
GROUP BY o.customer
ORDER BY total_spend DESC;
SQL
```

Captured output:

```text
+----------+-------------+-------------+-------------+
| customer | order_count | total_units | total_spend |
+----------+-------------+-------------+-------------+
| alice    | 2           | 5           | 110         |
| bob      | 2           | 5           | 60          |
+----------+-------------+-------------+-------------+
(2 row(s))
+----------------------------------------------------------------------+
| QUERY PLAN                                                           |
+----------------------------------------------------------------------+
| Pipeline #0 [hash_join_build_0]:                                     |
|   PaxMorselSource [table=items, projection=[0, 2], row_id=false]     |
|   => HashJoinBuildSink [#0, build_keys=[id]]                         |
| Pipeline #1 [hash_agg_0]:                                            |
|   PaxMorselSource [table=orders, projection=[1, 2, 3], row_id=false] |
|   -> HashJoin [#0, Inner, probe_keys=[item_id]]                      |
|   => HashAggregate [spool=#0, groups=1, aggs=2]                      |
| Pipeline #2 [sort_1]:                                                |
|   SpoolSource [spool=#0, ordered=false]                              |
|   -> Project [cols=3]                                                |
|   => Sort [spool=#1, keys=1]                                         |
| FinalPipeline:                                                       |
|   SpoolSource [spool=#1, ordered=true]                               |
+----------------------------------------------------------------------+
(13 row(s))
```

In the first query, Carol's single order (`qty = 1`, `price = 45`, `total_spend = 45`) is filtered
out by `HAVING SUM(o.qty * i.price) >= 50`.

In the `EXPLAIN` output, notice how column pruning keeps projections narrow (`items` reads only
columns `[0, 2]` — `id` and `price`, skipping `category` — and `orders` reads only `[1, 2, 3]`,
skipping `order_id`), and how the scheduler ([scheduler.rs](../src/exec/pipeline/scheduler/mod.rs))
splits the query at pipeline breakers (`HashJoinBuildSink`, `HashAggregate`, `Sort`):

```mermaid
flowchart LR
    I["PaxMorselSource (items: id, price)"] --> HB["HashJoinBuildSink (#0)"]
    O["PaxMorselSource (orders: item_id, customer, qty)"] --> HJ["HashJoin (#0 probe)"]
    HB -. "hash table #0" .-> HJ
    HJ --> HA["HashAggregate (spool #0)"]
    HA --> S["Project -> Sort (spool #1)"]
    S --> F["FinalPipeline (SpoolSource #1)"]
```

Every pipeline breaker reserves memory from `MemoryManager` ([mod.rs](../src/exec/spill/mod.rs))
and spills temporary `.run` files under `<db_dir>/tmp_spill` if a large query crosses the spill
threshold. See [EXECUTION.md](EXECUTION.md) for the vectorized pipeline internals.

---

## Rank and paginate with `ORDER BY`, `LIMIT`, and `OFFSET`

Because parallel morsel workers emit batches in claim order, a `SELECT` without `ORDER BY` has
unspecified row order ([SQL.md](SQL.md)). Always pair `LIMIT` / `OFFSET` with a deterministic
`ORDER BY` (here `price DESC, id ASC` breaks any ties cleanly).

```bash
cargo run --locked --bin fdb-sql -- "$db_dir" <<'SQL'
SELECT id, category, price
FROM items
ORDER BY price DESC, id ASC
LIMIT 2;

SELECT id, category, price
FROM items
ORDER BY price DESC, id ASC
LIMIT 2 OFFSET 1;

EXPLAIN SELECT id, category, price
FROM items
ORDER BY price DESC, id ASC
LIMIT 2 OFFSET 1;
SQL
```

Captured output:

```text
+----+----------+-------+
| id | category | price |
+----+----------+-------+
| 4  | game     | 45    |
| 3  | book     | 30    |
+----+----------+-------+
(2 row(s))
+----+----------+-------+
| id | category | price |
+----+----------+-------+
| 3  | book     | 30    |
| 2  | book     | 20    |
+----+----------+-------+
(2 row(s))
+---------------------------------------------------------------------+
| QUERY PLAN                                                          |
+---------------------------------------------------------------------+
| Pipeline #0 [topk_0]:                                               |
|   PaxMorselSource [table=items, projection=[0, 1, 2], row_id=false] |
|   => TopK [spool=#0, keys=2, limit=2, offset=1]                     |
| FinalPipeline:                                                      |
|   SpoolSource [spool=#0, ordered=true]                              |
+---------------------------------------------------------------------+
(5 row(s))
```

Compare this plan with the earlier unbounded `ORDER BY id`: instead of sorting the entire table
with `Sort`, target lowering ([planner.rs](../src/sql/planner.rs)) emits `TopK` (`TopKSink` in
[sort.rs](../src/exec/pipeline/sort/mod.rs)), which maintains only the top `limit + offset` rows rather
than buffering every row in the input.

---

## Run an explicit multi-statement transaction (commit and rollback)

Explicit transactions (`BEGIN` ... `COMMIT` / `ROLLBACK`) group multiple reads and writes across
any number of tables into one atomic Snapshot Isolation unit ([db.rs](../src/db/mod.rs),
[executor.rs](../src/sql/executor.rs)):

- Either **all** statements in the block become visible together at a single `commit_ts` on
  `COMMIT`, or **none** of them take effect on `ROLLBACK`.
- Reads inside the block see a repeatable MVCC snapshot plus the transaction's own uncommitted
  writes.

This script first commits an item and an order together, then starts a second transaction that
inserts, updates, and deletes across both tables, inspects the uncommitted state, and rolls back
all three changes at once:

```bash
cargo run --locked --bin fdb-sql -- "$db_dir" <<'SQL'
BEGIN;
INSERT INTO items VALUES (5, 'game', 60);
INSERT INTO orders VALUES (106, 5, 'alice', 1);
COMMIT;

BEGIN;
INSERT INTO items VALUES (6, 'book', 15);
UPDATE items SET price = 5 WHERE id = 1;
DELETE FROM orders WHERE order_id = 102;
SELECT id, price FROM items ORDER BY id;
SELECT COUNT(*) AS orders_in_txn FROM orders;
ROLLBACK;

SELECT id, price FROM items ORDER BY id;
SELECT COUNT(*) AS orders_after_rollback FROM orders;
SQL
```

Captured output:

```text
BEGIN
1 row(s) affected
1 row(s) affected
COMMIT (ts=5)
BEGIN
1 row(s) affected
1 row(s) affected
1 row(s) affected
+----+-------+
| id | price |
+----+-------+
| 1  | 5     |
| 2  | 20    |
| 3  | 30    |
| 4  | 45    |
| 5  | 60    |
| 6  | 15    |
+----+-------+
(6 row(s))
+---------------+
| orders_in_txn |
+---------------+
| 5             |
+---------------+
(1 row(s))
ROLLBACK
+----+-------+
| id | price |
+----+-------+
| 1  | 10    |
| 2  | 20    |
| 3  | 30    |
| 4  | 45    |
| 5  | 60    |
+----+-------+
(5 row(s))
+-----------------------+
| orders_after_rollback |
+-----------------------+
| 6                     |
+-----------------------+
(1 row(s))
```

Inside the second transaction, item `6` exists, item `1` has price `5`, and `orders` has `5` rows
(after deleting `102`). Immediately after `ROLLBACK`, item `6` is gone, item `1` is back to `10`,
and `orders` still has all `6` rows (the original `5` plus `106` from the committed transaction).

```mermaid
stateDiagram
    [*] --> Autocommit
    Autocommit --> ExplicitTxn : "BEGIN"
    ExplicitTxn --> Autocommit : "COMMIT or ROLLBACK"
    ExplicitTxn --> NeedsAbort : "write fails after mutating rows"
    NeedsAbort --> Autocommit : "ROLLBACK (or drop SqlSession)"
    ExplicitTxn --> Autocommit : "drop SqlSession (auto-rollback)"
```

Keep two rules in mind when using explicit transactions in `fdb`:

1. **No DDL or maintenance inside `BEGIN`:** `CREATE/ALTER/DROP TABLE`, `CREATE/DROP INDEX`,
   `CREATE/DROP MATERIALIZED VIEW`, `VACUUM`, and `CHECKPOINT` are rejected inside an explicit
   transaction (`ensure_no_open_txn` in [executor.rs](../src/sql/executor.rs)).
2. **Failed writes require `ROLLBACK`:** if a write statement fails after modifying rows (for
   example, a constraint violation on the second row of a multi-row `INSERT` or a concurrent
   `WriteConflict`), the transaction enters the needs-abort state and returns `Error::TxnNeedsAbort`
   on subsequent statements until you run `ROLLBACK`. Exiting `fdb-sql` while inside an uncommitted
   transaction automatically rolls it back when `SqlSession` drops. See
   [TRANSACTIONS.md](TRANSACTIONS.md) and [ERRORS.md](ERRORS.md).

---

## Create a live `MATERIALIZED VIEW` that updates as rows change

`CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> [REFRESH SYNC | ASYNC] AS <select>` compiles any
incrementalizable SQL query through the optimizer into a live spine-backed DBSP `MaterializedView`
([view.rs](../src/dbsp/view.rs), [circuit.rs](../src/dbsp/circuit/mod.rs), and [views.rs](../src/sql/views.rs)).
When the view is created, `fdb` seeds it from the current table state; after that, every committed
`INSERT`, `UPDATE`, and `DELETE` pushes consolidated Z-set deltas into the view in commit-timestamp
order (`REFRESH SYNC`, default) or through a background worker tailing CDC (`REFRESH ASYNC`).

> **Important:** Materialized views in `fdb` are currently **in-memory** (`ViewRegistry` in
> [db.rs](../src/db/mod.rs)) and do not persist across process restarts. Run the view creation,
> mutations, and reads inside one `fdb-sql` session (or one embedded `Database` handle), and
> recreate views after reopening.

```bash
cargo run --locked --bin fdb-sql -- "$db_dir" <<'SQL'
CREATE MATERIALIZED VIEW category_summary AS
SELECT
    category,
    COUNT(*) AS item_count,
    SUM(price) AS total_price,
    MAX(price) AS max_price
FROM items
GROUP BY category;

SHOW TABLES;
DESCRIBE category_summary;
SELECT * FROM category_summary ORDER BY category;

INSERT INTO items VALUES (6, 'book', 35);
UPDATE items SET price = 50 WHERE id = 4;
DELETE FROM items WHERE id = 5;

BEGIN;
INSERT INTO items VALUES (99, 'toy', 500);
ROLLBACK;

SELECT * FROM category_summary ORDER BY category;
EXPLAIN SELECT * FROM category_summary ORDER BY category;
SQL
```

Captured output:

```text
CREATE MATERIALIZED VIEW
+------------------+-------------------+
| name             | type              |
+------------------+-------------------+
| items            | TABLE             |
| orders           | TABLE             |
| category_summary | MATERIALIZED VIEW |
+------------------+-------------------+
(3 row(s))
+-------------+-----------+----------+---------+
| column_name | data_type | nullable | default |
+-------------+-----------+----------+---------+
| category    | VARCHAR   | false    | NULL    |
| item_count  | INT64     | false    | NULL    |
| total_price | INT64     | true     | NULL    |
| max_price   | INT32     | true     | NULL    |
+-------------+-----------+----------+---------+
(4 row(s))
+----------+------------+-------------+-----------+
| category | item_count | total_price | max_price |
+----------+------------+-------------+-----------+
| book     | 3          | 60          | 30        |
| game     | 2          | 105         | 60        |
+----------+------------+-------------+-----------+
(2 row(s))
1 row(s) affected
1 row(s) affected
1 row(s) affected
BEGIN
1 row(s) affected
ROLLBACK
+----------+------------+-------------+-----------+
| category | item_count | total_price | max_price |
+----------+------------+-------------+-----------+
| book     | 4          | 95          | 35        |
| game     | 1          | 50          | 50        |
+----------+------------+-------------+-----------+
(2 row(s))
+------------------------------------------------+
| QUERY PLAN                                     |
+------------------------------------------------+
| Pipeline #0 [sort_0]:                          |
|   MaterializedViewScan [view=category_summary] |
|   => Sort [spool=#0, keys=1]                   |
| FinalPipeline:                                 |
|   SpoolSource [spool=#0, ordered=true]         |
+------------------------------------------------+
(5 row(s))
```

Look closely at what happened to `category_summary` without any `REFRESH` command:

- Inserting `(6, 'book', 35)` raised `book` from `(3, 60, 30)` to `(4, 95, 35)`.
- Updating item `4` (`game`, `45 -> 50`) and deleting item `5` (`game`, `60` — the previous
  maximum!) updated `game` from `(2, 105, 60)` to `(1, 50, 50)`: DBSP's `IncrementalGroupBy`
  ([operator.rs](../src/dbsp/operator.rs)) maintains an ordered multiset per group for `MIN`/`MAX`
  so deleting the current maximum exposes `50` immediately without rescanning `items`.
- The rolled-back `INSERT INTO items VALUES (99, 'toy', 500)` never emitted a committed delta, so
  no `toy` group appeared.
- Reading `category_summary` uses `MaterializedViewScan` ([plan.rs](../src/exec/pipeline/plan.rs)),
  which reads directly from the maintained view state rather than rescanning `items`.

```mermaid
flowchart LR
    DML["Committed INSERT / UPDATE / DELETE"] --> CONS["Consolidate Z-set deltas (+1 / -1)"]
    CONS --> WAL["wal.log (TxnCommit)"]
    WAL --> PUB["Stage 3 publish (commit_ts order)"]
    PUB -. "if CDC recording is active" .-> CDC["cdc/seg_*.clog"]
    PUB --> MV["Live DBSP view (category_summary)"]
    Q["SELECT * FROM category_summary"] --> MV
```

For `GROUP BY` materialized views, list all `GROUP BY` columns first in `SELECT`, followed by
`COUNT`, `SUM`, `AVG`, `MIN`, or `MAX` over plain columns (with an optional pushable `WHERE`
filter, and no `HAVING`, `ORDER BY`, `LIMIT`, or `WITH` inside the view definition; see
[views.rs](../src/sql/views.rs) and [DBSP_ZSETS.md](DBSP_ZSETS.md)).

---

## Inspect on-disk files with `pax-inspect`

Checkpoint the database first so all dirty buffer-pool frames, catalog updates, and CDC segments
are flushed to disk, then inspect the directory with `pax-inspect`
([pax-inspect.rs](../src/bin/pax-inspect.rs)). Always run `pax-inspect` when no writable `fdb`
process holds the database open so you read a consistent on-disk state.

```bash
cargo run --locked --bin fdb-sql -- "$db_dir" -c "CHECKPOINT;"
```

Representative output (`<checkpoint_lsn>` depends on the earlier writes):

```text
CHECKPOINT (lsn=<checkpoint_lsn>)
```

Inside `$db_dir`, `fdb` maintains a small, self-contained set of files:

| Path inside `$db_dir` | Purpose |
| --- | --- |
| `data.pax` | Fixed-size pages: meta page (`Page 0`), catalog page (`Page 1`), PAX leaves, B+ tree internals, secondary index pages, overflow pages, and free list ([page/mod.rs](../src/page/mod.rs)) |
| `wal.log` | Write-ahead log frames protected by CRC32C checksums ([wal/manager.rs](../src/wal/manager.rs)) |
| `cdc/manifest.current` | Present once CDC recording is active: atomic manifest listing sealed/active `.clog` segments and durable CDC slots ([cdc/manifest.rs](../src/cdc/manifest.rs)) |
| `cdc/seg_*.clog` | Present once CDC frames are written: commit-ordered logical Z-set delta segments ([cdc/segment.rs](../src/cdc/segment.rs)) |
| `fdb.lock` | Exclusive advisory lock file preventing concurrent writable opens (may remain on disk after close; [db.rs](../src/db/mod.rs)) |
| `tmp_spill/` | Created on demand for bounded-memory spill runs when a query exceeds its spill threshold ([exec/spill/mod.rs](../src/exec/spill/mod.rs)) |

### Database summary

```bash
cargo run --locked --bin pax-inspect -- "$db_dir" summary
```

Representative output (`<...>` values depend on the earlier writes):

```text
=== fdb Database Summary: <db_dir> ===
Format Version   : 1
Page Size        : 32768 bytes
Pages on Disk    : 7 (next_page_id=7)
Free List Head   : 0
Checkpoint LSN   : <checkpoint_lsn>
Next TxnId       : <next_txn_id>
Next Commit TS   : <next_commit_ts>
Next View Id     : 1
CDC Flushed TS   : 0
Tables           : 2
Indexes          : 3

  Table 'items' (id=1, schema_v=1, root=Page 2, height=1)
    Nodes: 0 internal, 1 PAX leaves | Occupied slots: 7/404 (1.7% fill)
    col[0]: id INT32 NOT NULL
    col[1]: category VARCHAR NOT NULL
    col[2]: price INT32 NULL
    index 'idx_cat_price' (INDEX, id=1, cols=(category, price), root=Page 3, height=1, internal=0, leaves=1, entries=8)

  Table 'orders' (id=2, schema_v=1, root=Page 4, height=1)
    Nodes: 0 internal, 1 PAX leaves | Occupied slots: 6/386 (1.6% fill)
    col[0]: order_id INT32 NOT NULL
    col[1]: item_id INT32 NOT NULL
    col[2]: customer VARCHAR NOT NULL
    col[3]: qty INT32 NOT NULL
    index 'orders_pkey' (PRIMARY KEY, id=2, cols=(order_id), root=Page 5, height=1, internal=0, leaves=1, entries=6)
    index 'idx_orders_customer' (INDEX, id=3, cols=(customer), root=Page 6, height=1, internal=0, leaves=1, entries=6)
```

Notice `Pages on Disk: 7` (`Page 0` meta, `Page 1` catalog, `Page 2` `items` leaf, `Page 3`
`idx_cat_price` leaf, `Page 4` `orders` leaf, `Page 5` `orders_pkey` leaf, `Page 6`
`idx_orders_customer` leaf). `CDC Flushed TS: 0` reflects the disabled-by-default CDC log;
`Next Commit TS` advances for committed transactions.

### B+ tree structure and individual PAX leaf pages

`tree` accepts either a table name or an index name, and `page` decodes any page by ID:

```bash
cargo run --locked --bin pax-inspect -- "$db_dir" tree items
cargo run --locked --bin pax-inspect -- "$db_dir" tree idx_cat_price
cargo run --locked --bin pax-inspect -- "$db_dir" page 2
```

Representative output (`<...>` values depend on the earlier writes):

```text
=== B+ Tree for table 'items' (root=Page 2) ===
[PaxLeaf Page 2 | slots=7/404 | heap_used=0B free=13008B dead=0B | fence=[0, 18446744073709551615) | prev=0 next=0]
=== Secondary Index B+ Tree for 'idx_cat_price' (root=Page 3) ===
[IndexLeaf Page 3 | index_id=1 | entries=8 | free=32512B dead=0B | prev=0 next=0 | high_key=+inf]
=== Page 2 (PaxLeaf) | CRC32C: OK ===
LSN=67 | table_id=1 | schema_version=1 | flags=0x0000
┌──────────────────────────────────────────────────────────┐
│ PAX Leaf: N=404   occupied=7     cols=3                    │
│ Fence: [0, 18446744073709551615) | prev=0 next=0  │
│ Heap: lower=19760 upper=32768 free=13008B used=0B dead=0B ovf_refs=0 │
│ MVCC: active_deletes=2 max_commit_ts=2 xmin_hinted=4/7 │
├──────────────────────────────────────────────────────────┤
│ Column Directory (16-byte Arrow aligned):                │
│   [0] id (INT32)               val_off=10064  valid_bm_off=0      │
│   [1] category (VARCHAR)       val_off=11680  valid_bm_off=0      │
│   [2] price (INT32)            val_off=18144  valid_bm_off=304    │
└──────────────────────────────────────────────────────────┘
Arrow ByteView Breakdown: inline(<=12B)=7, heap(buf0)=0, overflow=0
Sample occupied slots (up to 10):
  slot[0]: row_id=1 xmin=1 xmax=0 => [Int32(1), VarChar("book"), Int32(10)]
  slot[1]: row_id=2 xmin=1 xmax=0 => [Int32(2), VarChar("book"), Int32(20)]
  slot[2]: row_id=3 xmin=1 xmax=0 => [Int32(3), VarChar("book"), Int32(30)]
  slot[3]: row_id=4 xmin=1 xmax=8 => [Int32(4), VarChar("game"), Int32(45)]
  slot[4]: row_id=5 xmin=5 xmax=9 => [Int32(5), VarChar("game"), Int32(60)]
  slot[5]: row_id=6 xmin=7 xmax=0 => [Int32(6), VarChar("book"), Int32(35)]
  slot[6]: row_id=4 xmin=8 xmax=0 => [Int32(4), VarChar("game"), Int32(50)]
```

`page 2` shows `fdb`'s storage design directly in action:

- **Columnar PAX layout:** each column lives in its own 16-byte-aligned mini-page (`val_off`).
  Because `id` and `category` are `NOT NULL`, they have no validity bitmap (`valid_bm_off=0`),
  while nullable `price` has one at `valid_bm_off=304`.
- **Inline `ByteView` strings:** `'book'` and `'game'` are 4 bytes each (≤ 12 bytes), so all 7
  strings live inline inside their 16-byte Arrow `Utf8View` slots (`heap_used=0B`,
  `inline(<=12B)=7`).
- **Append-only in-page MVCC:** `items` currently has 5 live rows, yet `occupied=7` with
  `active_deletes=2`:
  - `slot[3]` (`row_id=4`, `price=45`) has an `xmax`, superseded by `slot[6]` (`row_id=4`,
    `xmax=0`, `price=50`) from our `UPDATE`.
  - `slot[4]` (`row_id=5`, `price=60`) has an `xmax` from our `DELETE`.
  - Running `VACUUM items;` outside a transaction reclaims those dead versions and prunes the
    corresponding stale entries from `idx_cat_price` (notice `entries=8` on `Page 3` before
    vacuum). See [OPERATIONS.md](OPERATIONS.md) and [STORAGE_FORMAT.md](STORAGE_FORMAT.md).

### WAL frames and full integrity verification

```bash
cargo run --locked --bin pax-inspect -- "$db_dir" wal
cargo run --locked --bin pax-inspect -- "$db_dir" verify
```

Representative output (`<...>` values depend on the earlier writes):

```text
=== WAL Dump: <db_dir>/wal.log (2 valid frames) ===
  LSN=<checkpoint_lsn>     txn=0     type=Checkpoint
  LSN=<next_lsn>           txn=0     type=PageImage
Verifying 7 pages in <db_dir>...
  [OK] All 7 pages passed CRC32C verification.
  [OK] Table 'items' B+ tree verified (1 leaves, fence keys & sibling links intact).
  [OK] Table 'orders' B+ tree verified (1 leaves, fence keys & sibling links intact).
  [OK] Index 'idx_cat_price' B+ tree verified (1 leaves, key bounds & sibling links intact).
  [OK] Index 'orders_pkey' B+ tree verified (1 leaves, key bounds & sibling links intact).
  [OK] Index 'idx_orders_customer' B+ tree verified (1 leaves, key bounds & sibling links intact).
  [OK] Free list verified (0 free pages).
  [OK] WAL verified (2 frames, all CRC32C valid).
  [OK] Index page ownership verified (3 pages across 3 indexes, no orphans).
  [OK] No CDC log present (<db_dir>/cdc), skipped.
Verification PASSED.
```

Because no transactions were active during `CHECKPOINT`, `Database::checkpoint`
([db.rs](../src/db/mod.rs)) replaced the older WAL frames with a fresh `Checkpoint` record
plus a `PageImage` of `Page 0` (`MetaPage`).

---

## Explore interactively in the REPL

To work with the same database interactively, launch `fdb-sql` without `-c` or redirected stdin:

```bash
cargo run --locked --bin fdb-sql -- "$db_dir"
```

The prompt shows `fdb> ` in autocommit mode, `fdb*> ` inside an open `BEGIN` transaction, and
`...> ` while waiting for a terminating `;` ([fdb-sql.rs](../src/bin/fdb-sql.rs)). Useful REPL
dot-commands:

| Command | Action |
| --- | --- |
| `.help` / `.h` | Show dot-commands and a summary of supported SQL |
| `.tables` | List base tables and live in-memory materialized views |
| `.indexes [table]` | List secondary, `UNIQUE`, and `PRIMARY KEY` indexes |
| `.schema [name]` | Describe one table/view, or every table and view |
| `.stats` | Print page size, allocated pages, `commit_ts`, `lsn`, and buffer-pool counters |
| `.timing` | Toggle per-statement execution time (`µs` / `ms`) |
| `.checkpoint` | Run `CHECKPOINT` |
| `.quit` / `.exit` / `.q` | Exit cleanly (rolls back any uncommitted transaction) |

---

## Next steps in Rust: Embedding and Change Data Capture (CDC)

`fdb` is a pure synchronous Rust library with no async runtime dependency ([lib.rs](../src/lib.rs)).

### Embed `fdb` directly in your application

Open a directory once into an `Arc<Database>` ([db.rs](../src/db/mod.rs)) and share it across
`SqlSession` instances ([mod.rs](../src/sql/mod.rs)) or direct transactional Rust calls
(`begin_txn` / `begin_owned_txn`):

```rust
use std::sync::Arc;

use fdb::{Database, DbConfig, SqlSession, Value};

fn main() -> fdb::Result<()> {
    let db = Arc::new(Database::open("/tmp/my_fdb", DbConfig::default())?);
    let mut session = SqlSession::new(Arc::clone(&db));

    session.execute("CREATE TABLE IF NOT EXISTS metrics (host VARCHAR NOT NULL, cpu BIGINT)")?;
    let insert = session.prepare("INSERT INTO metrics VALUES ($1, $2)")?;
    session.execute_prepared(&insert, &[Value::VarChar("web-1".into()), Value::Int64(42)])?;

    let query = session.prepare("SELECT host, cpu FROM metrics WHERE cpu >= $1")?;
    let res = session.execute_prepared(&query, &[Value::Int64(20)])?;
    println!("{}", res.format_pretty());
    Ok(())
}
```

See [RUST_API.md](RUST_API.md) for direct `Transaction` / `OwnedTransaction` CRUD, zero-copy Arrow
`RecordBatch` scans, streaming SQL (`execute_prepared_stream`), and retry handling.

### Consume commit-ordered Z-set changes with CDC

Logical CDC is disabled by default (`CdcConfig::enabled = false` in [cdc/mod.rs](../src/cdc/mod.rs)),
which is why `pax-inspect verify` above reported no CDC log. Use
`Database::create_cdc_slot_with_snapshot` ([db.rs](../src/db/mod.rs)) to align an initial MVCC
snapshot with a durable slot (`snap.read_ts() == slot.acked_commit_ts`), then tail every
subsequent commit without gaps or duplicates using `CdcReader` ([reader.rs](../src/cdc/reader.rs)):

```rust
use std::sync::Arc;

use fdb::{CdcEntry, Database};

fn tail_changes(db: &Arc<Database>) -> fdb::Result<()> {
    // 1. Atomically align an MVCC snapshot with a durable slot (zero gaps, zero duplicates).
    let (slot, snap) = db.create_cdc_slot_with_snapshot("warehouse_sync", None)?;
    let _bootstrap_ts = snap.read_ts();
    // ...scan any tables you need via `snap`, then release the snapshot promptly...
    snap.finish_readonly()?;

    // 2. Resume tailing from `slot.acked_commit_ts + 1` (survives restarts).
    let mut reader = db.open_cdc_slot(&slot.name)?;
    while let Some(batch) = reader.next_batch()? {
        for entry in &batch.entries {
            match entry {
                CdcEntry::ZSetDelta { table_id, delta, .. } => {
                    println!("ts={} table={} delta_rows={}", batch.commit_ts, table_id.0, delta.num_rows());
                }
                CdcEntry::Ddl(ev) => {
                    println!("ts={} ddl={:?}", batch.commit_ts, ev);
                }
            }
        }
        // Acknowledge progress so sealed .clog segments can be garbage-collected.
        db.ack_cdc_slot(&slot.name, batch.commit_ts)?;
    }
    Ok(())
}
```

See [CDC.md](CDC.md) for blocking tailing (`next_batch_blocking`), table filters, retention and
segment GC, and recovery from CDC degradation.

---

## Where to go next

| Goal | Document |
| --- | --- |
| Look up SQL syntax, data types, expressions, `EXPLAIN`, and REPL features | [SQL.md](SQL.md) |
| Embed `fdb` in Rust (transactions, Arrow scans, prepared & streaming SQL) | [RUST_API.md](RUST_API.md) |
| Build a durable Change Data Capture consumer over Z-set deltas | [CDC.md](CDC.md) |
| Learn DBSP Z-set algebra and incremental materialized views | [DBSP_ZSETS.md](DBSP_ZSETS.md) |
| Tune page size, buffer pool, group commit, spill memory, and CDC limits | [CONFIGURATION.md](CONFIGURATION.md) |
| Operate, checkpoint, vacuum, monitor metrics, and recover a database | [OPERATIONS.md](OPERATIONS.md) |
| Understand MVCC Snapshot Isolation, conflicts, and WAL commit stages | [TRANSACTIONS.md](TRANSACTIONS.md) |
| Understand secondary B+ tree indexes, unique constraints, and scan selection | [INDEXES.md](INDEXES.md) |
| Handle `fdb::Error` variants, ambiguous commits, and recovery states | [ERRORS.md](ERRORS.md) |
| Trace queries through the binder, logical IR, optimizer, and planner | [SQL_INTERNALS.md](SQL_INTERNALS.md) |
| Dive into the morsel-driven vectorized pipeline and out-of-core spilling | [EXECUTION.md](EXECUTION.md) |
| Follow reads and writes end-to-end across all storage engine layers | [ARCHITECTURE.md](ARCHITECTURE.md) |
| Inspect exact byte layouts of PAX pages, WAL frames, and `.clog` segments | [STORAGE_FORMAT.md](STORAGE_FORMAT.md) |
| Look up `fdb` terminology (`PAX`, `Z-set`, `LSN`, `morsel`, `spool`, …) | [GLOSSARY.md](GLOSSARY.md) |
| Set up a contributor workflow, coding conventions, and test suites | [CONTRIBUTING.md](CONTRIBUTING.md) |
