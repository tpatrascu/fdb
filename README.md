# `fdb`

An OLTP/HTAP database storage engine in Rust combining **mutable PAX (Partition Attributes Across) leaf pages inside a `RowId`-clustered B+ tree**, an **Apache Arrow Copy-on-Write buffer pool**, **append-only in-page MVCC**, **secondary B+ tree indexes**, **group-commit WAL + checkpoint crash recovery**, **DBSP incremental materialized views with an optional pure logical Z-set CDC log**, and a **synchronous OLTP-first SQL engine with a cost-based optimizer, morsel-driven vectorized executor, and interactive CLI (`fdb-sql`)**.

`fdb` keeps storage and streaming cleanly separated across three layers: base tables are **purely relational** PAX pages, an optional CDC log records **consolidated logical Z-set deltas**, and **DBSP views** receive those deltas directly during commit.

## Key Features
- **Arrow-Native Mutable PAX Pages**: 16-byte aligned typed column arrays (`i32`, `i64`, `u64`, `f32`, `f64`, `Timestamp`, 1-bit packed `Bool`, Arrow validity bitmaps, and 16-byte Arrow `ByteView` / `StringView` descriptors for `VarChar`/`VarBytes` with inline `≤ 12 B`, in-page `buf_idx = 0` heap, and chained overflow pages).
- **Apache Arrow CoW Buffer Pool**: Frames wrap 64-byte aligned `arrow_buffer::Buffer`s. Scans take ref-counted page snapshots and return dense Arrow batches with independently owned visible values. Writers use `Buffer::into_mutable()` for in-place writes when the buffer is uniquely owned.
- **Clustered B+ Tree with Stable `RowId`s**: Keyed by monotonic `u64` `RowId`, eliminating indirection tables across compactions and splits (with 80/20 sequential-append splits achieving ~89.8% fill factor, and byte-weight-balanced 50/50 splits for interior inserts).
- **Secondary B+ Tree Indexes**: Composite, `UNIQUE`, and `PRIMARY KEY` indexes over order-preserving `(indexed_cols ‖ RowId)` byte keys (IEEE-754 `total_cmp` float ordering), with MVCC visibility recheck, their own structure-modification protocol, and crash-safe index builds.
- **Append-Only In-Page MVCC**: Snapshot Isolation, First-Updater-Wins conflict detection, same-txn in-place updates, Arrow `BooleanArray` visibility masks, a background hint-bit sweeper, and GC-horizon `VACUUM`.
- **Selective Pure Z-Set Logical CDC Log**: Persisted inside the database catalog (`CatalogData::cdc_config`, configured via Rust APIs or SQL `ALTER DATABASE/TABLE/MATERIALIZED VIEW ... CDC`), defaulting to `CdcCaptureMode::Auto` so only explicitly captured tables and tables needed by active durable base slots or materialized views incur delta recording (dropping the last view or slot disables CDC for unshared tables automatically). Commits consolidate mutations per watched table (`+1` insert, `-1` delete, `-1`/`+1` update, zero-weight self-cancellation) into signed-weight Z-set deltas, log bounded `LogicalDeltaChunk` records atomically alongside `TxnCommit`, and append frames to `<db_dir>/cdc/` `.clog` segments with monotonic wall-clock timestamps, granular per-table and per-view time/byte retention (`min_retention_secs`, `max_retention_secs`, `max_retention_bytes`), O(1) non-leading segment unlink, and dead-table compaction. Durable [replication slots](docs/CDC.md#scope-and-durable-events) select tables and rows using deterministic SQL predicates; `create_cdc_slot_with_snapshot` returns a scoped snapshot, and generation-bound readers deliver signed changes and verified progress with at-least-once delivery. Selective DDL is ordered on the same `commit_ts` timeline, and retention is fully decoupled from `VACUUM`.
- **DBSP Z-Sets & Out-of-Core Incremental Views**: Algebraic `ZSet`/`IndexedZSet` over an Abelian group, columnar `ArrowZSetBatch`, size-tiered out-of-core `ColumnarSpine`s, and a composable `PlanGraph -> DbspCircuit` engine backing unified `MaterializedView`s (`REFRESH SYNC` and background `REFRESH ASYNC` tailing CDC, plus live `open_view_cdc_reader` streams) fed consolidated deltas in strict commit order. Views are durable: a restart restores their [checkpoints](docs/DBSP_ZSETS.md#keep-views-across-restarts) and replays the CDC log instead of scanning the base tables. [Durable view subscriptions](docs/CDC.md#durable-view-subscriptions) deliver every commit's signed output changes to other systems, also after a disconnection or restart.
- **Z-Set Ingestion and Replication**: `apply_zset` writes signed row deltas to tables and to views that filter and project one table, and reports conflicts before the first write. Ingest streams apply each numbered batch once. Subscriptions copy tables or a view of another database and follow its commits and schema changes ([Rust API](docs/RUST_API.md#applying-z-set-deltas-ingestmodrs)).
- **Views Without a Database**: [`fdb_query::local`](docs/RUST_API.md#views-without-a-database-localrs) keeps the result of a query over the rows of an app up to date, with the SQL and the circuits of materialized views, in a crate without storage. It needs no files or threads, so it also runs in a sandbox.
- **Native Scalar Functions**: Optional per-open compiled Rust or C scalar functions (`LANGUAGE native`, Linux x86-64, disabled by default via `DbConfig::udf.enabled`) executed inside confined out-of-process [`fdb-udf-worker`](crates/fdb-udf-worker/README.md) workers with `EXECUTE ON FUNCTION` rights, per-user worker isolation, bounded memory and timeouts, and full support in queries, ordinary views, and incremental materialized views ([SQL reference](docs/SQL.md#native-scalar-functions)).
- **Stratified Cost-Based Optimizer**: Four phases over a logical `PlanGraph` IR — expression simplification plus Neumann/Kemper `Apply` decorrelation of correlated subqueries, fixed-point rewrites (CNF predicate pushdown, column pruning, redundant-operator elimination), DPccp/greedy join ordering with build-side orientation, and access-path extraction for `_row_id` range bounds and index selection, all driven by table statistics.
- **Synchronous Morsel-Driven Vectorized Executor**: Push-based `Source -> Op* -> Sink` pipelines (PAX morsel scans, index scans, hash / nested-loop / index-nested-loop joins, hash aggregation, distinct, sort, top-k, window, CTE spools) with `std::thread::scope` worker fan-out, streaming `SqlBatchStream` results, and cancellation — zero async runtime.
- **Bounded-Memory Out-of-Core Execution**: A lock-free `MemoryManager` with RAII reservations plus a `SpillManager` give every pipeline breaker a spill path — checksummed `.run`/`.spine` sorted runs with sparse block indexes and blocked Bloom filters, a k-way `MergeCursor`, Grace hash-join radix partitioning, and orphan-spill sweeping on open.
- **Synchronous OLTP-First SQL Engine & REPL (`fdb-sql`)**: Built on `sqlparser`, with microsecond `_row_id` point fast paths (`PointGet`/`PointUpdate`/`PointDelete`/`ValuesInsert`), prepared statement plan caching (`$1, $2`), vectorized Arrow PAX scan pushdown, `INNER`/`LEFT`/`CROSS` plus derived semi/anti/mark/single joins, `GROUP BY`/`HAVING`/aggregates, window functions with `ROWS`/`RANGE` frames, linear recursive CTEs, checked fixed-duration arithmetic, temporal band and predecessor `ASOF` joins, derived tables, correlated subqueries/`EXISTS`/`IN (SELECT …)`, `UNION`/`INTERSECT`/`EXCEPT`, strict 3-valued NULL semantics, `BEGIN`/`COMMIT`/`ROLLBACK` MVCC transactions, `INSERT … SELECT`, `ON CONFLICT`, `RETURNING`, `EXPLAIN [LOGICAL | DBSP]`, and `CREATE MATERIALIZED VIEW ... [REFRESH SYNC | ASYNC]` compiled through the optimizer into live spine-backed DBSP circuits.
- **Durability & Schema Evolution**: CRC32C-checksummed pages and a hybrid physiological + full-page-image WAL with Analysis -> Redo -> logical Undo crash recovery, epoch-batched group commit, checkpoints that flush and fsync the CDC log *before* truncating `wal.log`, lazy `ALTER TABLE ADD COLUMN`, and `DROP TABLE`/`DROP INDEX` page reclamation.

## Documentation

Browse the full task-oriented map in **[docs/README.md](docs/README.md)**, or jump straight to a guide:

- **Users & Embedders**: [Getting Started](docs/GETTING_STARTED.md) · [SQL Reference & `fdb-sql` CLI](docs/SQL.md) · [Rust API Guide](docs/RUST_API.md) · [Configuration Reference](docs/CONFIGURATION.md) · [Error Reference](docs/ERRORS.md) · [Operations & `pax-inspect`](docs/OPERATIONS.md)
- **Streaming & IVM**: [Logical Z-Set CDC Log](docs/CDC.md) · [DBSP Z-Sets & Incremental Views](docs/DBSP_ZSETS.md)
- **Engine Internals**: [System Architecture](docs/ARCHITECTURE.md) · [Transactions, MVCC & Durability](docs/TRANSACTIONS.md) · [Secondary Indexes](docs/INDEXES.md) · [SQL Compiler Internals](docs/SQL_INTERNALS.md) · [Vectorized Execution & Spill](docs/EXECUTION.md) · [On-Disk Storage Format](docs/STORAGE_FORMAT.md)
- **Contributors**: [Contributing & Test Suites](docs/CONTRIBUTING.md) · [Glossary](docs/GLOSSARY.md)

## Quick Start

```bash
# Run the full test suite: unit, PAX/Arrow, MVCC, index, DBSP, CDC, recovery, group commit,
# hint sweeper, SQL, optimizer, vectorized execution, spill, and HTAP concurrency suites
cargo test --locked --all-targets

# Launch the interactive SQL REPL (creates or opens a database directory)
cargo run --locked --bin fdb-sql -- /tmp/my_fdb

# Create a new database with a specific page size (8192, 16384, 32768, 65536)
cargo run --locked --bin fdb-sql -- /tmp/my_fdb --page-size 65536

# Run a one-off SQL command against a database
cargo run --locked --bin fdb-sql -- /tmp/my_fdb -c "SHOW TABLES;"

# Keep a query over rows of your own program up to date, without a database
cargo run --locked -p fdb-query --example local_view

# Run release-mode HTAP concurrency stress test
cargo test --locked --release --test concurrency_tests

# Run 16 KB vs 32 KB vs 64 KB benchmark suite (preserving a 32 KB sample DB at /var/tmp/fdb_bench_32768)
TMPDIR=/var/tmp cargo run --release --bin pax-bench -- --keep-sample

# Build the confined worker binary and run the native scalar function benchmark suite (Linux x86-64)
cargo build --locked --release --bin fdb-udf-worker
TMPDIR=/var/tmp cargo run --locked --release --bin udf-bench

# Inspect and verify an on-disk database directory
# (`verify` also checks secondary index pages and the <db_dir>/cdc/ log)
cargo run --bin pax-inspect -- /var/tmp/fdb_bench_32768 verify
cargo run --bin pax-inspect -- /var/tmp/fdb_bench_32768 summary
cargo run --bin pax-inspect -- /var/tmp/fdb_bench_32768 tree orders
cargo run --bin pax-inspect -- /var/tmp/fdb_bench_32768 page 2
cargo run --bin pax-inspect -- /var/tmp/fdb_bench_32768 wal
```


### Recursive and temporal queries

[SQL examples](docs/SQL.md#64-date--time-support) cover linear recursion, predecessor joins and rolling windows. Each can also define a synchronous or asynchronous materialized view. [Event-time floors](docs/OPERATIONS.md#event-time-floors) optionally bound eligible internal traces by constraining writes to source tables. See the [phase 7 verification log](plans/vectorized_optimizer_dbsp_spine/phase7_results.md) for coverage and remaining limits.
