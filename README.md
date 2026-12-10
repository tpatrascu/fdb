# `fdb`

An OLTP/HTAP database storage engine in Rust combining **mutable PAX (Partition Attributes Across) leaf pages inside a `RowId`-clustered B+ tree**, an **Apache Arrow Copy-on-Write buffer pool**, **append-only in-page MVCC**, **secondary B+ tree indexes**, **group-commit WAL + checkpoint crash recovery**, a **pure logical Z-set CDC log feeding DBSP incremental materialized views**, and a **synchronous OLTP-first SQL engine with a cost-based optimizer, morsel-driven vectorized executor, and interactive CLI (`fdb-sql`)**.

`fdb` keeps storage and streaming cleanly separated across three layers: base tables are **purely relational** PAX pages, every commit emits **consolidated logical Z-set deltas** into an append-only CDC log, and **DBSP views** (plus any external consumer) are driven from that single commit-ordered delta stream.

## Key Features
- **Arrow-Native Mutable PAX Pages**: 16-byte aligned typed column arrays (`i32`, `i64`, `u64`, `f32`, `f64`, `Timestamp`, 1-bit packed `Bool`, Arrow validity bitmaps, and 16-byte Arrow `ByteView` / `StringView` descriptors for `VarChar`/`VarBytes` with inline `≤ 12 B`, in-page `buf_idx = 0` heap, and chained overflow pages).
- **Apache Arrow CoW Buffer Pool**: Frames wrap 64-byte aligned `arrow_buffer::Buffer`s. Scans take ref-counted page snapshots and return dense Arrow batches with independently owned visible values. Writers use `Buffer::into_mutable()` for in-place writes when the buffer is uniquely owned.
- **Clustered B+ Tree with Stable `RowId`s**: Keyed by monotonic `u64` `RowId`, eliminating indirection tables across compactions and splits (with 80/20 sequential-append splits achieving ~89.8% fill factor, and byte-weight-balanced 50/50 splits for interior inserts).
- **Secondary B+ Tree Indexes**: Composite, `UNIQUE`, and `PRIMARY KEY` indexes over order-preserving `(indexed_cols ‖ RowId)` byte keys (IEEE-754 `total_cmp` float ordering), with MVCC visibility recheck, their own structure-modification protocol, and crash-safe index builds.
- **Append-Only In-Page MVCC**: Snapshot Isolation, First-Updater-Wins conflict detection, same-txn in-place updates, Arrow `BooleanArray` visibility masks, a background hint-bit sweeper, and GC-horizon `VACUUM`.
- **Pure Z-Set Logical CDC Log** (on by default): Every commit consolidates its mutations per table (`+1` insert, `-1` delete, `-1`/`+1` update, zero-weight self-cancellation) into signed-weight Z-set deltas, logs bounded `LogicalDeltaChunk` records atomically alongside `TxnCommit`, then appends the committed frame to `<db_dir>/cdc/` `.clog` segments in strict `commit_ts` order. Durable, acknowledgeable **slots** pin retention; `create_cdc_slot_with_snapshot` hands back an MVCC snapshot aligned with a slot for gap-free, duplicate-free bootstrap. DDL is ordered on the same `commit_ts` timeline, and retention is fully decoupled from `VACUUM`.
- **DBSP Z-Sets & Incremental Views**: Algebraic `ZSet`/`IndexedZSet` over an Abelian group, columnar `ArrowZSetBatch`, and live $O(|\Delta|)$ `DistinctView`, `GroupByView`, and bilinear `JoinView` fed the same consolidated deltas in strict commit order — so concurrent transactions never reach a stateful view out of order.
- **Stratified Cost-Based Optimizer**: Four phases over a logical `PlanGraph` IR — expression simplification plus Neumann/Kemper `Apply` decorrelation of correlated subqueries, fixed-point rewrites (CNF predicate pushdown, column pruning, redundant-operator elimination), DPccp/greedy join ordering with build-side orientation, and access-path extraction for `_row_id` range bounds and index selection, all driven by table statistics.
- **Synchronous Morsel-Driven Vectorized Executor**: Push-based `Source -> Op* -> Sink` pipelines (PAX morsel scans, index scans, hash / nested-loop / index-nested-loop joins, hash aggregation, distinct, sort, top-k, window, CTE spools) with `std::thread::scope` worker fan-out, streaming `SqlBatchStream` results, and cancellation — zero async runtime.
- **Bounded-Memory Out-of-Core Execution**: A lock-free `MemoryManager` with RAII reservations plus a `SpillManager` give every pipeline breaker a spill path — checksummed `.run`/`.spine` sorted runs with sparse block indexes and blocked Bloom filters, a k-way `MergeCursor`, Grace hash-join radix partitioning, and orphan-spill sweeping on open.
- **Synchronous OLTP-First SQL Engine & REPL (`fdb-sql`)**: Built on `sqlparser`, with microsecond `_row_id` point fast paths (`PointGet`/`PointUpdate`/`PointDelete`/`ValuesInsert`), prepared statement plan caching (`$1, $2`), vectorized Arrow PAX scan pushdown, `INNER`/`LEFT`/`CROSS` plus derived semi/anti/mark/single joins, `GROUP BY`/`HAVING`/aggregates, window functions with `ROWS`/`RANGE` frames, non-recursive CTEs, derived tables, correlated subqueries/`EXISTS`/`IN (SELECT …)`, `UNION`/`INTERSECT`/`EXCEPT`, strict 3-valued NULL semantics, `BEGIN`/`COMMIT`/`ROLLBACK` MVCC transactions, `INSERT … SELECT`, `ON CONFLICT`, `RETURNING`, `EXPLAIN [LOGICAL]`, and `CREATE MATERIALIZED VIEW` compiled directly to live DBSP views.
- **Durability & Schema Evolution**: CRC32C-checksummed pages and a hybrid physiological + full-page-image WAL with Analysis -> Redo -> logical Undo crash recovery, epoch-batched group commit, checkpoints that flush and fsync the CDC log *before* truncating `wal.log`, lazy `ALTER TABLE ADD COLUMN`, and `DROP TABLE`/`DROP INDEX` page reclamation.

## Documentation
- **[Architecture Deep Dive](docs/ARCHITECTURE.md)** — Layered design, Arrow CoW buffer pool mechanics, PAX page internals, B+ tree concurrency, MVCC, WAL recovery, vectorized execution, SQL layer, and page-size trade-offs.
- **[SQL Engine & CLI Reference](docs/SQL.md)** — Synchronous `sqlparser`-based SQL pipeline, supported SQL dialect, OLTP fast paths, optimizer, prepared statements, MVCC semantics, SQL ↔ DBSP materialized views, and `fdb-sql` REPL guide.
- **[On-Disk Storage Format Specification](docs/STORAGE_FORMAT.md)** — Database directory layout, exact byte offsets, alignment, `ByteView` encoding, page headers, WAL binary framing, and CDC segment/manifest formats.
- **[Logical Z-Set CDC Log](docs/CDC.md)** — Commit-time delta consolidation, slots and readers, gap-free snapshot bootstrap, retention and GC, configuration, and crash atomicity.
- **[DBSP Z-Sets & Incremental Views](docs/DBSP_ZSETS.md)** — Algebraic Z-sets, the three-layer design, incremental operators, and materialized view APIs.
- **[Implementation Plan & ADRs](docs/IMPLEMENTATION_PLAN.md)** — Design decisions, module map, verification matrix, and roadmap.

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

# Run release-mode HTAP concurrency stress test
cargo test --locked --release --test concurrency_tests

# Run 16 KB vs 32 KB vs 64 KB benchmark suite (preserving a 32 KB sample DB at /tmp/fdb_bench_32768)
cargo run --release --bin pax-bench -- --keep-sample

# Inspect and verify an on-disk database directory
# (`verify` also checks secondary index pages and the <db_dir>/cdc/ log)
cargo run --bin pax-inspect -- /tmp/fdb_bench_32768 verify
cargo run --bin pax-inspect -- /tmp/fdb_bench_32768 summary
cargo run --bin pax-inspect -- /tmp/fdb_bench_32768 tree orders
cargo run --bin pax-inspect -- /tmp/fdb_bench_32768 page 2
cargo run --bin pax-inspect -- /tmp/fdb_bench_32768 wal
```
