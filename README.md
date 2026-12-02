# `fdb`

An OLTP/HTAP database storage engine in Rust combining **mutable PAX (Partition Attributes Across) leaf pages inside a `RowId`-clustered B+ tree**, an **Apache Arrow Copy-on-Write buffer pool**, **append-only in-page MVCC**, **WAL + checkpoint crash recovery**, and **native DBSP Z-sets & incremental materialized views**.

## Key Features
- **Arrow-Native Mutable PAX Pages**: 16-byte aligned typed column arrays (`i32`, `i64`, `u64`, `f32`, `f64`, `Timestamp`, 1-bit packed `Bool`, Arrow validity bitmaps, and 16-byte Arrow `ByteView` / `StringView` descriptors with inline `≤ 12 B`, in-page `buf_idx = 0` heap, and chained overflow pages).
- **Apache Arrow CoW Buffer Pool**: Frames wrap 64-byte aligned `arrow_buffer::Buffer`s. Scans take ref-counted page snapshots and return dense Arrow batches with independently owned visible values. Writers use `Buffer::into_mutable()` for in-place writes when the buffer is uniquely owned.
- **Clustered B+ Tree with Stable `RowId`s**: Keyed by monotonic `u64` `RowId`, eliminating indirection tables across compactions and splits (with 80/20 sequential-append splits achieving ~89.8% fill factor).
- **Append-Only In-Page MVCC**: Snapshot Isolation, First-Updater-Wins conflict detection, same-txn in-place updates, Arrow `BooleanArray` visibility masks, and GC-horizon vacuuming.
- **Native DBSP Z-Sets Everywhere**: Every table is natively a DBSP Z-set table with a 16-byte aligned `weights: [i64; N]` column on every PAX leaf (projecting zero-copy as an Arrow `Int64Array`), alongside algebraic `ZSet`/`IndexedZSet`, columnar `ArrowZSetBatch`, storage-native MVCC `diff_zset(from_ts, to_ts)`, and live $O(|\Delta|)$ `DistinctView`, `GroupByView`, and bilinear `JoinView`.
- **Durability & Schema Evolution**: CRC32C-checksummed pages and hybrid physiological + FPI WAL with Analysis -> Redo -> Undo crash recovery, WAL-truncating checkpoints, and lazy `ALTER TABLE ADD COLUMN`.

## Documentation
- **[Architecture Deep Dive](docs/ARCHITECTURE.md)** — Layered design, Arrow CoW buffer pool mechanics, PAX page internals, B+ tree concurrency, MVCC, WAL recovery, and page-size trade-offs.
- **[On-Disk Storage Format Specification](docs/STORAGE_FORMAT.md)** — Exact byte offsets, alignment, `ByteView` encoding, page headers, and WAL binary framing.
- **[DBSP Z-Sets & Incremental Views](docs/DBSP_ZSETS.md)** — Algebraic Z-sets, `diff_zset`, durable Z-set tables, incremental operators, and materialized view APIs.
- **[Implementation Plan & ADRs](docs/IMPLEMENTATION_PLAN.md)** — Design decisions, module map, verification matrix, and roadmap.

## Quick Start

```bash
# Run full unit, PAX/Arrow, MVCC, DBSP, recovery, and HTAP concurrency test suites
cargo test --all-targets

# Run release-mode HTAP concurrency stress test
cargo test --release --test concurrency_tests

# Run 16 KB vs 32 KB vs 64 KB benchmark suite (preserving a 32 KB sample DB at /tmp/fdb_bench_32768)
cargo run --release --bin pax-bench -- --keep-sample

# Inspect and verify an on-disk database directory
cargo run --bin pax-inspect -- /tmp/fdb_bench_32768 verify
cargo run --bin pax-inspect -- /tmp/fdb_bench_32768 summary
cargo run --bin pax-inspect -- /tmp/fdb_bench_32768 tree orders
cargo run --bin pax-inspect -- /tmp/fdb_bench_32768 page 2
cargo run --bin pax-inspect -- /tmp/fdb_bench_32768 wal
```
