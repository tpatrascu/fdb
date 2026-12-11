# Embedding `fdb` in Rust

`fdb` is a synchronous Rust 2024 embedded OLTP/HTAP storage engine backed by Arrow-native mutable PAX
pages (`arrow-array` / `arrow-schema` v60). All public entry points are re-exported from the crate
root in [lib.rs](../src/lib.rs), while lower-level building blocks remain accessible through their
public submodules (such as `fdb::index::key` and `fdb::wal::recovery`).

This guide walks through the full Rust embedding surface — from opening a `Database` and running
transactional point operations, Arrow scans, SQL sessions, CDC consumers, and live DBSP views, to
thread safety, `Drop` semantics, and conflict-retry patterns.

- For configuration tuning details and defaults, see [CONFIGURATION.md](CONFIGURATION.md).
- For the full error taxonomy and recovery playbooks, see [ERRORS.md](ERRORS.md).
- For MVCC isolation semantics and group commit internals, see [TRANSACTIONS.md](TRANSACTIONS.md).
- For secondary index encoding and query planning, see [INDEXES.md](INDEXES.md) and
  [SQL_INTERNALS.md](SQL_INTERNALS.md).
- For vectorized pipelines and spill mechanics, see [EXECUTION.md](EXECUTION.md).

## Public API map

The crate root [lib.rs](../src/lib.rs) re-exports the engine surface across nine functional areas:

| Area | Root re-exports (`fdb::*`) | Source module |
| --- | --- | --- |
| Database & transactions | `Database`, `DbConfig`, `DatabaseStats`, `Transaction`, `OwnedTransaction` | [db.rs](../src/db.rs) |
| Schema & values | `TableId`, `IndexId`, `ViewId`, `RowId`, `TxnId`, `PageId`, `Lsn`, `Weight`, `DataType`, `ColumnDef`, `TableSchema`, `IndexDef`, `Value`, `OrdValue`, `Row`, `RowTuple`, `values_to_tuple` | [types.rs](../src/types.rs) |
| Errors | `Error`, `Result` | [error.rs](../src/error.rs) |
| Storage, WAL & hints | `DEFAULT_PAGE_SIZE`, `BufferPoolStats`, `FetchHint`, `GroupCommitConfig`, `WalStats`, `HintSweeperConfig`, `HintSweeperStats`, `HintSweepResult`, `VacuumStats`, `TableMorselPlan`, `ViewRefreshMode` | [page/mod.rs](../src/page/mod.rs), [buffer_pool.rs](../src/storage/buffer_pool.rs), [manager.rs](../src/wal/manager.rs), [hint_sweeper.rs](../src/mvcc/hint_sweeper.rs), [btree/mod.rs](../src/btree/mod.rs), [meta.rs](../src/page/meta.rs) |
| Arrow scans & predicates | `ArrowPaxBatch`, `PaxRangeCursor`, `PaxScanConfig`, `ColumnPredicate`, `NumericAggSummary`, `aggregate_i64_batches`, `aggregate_f64_batches`, `DEFAULT_CURSOR_CHUNK_LEAVES`, `DEFAULT_TARGET_BATCH_SIZE` | [exec/mod.rs](../src/exec/mod.rs) |
| Vectorized pipelines & spill | `ExecBatch`, `ExecBatchCoalescer`, `ExecContext`, `ExecutionConfig`, `ExecutionStats`, `AtomicExecutionStats`, `Pipeline`, `PipelineBatchIter`, `PipelineSource`, `VectorizedOp`, `PipelineSink`, `BoxedSource`, `BoxedOp`, `BoxedSink`, `execute_pipeline`, `execute_pipelines`, `VecExpr`, `ColumnarValue`, `MemoryManager`, `MemoryReservation`, `SpillManager`, `MergeCursor`, `MergeMode`, `DEFAULT_MEMORY_LIMIT_BYTES`, `DEFAULT_SPILL_TRIGGER_RATIO`, `DEFAULT_SPINE_MEM_BUDGET_BYTES`, `MAX_WORKER_THREADS` | [exec/mod.rs](../src/exec/mod.rs), [batch.rs](../src/exec/batch.rs), [pipeline/mod.rs](../src/exec/pipeline/mod.rs), [spill/mod.rs](../src/exec/spill/mod.rs) |
| SQL engine | `SqlSession`, `SqlResult`, `SqlBatchStream`, `PreparedStatement`, `ColumnMeta`, `CancelToken`, `ReadOnlyGuard` | [sql/mod.rs](../src/sql/mod.rs), [executor.rs](../src/sql/executor.rs), [planner.rs](../src/sql/planner.rs), [sql/types.rs](../src/sql/types.rs) |
| Logical CDC | `CdcConfig`, `CdcLog`, `CdcReader`, `CdcBatch`, `CdcEntry`, `CdcDdlEvent`, `CdcSlot`, `CdcStats`, `CdcDegradation`, `DEFAULT_CDC_SEGMENT_SIZE_BYTES`, `DEFAULT_CDC_MAX_RETENTION_BYTES`, `DEFAULT_CDC_WAL_CHUNK_ROWS`, `DEFAULT_CDC_WAL_CHUNK_BYTES`, `MIN_CDC_WAL_CHUNK_BYTES`, `DEFAULT_CDC_MAX_TXN_DELTA_ROWS`, `DEFAULT_CDC_MAX_TXN_DELTA_BYTES`, `MAX_FRAME_PAYLOAD_LEN` | [cdc/mod.rs](../src/cdc/mod.rs), [cdc/log.rs](../src/cdc/log.rs), [cdc/reader.rs](../src/cdc/reader.rs) |
| DBSP & live views | `AbelianGroup`, `ZSet`, `IndexedZSet`, `ArrowZSetBatch`, `Delay`, `Integrate`, `Differentiate`, `IncrementalFilter`, `IncrementalMap`, `IncrementalDistinct`, `IncrementalGroupBy`, `IncrementalJoin`, `AggSpec`, `AggValue`, `DistinctView`, `GroupByView`, `JoinView`, `RegisteredView` | [dbsp/mod.rs](../src/dbsp/mod.rs), [zset.rs](../src/dbsp/zset.rs), [operator.rs](../src/dbsp/operator.rs), [view.rs](../src/dbsp/view.rs) |

Two useful types are public in submodules rather than re-exported at the crate root:

- `fdb::wal::recovery::RecoveryResult` ([recovery.rs](../src/wal/recovery.rs)), returned by
  `Database::last_recovery()`.
- `fdb::index::key::{encode_key_prefix, encode_scan_bounds, prefix_successor}`
  ([key.rs](../src/index/key.rs)), used to build byte bounds for `index_scan_range()`.

## Opening and configuring a `Database`

`Database::open(dir, config)` ([db.rs](../src/db.rs)) creates a fresh database directory or recovers
an existing one. Open it once and share an `Arc<Database>` across threads, sessions, and owned
transactions.

```mermaid
flowchart LR
    OPEN["Database::open(dir, config)"] --> VALIDATE["Validate page_size,\nexec, and cdc configs"]
    VALIDATE --> LOCK["Create dir and acquire\nexclusive fdb.lock"]
    LOCK --> CHECK{"data.pax exists\nand non-empty?"}
    CHECK -- "No" --> INIT["Init MetaPage + Catalog\nand fsync data.pax + dir"]
    CHECK -- "Yes" --> RECOVER["Override config.page_size from disk,\nrun ARIES WAL recovery,\nproject WAL tail into cdc/"]
    INIT --> START["Start HintSweeper thread\nand return Database"]
    RECOVER --> START
```

Key behaviors of `Database::open`:

- **Exclusive directory lock**: `open` acquires an OS file lock on `<dir>/fdb.lock` via
  `acquire_directory_lock`. If another process or handle holds the lock, `open` retries briefly
  (50 attempts spaced 10 ms apart to absorb transient `fork`/`exec` races) and then fails with
  `Error::Io` (`ErrorKind::WouldBlock`).
- **Stored page size takes precedence on reopen**: `config.page_size` must be a power of two in
  `8192..=65536` (validated before touching disk). When reopening a non-empty `data.pax`, `open`
  reads the stored page size from page 0 (falling back to a checkpointed `MetaPage` in `wal.log` if
  needed) and replaces `config.page_size` with that on-disk value.
- **WAL recovery and CDC tail projection**: On reopen, `open` runs ARIES recovery (analysis, redo,
  undo), sanitizes any torn `.clog` tail, and projects committed WAL frames newer than
  `CdcLog::last_commit_ts()` into `<dir>/cdc/`. If projecting a frame fails, `open` does not fail
  the open call — it marks the CDC stream degraded (observable via `cdc_degradation()` and
  `cdc_stats()`).
- **Spill directory setup**: `SpillManager::open_for_database` initializes the temporary spill
  directory (`<dir>/tmp_spill` by default, or a private child under `config.exec.spill_dir`) and
  cleans up orphaned spill files from prior crashes.

### `DbConfig` overview

`DbConfig` ([db.rs](../src/db.rs)) collects all engine settings in one struct implementing `Default`:

| Field | Type | Default | Role |
| --- | --- | --- | --- |
| `page_size` | `usize` | `DEFAULT_PAGE_SIZE` (`32768`) | PAX page size in bytes (power of 2 in `8192..=65536`; only applies when creating a new DB). |
| `buffer_pool_pages` | `usize` | `512` | Number of 64-byte aligned Arrow frames in `BufferPool` (clamped to a minimum of `16`). |
| `avg_varlen_budget` | `u32` | `32` | Default per-slot local heap byte reservation per variable-length column on PAX leaves. |
| `sync_on_commit` | `bool` | `true` | Whether durable WAL commits call `fdatasync`. |
| `hint_sweeper` | `HintSweeperConfig` | `enabled: true`, `quiet_read_stamping: true`, `sweep_interval_ms: 100`, `max_queue_len: 4096`, `batch_pages_per_tick: 32` | Controls lazy inline quiet-read hint stamping and the background hint-sweeper thread. |
| `group_commit` | `GroupCommitConfig` | `enabled: true`, `max_delay_us: 0`, `max_batch_size: 64`, `auto_flush_bytes: 1 MiB` | Epoch-based WAL `fdatasync` coalescing when `sync_on_commit` is `true`. |
| `exec` | `ExecutionConfig` | `memory_limit_bytes: 512 MiB`, `spill_trigger_ratio: 0.75`, `spill_dir: None`, `worker_threads: available_parallelism`, `target_batch_size: 4096`, `cursor_chunk_leaves: 64`, `spine_mem_budget_bytes: 32 MiB` | Parallel pipeline workers, scan batching, memory limits, and spill configuration. |
| `cdc` | `CdcConfig` | `enabled: false`, `segment_size_bytes: 64 MiB`, `max_retention_bytes: 4 GiB`, `wal_chunk_rows: 4096`, `wal_chunk_bytes: 8 MiB`, `max_txn_frame_bytes: 256 MiB`, `max_txn_delta_rows: 8 Mi`, `max_txn_delta_bytes: 1 GiB`, `sync_on_append: false` | Logical Z-set CDC segment sizing, retention backstop, WAL chunking, and per-transaction delta limits. |

See [CONFIGURATION.md](CONFIGURATION.md) for validation rules and workload tuning guidance.

### `Database` introspection, maintenance, and DDL methods

#### Introspection and telemetry ([db.rs](../src/db.rs))

| Method | Signature | Description |
| --- | --- | --- |
| `dir` | `(&self) -> &Path` | Database directory path. |
| `config` | `(&self) -> &DbConfig` | Effective `DbConfig` (with on-disk `page_size` resolved). |
| `memory_manager` | `(&self) -> &Arc<MemoryManager>` | Shared execution memory tracker. |
| `spill_manager` | `(&self) -> &Arc<SpillManager>` | Shared temporary spill file manager. |
| `last_recovery` | `(&self) -> Option<&RecoveryResult>` | Recovery report from `Database::open` (`None` for a freshly created database). |
| `latest_commit_ts` | `(&self) -> u64` | Latest published commit timestamp. |
| `hint_sweeper_stats` | `(&self) -> HintSweeperStats` | Cumulative hint-bit stamping counters. |
| `wal_stats` | `(&self) -> WalStats` | Cumulative WAL and group-commit counters. |
| `cdc_stats` | `(&self) -> CdcStats` | Logical CDC log telemetry snapshot. |
| `cdc_degradation` | `(&self) -> Option<CdcDegradation>` | First recorded CDC stream degradation cause, if degraded. |
| `stats` | `(&self) -> DatabaseStats` | Combined snapshot of storage, buffer pool, MVCC visibility, sweeper, WAL, and CDC counters. |

#### `DatabaseStats` reference ([db.rs](../src/db.rs))

`Database::stats()` returns a point-in-time `DatabaseStats` snapshot combining all subsystem metrics:

| Field | Type | Meaning |
| --- | --- | --- |
| `page_size` | `usize` | Effective database page size in bytes. |
| `total_pages_allocated` | `u32` | Next page ID allocator high-water mark (`data.pax` page count). |
| `table_count` | `usize` | Number of tables currently in the catalog. |
| `latest_commit_ts` | `u64` | Latest published MVCC commit timestamp. |
| `current_lsn` | `Lsn` | Most recently allocated WAL LSN. |
| `buffer_pool` | `BufferPoolStats` | `capacity_pages`, `resident_pages`, `hits`, `misses`, `evictions`, `arrow_snapshots`, `inplace_mutations`, `cow_clones` ([buffer_pool.rs](../src/storage/buffer_pool.rs)). |
| `visibility_fast_path_hits` | `u64` | Leaves satisfied via the all-visible `max_commit_ts` fast path. |
| `visibility_slow_path_scans` | `u64` | Leaves requiring per-slot MVCC visibility evaluation. |
| `hint_sweeper` | `HintSweeperStats` | `pages_inspected`, `pages_hinted`, `slots_hinted`, `quiet_read_pages_hinted`, `vacuum_pages_hinted`, `bg_pages_hinted`, `explicit_pages_hinted`, `skipped_busy_pages` ([hint_sweeper.rs](../src/mvcc/hint_sweeper.rs)). |
| `wal` | `WalStats` | `records_appended`, `bytes_written`, `write_flushes`, `sync_epochs`, `sync_epoch_errors`, `synced_commits`, `max_commits_per_sync`, `synced_waiters`, `piggybacked_waiters`, `fast_path_syncs`, `max_waiters_per_sync` ([manager.rs](../src/wal/manager.rs)). |
| `cdc` | `CdcStats` | `segments`, `bytes_retained`, `last_commit_ts`, `min_available_commit_ts`, `min_pinned_commit_ts`, `total_batches_appended`, `segments_gc_deleted`, `segments_gc_unlink_failures`, `degraded`, `degraded_retryable` ([cdc/mod.rs](../src/cdc/mod.rs)). |

#### Maintenance APIs ([db.rs](../src/db.rs))

| Method | Signature | Behavior |
| --- | --- | --- |
| `checkpoint` | `(&self) -> Result<Lsn>` | Acquires `checkpoint_gate.write()`, flushes and fsyncs `<dir>/cdc/`, persists the catalog, flushes WAL and all dirty buffer pool pages, writes `WalRecord::Checkpoint` + `MetaPage`. **Truncates `wal.log` only when no transactions are active and CDC is not retryably degraded**; otherwise appends a non-truncating checkpoint so active transactions and unprojected WAL CDC frames remain safe. |
| `vacuum` | `(&self, table_id: TableId) -> Result<VacuumStats>` | Reclaims dead MVCC row versions older than `oldest_active_read_ts()`, compacts fragmented PAX leaves, stamps hint bits, and prunes dead entries from all secondary indexes on `table_id` in bounded batches of 256. Returns `VacuumStats` (`pages_scanned`, `slots_reclaimed`, `pages_compacted`, `overflow_chains_freed`, `index_entries_reclaimed`, `pages_hinted`, `hints_stamped`). |
| `sweep_hints` | `(&self, table_id: TableId) -> Result<HintSweepResult>` | Synchronously stamps `xmin_committed_hint` and leaf `max_commit_ts` on all PAX leaves of `table_id` without writing WAL records. Returns `HintSweepResult` (`pages_scanned`, `pages_hinted`, `slots_hinted`). |
| `sweep_all_hints` | `(&self) -> Result<HintSweepResult>` | Runs `sweep_hints` across every table currently in the catalog and sums the results. |

#### Table and index DDL APIs ([db.rs](../src/db.rs))

All DDL operations take `commit_ddl_gate.write()` and `catalog_persist_lock` to serialize catalog
updates with commits. Operations that rebuild or reclaim trees (`create_index`, `drop_index`,
`drop_table`) also take `checkpoint_gate.write()` and reject if any transaction is currently active.

| Method | Signature | Notes & constraints |
| --- | --- | --- |
| `create_table` | `(&self, name: impl Into<String>, columns: Vec<ColumnDef>) -> Result<TableId>` | Validates `TableSchema`, initializes an empty root leaf, persists catalog, and emits `CdcDdlEvent::CreateTable`. Fails with `Error::TableAlreadyExists` or `Error::InvalidSchema`. |
| `create_table_with_indexes` | `(&self, name: impl Into<String>, columns: Vec<ColumnDef>, index_specs: Vec<(String, Vec<usize>, bool, bool)>) -> Result<(TableId, Vec<IndexId>)>` | Atomically creates a table and its initial indexes. Each tuple is `(name, column_indices, unique, is_primary)`. Primary key columns must be `NOT NULL` and at most one index may have `is_primary == true`. |
| `alter_table_add_column` | `(&self, table_id: TableId, col: ColumnDef) -> Result<u32>` | Appends a column and returns the new `schema_version`. A `NOT NULL` added column **must** set `ColumnDef::with_default(...)`. Existing PAX leaves upgrade lazily on write/vacuum. Emits `CdcDdlEvent::AddColumn`. |
| `drop_table` | `(&self, name: &str) -> Result<()>` | Drops the table, its secondary indexes, and reclaims all table/index/overflow pages. Rejects with `Error::SqlExec` if **any transaction is active** or if any registered DBSP view depends on the table. Emits `CdcDdlEvent::DropTable`. |
| `table_id` | `(&self, name: &str) -> Result<TableId>` | Looks up a table ID by exact name (`Error::TableNotFound` if missing). |
| `table_schema` | `(&self, table_id: TableId) -> Result<TableSchema>` | Clones the current `TableSchema` (`table_id`, `name`, `version`, `columns`). |
| `table_schema_version` | `(&self, table_id: TableId) -> Result<u32>` | Lightweight read of `schema.version` without cloning `TableSchema`. |
| `list_tables` | `(&self) -> Vec<String>` | Sorted list of all table names. |
| `table_exists` | `(&self, name: &str) -> bool` | Checks whether a table with `name` exists. |
| `create_index` | `(&self, name: impl Into<String>, table_id: TableId, column_indices: Vec<usize>, unique: bool) -> Result<IndexId>` | Backfills all currently visible rows into a secondary B+ tree index. Rejects if any transaction is active (`Error::SqlExec`) or if duplicate non-null keys exist when `unique == true` (`Error::UniqueViolation`). |
| `drop_index` | `(&self, name: &str) -> Result<()>` | Removes a secondary index and reclaims its pages. Rejects if any transaction is active or if `IndexDef::is_primary` is `true`. |
| `index_exists` | `(&self, name: &str) -> bool` | Checks whether an index with `name` exists. |
| `index_by_name` | `(&self, name: &str) -> Result<IndexDef>` | Returns the `IndexDef` for `name` (`Error::IndexNotFound` if missing). |
| `index_def` | `(&self, index_id: IndexId) -> Result<IndexDef>` | Returns the `IndexDef` for `index_id` (`Error::IndexIdNotFound` if missing). |
| `list_indexes` | `(&self, table_id: TableId) -> Result<Vec<IndexDef>>` | Lists all indexes attached to `table_id` (`Error::TableIdNotFound` if missing). |
| `all_indexes` | `(&self) -> Vec<IndexDef>` | Lists all indexes across all tables, sorted by `IndexId`. |

### Data types and `Value` mapping ([types.rs](../src/types.rs))

Every `ColumnDef` pairs a column name, `DataType`, `nullable: bool`, and optional `default: Option<Value>`
(set via `ColumnDef::new(name, data_type, nullable).with_default(val)`).

| `fdb::DataType` | `fdb::Value` variant | Arrow 60 `DataType` |
| --- | --- | --- |
| `DataType::Bool` | `Value::Bool(bool)` | `Boolean` |
| `DataType::Int32` | `Value::Int32(i32)` | `Int32` |
| `DataType::Int64` | `Value::Int64(i64)` | `Int64` |
| `DataType::UInt64` | `Value::UInt64(u64)` | `UInt64` |
| `DataType::Float32` | `Value::Float32(f32)` | `Float32` |
| `DataType::Float64` | `Value::Float64(f64)` | `Float64` |
| `DataType::Timestamp` | `Value::Timestamp(i64)` (microseconds) | `Timestamp(Microsecond, None)` |
| `DataType::VarChar` | `Value::VarChar(String)` | `Utf8View` |
| `DataType::VarBytes` | `Value::VarBytes(Vec<u8>)` | `BinaryView` |
| *(nullable column)* | `Value::Null` | Arrow null bitmap entry |

`OrdValue(Value)` wraps `Value` with a total ordering (`f32::total_cmp` / `f64::total_cmp` and
bit-level `Hash`) so rows can serve as keys in `ZSet<RowTuple>` and `IndexedZSet<K, V>`. Use
`values_to_tuple(&[Value]) -> RowTuple` to convert a slice of values into a `RowTuple`.

## `Transaction<'db>` vs `OwnedTransaction`

Both transaction handles provide identical Snapshot Isolation read/write semantics: each sees a
consistent MVCC snapshot at `read_ts()` plus its own uncommitted writes. They differ in ownership
and read-only completion:

| Property | `Transaction<'db>` | `OwnedTransaction` |
| --- | --- | --- |
| Constructor | `db.begin_txn()` (`&Database`) | `db.begin_owned_txn()` (`&Arc<Database>`) |
| Lifetime | Borrows `Database` for `'db` | `'static` (clones `Arc<Database>`) |
| Access database handle | *(borrow already held by caller)* | `txn.db() -> &Arc<Database>` |
| Zero-WAL read-only finish | **Not available** (dropping logs `TxnAbort`, committing logs `TxnCommit`) | `txn.finish_readonly() -> Result<()>` (no WAL write when no rows were written) |
| Typical use | Short-lived lexical write transactions | Stateful sessions (`SqlSession`), CDC snapshot bootstrap (`create_cdc_slot_with_snapshot`), zero-WAL read snapshots, moving a handle across threads |

```mermaid
stateDiagram-v2
    [*] --> Active: "begin_txn() / begin_owned_txn()"
    Active --> Active: "get / scan / insert / update / delete"
    Active --> AbortOnly: "Unrecoverable write error\nor delta cap / CDC race"
    AbortOnly --> AbortOnly: "Any op returns Error::TxnNeedsAbort"
    Active --> Committed: "commit(self) -> Ok(commit_ts)"
    Active --> Aborted: "abort(self) or Drop\n(writes WalRecord::TxnAbort)"
    AbortOnly --> Aborted: "abort(self) or Drop"
    Active --> FinishedReadOnly: "OwnedTransaction::finish_readonly(self)\n(no WAL write if read-only)"
    Committed --> [*]
    Aborted --> [*]
    FinishedReadOnly --> [*]
```

### Transaction methods ([db.rs](../src/db.rs))

Both `Transaction<'db>` and `OwnedTransaction` expose the same core methods (plus `db()` and
`finish_readonly()` on `OwnedTransaction` only):

| Method | Signature | Behavior |
| --- | --- | --- |
| `txn_id` | `(&self) -> TxnId` | Monotonic transaction identifier. |
| `read_ts` | `(&self) -> u64` | MVCC snapshot timestamp captured at `begin`. |
| `insert` | `(&mut self, table_id: TableId, values: Vec<Value>) -> Result<RowId>` | Validates row schema and unique indexes, inserts into PAX B+ tree and secondary indexes, returns the stable clustered `RowId`. |
| `get` | `(&self, table_id: TableId, row_id: RowId) -> Result<Option<Row>>` | Point lookup by `RowId`; returns `Ok(None)` if no version is visible in this snapshot. |
| `get_projected` | `(&self, table_id: TableId, row_id: RowId, projection: Option<&[usize]>) -> Result<Option<Row>>` | Point lookup materializing only the requested zero-based column indices (in the requested order). |
| `update` | `(&mut self, table_id: TableId, row_id: RowId, updates: &[(usize, Value)]) -> Result<bool>` | Updates the listed `(col_idx, value)` pairs on `row_id`. Returns `Ok(true)` if updated, `Ok(false)` if not visible, or `Err(Error::WriteConflict { .. })` on a concurrent write-write conflict. Skips index inserts for indexes whose key columns did not change. |
| `delete` | `(&mut self, table_id: TableId, row_id: RowId) -> Result<bool>` | Logically deletes `row_id` under MVCC (`Ok(true)` if visible and deleted, `Ok(false)` if not visible, `Err(Error::WriteConflict { .. })` on conflict). |
| `index_get` | `(&self, index_id: IndexId, key_values: &[Value]) -> Result<Vec<RowId>>` | Returns candidate `RowId`s matching an exact key or leading prefix in a secondary index. **Callers must verify MVCC visibility and current column values via `get` / `get_projected`.** |
| `index_scan_range` | `(&self, index_id: IndexId, lower: &[u8], upper: Option<&[u8]>, on_row_id: impl FnMut(RowId) -> Result<bool>) -> Result<()>` | Streams candidate `RowId`s in half-open encoded byte bounds `[lower, upper)`. Callbacks run outside index locks; return `Ok(false)` to stop early. Encode bounds with `fdb::index::key::encode_scan_bounds` or `encode_key_prefix`. |
| `find_unique_conflict` | `(&self, index_id: IndexId, key_values: &[Value]) -> Result<Option<RowId>>` | Checks whether a unique index has a visible conflicting row (`Ok(Some(row_id))`), a concurrent uncommitted/newer conflict (`Err(Error::WriteConflict)`), or none (`Ok(None)`). Always returns `Ok(None)` if any value in `key_values` is `Value::Null`. |
| `commit` | `(mut self) -> Result<u64>` | Consumes the handle, writes WAL (`LogicalDeltaChunk`s + `TxnCommit`), flushes/syncs via group commit, publishes visibility, appends CDC frame, applies registered DBSP views, and returns `commit_ts`. |
| `abort` | `(mut self) -> Result<()>` | Consumes the handle, logs `WalRecord::TxnAbort`, undoes all in-page writes, and deletes newly inserted index entries. |
| `finish_readonly` | `(mut self) -> Result<()>` *(only on `OwnedTransaction`)* | Removes the transaction from the active set without writing a WAL record. If any rows were written, falls back to normal `abort()`. |

### Insert, update, index lookup, and read example

Use `begin_txn()` when the transaction can borrow the database handle. Use `begin_owned_txn()` when
state needs to own the transaction or when you want a zero-WAL read-only snapshot via
`finish_readonly()`. Both forms read from an MVCC snapshot and see their own writes. The example
takes a fresh database directory as its first argument.

```rust
use std::sync::Arc;

use fdb::index::key::encode_scan_bounds;
use fdb::{ColumnDef, DataType, Database, DbConfig, Value};

fn main() -> fdb::Result<()> {
    let path = std::env::args_os().nth(1).expect("pass a fresh database directory");
    let db = Arc::new(Database::open(path, DbConfig::default())?);
    let (table, index_ids) = db.create_table_with_indexes(
        "accounts",
        vec![
            ColumnDef::new("owner", DataType::VarChar, false),
            ColumnDef::new("balance", DataType::Int64, false),
        ],
        vec![("idx_owner".into(), vec![0], true, false)],
    )?;
    let idx_owner = index_ids[0];

    let mut write = db.begin_txn();
    let id = write.insert(table, vec![Value::VarChar("alice".into()), Value::Int64(500)])?;
    assert!(write.update(table, id, &[(1, Value::Int64(650))])?);
    let commit_ts = write.commit()?;

    let read = db.begin_owned_txn();
    assert!(read.read_ts() >= commit_ts);
    let row = read.get(table, id)?.expect("committed account");
    assert_eq!(row.values[1], Value::Int64(650));

    // Secondary index lookups return candidate RowIds; recheck visibility via get/get_projected.
    let (lower, upper) = encode_scan_bounds(
        &[],
        Some((&Value::VarChar("a".into()), true)),
        Some((&Value::VarChar("b".into()), false)),
    )
    .expect("satisfiable bounds");
    let mut matched = Vec::new();
    read.index_scan_range(idx_owner, &lower, upper.as_deref(), |rid| {
        if let Some(r) = read.get_projected(table, rid, Some(&[0, 1]))? {
            matched.push(r);
        }
        Ok(true)
    })?;
    assert_eq!(matched.len(), 1);
    assert_eq!(matched[0].values[0], Value::VarChar("alice".into()));

    // Project the balance column by its zero-based position in the table schema.
    let batches = read.scan_all_arrow(table, Some(&[1]))?;
    read.finish_readonly()?;
    let rows: usize = batches
        .into_iter()
        .map(|batch| batch.into_record_batch().num_rows())
        .sum();
    assert_eq!(rows, 1);
    Ok(())
}
```

End read snapshots promptly so `oldest_active_read_ts()` advances, allowing `vacuum()` to reclaim
dead versions, `checkpoint()` to truncate `wal.log`, and DDL (`create_index`, `drop_index`,
`drop_table`) to succeed.

## Arrow batch scans, cursors, and morsel parallelism

Both `Transaction<'db>` and `OwnedTransaction` expose four Arrow-native scan methods over
half-open `Range<RowId>` ranges ([db.rs](../src/db.rs), [exec/mod.rs](../src/exec/mod.rs)):

| Method | Return type | When to use |
| --- | --- | --- |
| `scan_all_arrow(table_id, projection)` | `Result<Vec<ArrowPaxBatch>>` | Full-table scan (`RowId(0)..RowId(u64::MAX)`, `include_row_id = false`) collected into memory. |
| `scan_arrow(table_id, range, projection, include_row_id)` | `Result<Vec<ArrowPaxBatch>>` | Range scan collected into coalesced `ArrowPaxBatch`es (targeting `config.exec.target_batch_size` rows). |
| `scan_arrow_streaming(table_id, range, projection, include_row_id, on_batch)` | `Result<()>` | Callback-driven streaming scan; return `Ok(false)` from `on_batch` to stop early. |
| `pax_cursor(table_id, range, projection, include_row_id)` | `Result<PaxRangeCursor<'_>>` | Pull-based cursor with full control over coalesced (`next_batch()`) vs per-leaf (`next_leaf_batch()`) batching. |

When `include_row_id` is `true`, column `0` of every emitted `RecordBatch` is `_row_id: UInt64`,
followed by the projected user columns. All returned `RecordBatch`es are **detached** from the
buffer pool (page buffers are released before the batch is handed back, and `Utf8View`/`BinaryView`
columns are compacted via `.gc()`), so batches own their data and may safely outlive the
transaction.

### `PaxRangeCursor<'a>` and `ArrowPaxBatch` ([exec/mod.rs](../src/exec/mod.rs))

`PaxRangeCursor<'a>` snapshots bounded chunks of leaves (`config.exec.cursor_chunk_leaves`,
ramping from 4 up to the configured max) under a brief `smo_lock.read()` and releases the lock
before visibility extraction and Arrow coalescing.

- **Pick one batching mode per cursor**: Call either `next_batch()` (coalesced to
  `target_batch_size`) or `next_leaf_batch()` (one detached `RecordBatch` per non-empty leaf) for
  the lifetime of a cursor — do not mix them on the same cursor instance.
- **Sticky failure semantics**: If a read fails, the cursor marks itself failed and drops buffered
  leaves; any subsequent poll returns `Err(Error::ScanCursorFailed)`.
- **Borrow-checked transaction lifetime**: `PaxRangeCursor<'a>` borrows `&'a Transaction` or
  `&'a OwnedTransaction`, preventing `commit()`, `abort()`, or `finish_readonly()` while the cursor
  is still alive.

`ArrowPaxBatch` wraps a detached `RecordBatch` of MVCC-visible rows and provides:

- `ArrowPaxBatch::new(batch)`, `batch(&self) -> &RecordBatch`, `into_record_batch(self) -> RecordBatch`,
  `visible_count(&self) -> usize`
- `filter_visible(&self) -> Result<RecordBatch>` (clones the dense visible `RecordBatch`)
- `filter_with_predicate(&self, pred: &ColumnPredicate) -> Result<RecordBatch>`

`ColumnPredicate` supports vectorized Arrow evaluation (`Eq`, `Ne`, `Lt`, `Le`, `Gt`, `Ge`,
`IsNull`, `IsNotNull`, `And`, `Or`), and `aggregate_i64_batches` / `aggregate_f64_batches` compute
a `NumericAggSummary` (`count`, `sum_i64`, `min_i64`, `max_i64`, `sum_f64`, `min_f64`, `max_f64`)
across `&[ArrowPaxBatch]` with optional `ColumnPredicate` pushdown.

### Morsel-parallel Arrow scans (`Database::split_table_morsels`)

`Database::split_table_morsels(table_id, range, target_morsels)` ([db.rs](../src/db.rs),
[btree/mod.rs](../src/btree/mod.rs)) partitions `range` into disjoint half-open `Range<RowId>`
morsels by walking only internal B+ tree nodes (zero leaf I/O for trees of height ≥ 2), returning a
`TableMorselPlan`:

| Field | Type | Meaning |
| --- | --- | --- |
| `morsels` | `Vec<Range<RowId>>` | Disjoint, contiguous half-open `RowId` ranges covering the input `range`. |
| `est_leaf_count` | `usize` | Estimated overlapping PAX leaves (exact for tree height ≤ 2). |
| `est_row_count` | `usize` | Estimated live rows in `range`. |
| `tree_height` | `usize` | B+ tree height (`1` for a single root leaf; `0` if the input range is empty). |

Because `OwnedTransaction` and `Transaction<'db>` are `Sync`, worker threads inside
`std::thread::scope` can share `&OwnedTransaction` to scan disjoint morsels in parallel under one
consistent MVCC snapshot:

```rust
use std::sync::Arc;

use fdb::{
    ColumnDef, ColumnPredicate, DataType, Database, DbConfig, RowId, Value, aggregate_i64_batches,
};

fn main() -> fdb::Result<()> {
    let path = std::env::args_os().nth(1).expect("pass a fresh database directory");
    let db = Arc::new(Database::open(path, DbConfig::default())?);
    let table = db.create_table(
        "metrics",
        vec![
            ColumnDef::new("region", DataType::VarChar, false),
            ColumnDef::new("value", DataType::Int64, false),
        ],
    )?;

    let mut w = db.begin_txn();
    for i in 0..200_i64 {
        let region = if i % 2 == 0 { "east" } else { "west" };
        w.insert(table, vec![Value::VarChar(region.into()), Value::Int64(i)])?;
    }
    w.commit()?;

    let plan = db.split_table_morsels(table, RowId(0)..RowId(u64::MAX), 4)?;
    let pred = ColumnPredicate::Eq {
        col: 0,
        value: Value::VarChar("east".into()),
    };

    let snap = db.begin_owned_txn();
    let total_sum: i64 = std::thread::scope(|scope| -> fdb::Result<i64> {
        let handles: Vec<_> = plan
            .morsels
            .iter()
            .map(|morsel| {
                let snap_ref = &snap;
                let pred_ref = &pred;
                let range = morsel.clone();
                scope.spawn(move || -> fdb::Result<i64> {
                    let mut cursor = snap_ref.pax_cursor(table, range, Some(&[0, 1]), false)?;
                    let mut batches = Vec::new();
                    while let Some(rb) = cursor.next_batch()? {
                        batches.push(fdb::ArrowPaxBatch::new(rb));
                    }
                    let summary = aggregate_i64_batches(&batches, 1, Some(pred_ref))?;
                    Ok(summary.sum_i64)
                })
            })
            .collect();

        let mut sum = 0;
        for h in handles {
            sum += h.join().expect("worker thread panicked")?;
        }
        Ok(sum)
    })?;
    snap.finish_readonly()?;

    // Sum of even integers in 0..200 is 2 * (0 + 1 + ... + 99) = 9900.
    assert_eq!(total_sum, 9900);
    Ok(())
}
```

### Vectorized pipeline and out-of-core execution building blocks

For contributors and advanced embedders constructing custom push pipelines directly on top of the
execution runtime, `src/lib.rs` re-exports the core primitives from [exec/mod.rs](../src/exec/mod.rs),
[batch.rs](../src/exec/batch.rs), [pipeline/mod.rs](../src/exec/pipeline/mod.rs), and
[spill/mod.rs](../src/exec/spill/mod.rs):

| Symbol(s) | Role |
| --- | --- |
| `ExecBatch`, `ExecBatchCoalescer` | Universal Arrow `RecordBatch` + optional non-null `Int64Array` Z-set weights (`slice`, `filter`, `take`, `negate`, `drop_zero_weights`, batch coalescing). |
| `ExecContext<'a>` | Shared read-only query context carrying `&Database`, `&OwnedTransaction`, `params`, `ExecutionConfig`, `AtomicExecutionStats`, cancellation `&AtomicBool`, `MemoryManager`, and `SpillManager`. |
| `Pipeline`, `PipelineBatchIter`, `execute_pipeline`, `execute_pipelines` | Synchronous morsel-driven push-pipeline scheduler (`Source -> VectorizedOp* -> Sink`) and lazy pull iterator. |
| `PipelineSource`, `VectorizedOp`, `PipelineSink`, `BoxedSource`, `BoxedOp`, `BoxedSink` | Extensible operator traits and type-erased wrappers. |
| `VecExpr`, `ColumnarValue` | Vectorized Arrow expression tree and array/scalar evaluation result. |
| `MemoryManager`, `MemoryReservation`, `SpillManager`, `MergeCursor`, `MergeMode` | Bounded-memory accounting (RAII reservations tied to `ExecutionConfig::memory_limit_bytes`), ephemeral spill files, and k-way sorted run merging. |
| `ExecutionStats`, `AtomicExecutionStats` | Per-query counters (`rows_scanned`, `batches_processed`, `pipelines_executed`, `peak_memory_bytes`, `bytes_spilled`, `spill_files_created`, `spine_compactions`). |

See [EXECUTION.md](EXECUTION.md) for the full push-pipeline lifecycle and spill protocol.

## Executing SQL with `SqlSession`

`SqlSession` ([sql/mod.rs](../src/sql/mod.rs)) wraps an `Arc<Database>` with an optional active
`OwnedTransaction` (`BEGIN`..`COMMIT`/`ROLLBACK`) and per-statement execution telemetry. Use one
`SqlSession` per concurrent SQL transaction context.

### `SqlSession` methods ([sql/mod.rs](../src/sql/mod.rs))

| Method | Signature | Description |
| --- | --- | --- |
| `new` | `(db: Arc<Database>) -> Self` | Create a new autocommit SQL session. |
| `db` | `(&self) -> &Arc<Database>` | Borrow the underlying `Arc<Database>`. |
| `in_transaction` | `(&self) -> bool` | `true` when an explicit `BEGIN` transaction is open. |
| `last_exec_stats` | `(&self) -> ExecutionStats` | Telemetry from the most recent materialized call (`execute`, `execute_params`, `execute_prepared`, or the final statement of `execute_batch`). Streaming queries report stats via `SqlBatchStream::stats()`. |
| `execute` | `(&mut self, sql: &str) -> Result<SqlResult>` | Parse, bind, plan, and execute one SQL statement. |
| `execute_params` | `(&mut self, sql: &str, params: &[Value]) -> Result<SqlResult>` | Execute one SQL statement with positional parameters (`$1`, `$2`, ...). |
| `execute_batch` | `(&mut self, sql: &str) -> Result<Vec<SqlResult>>` | Split and execute one or more semicolon-separated SQL statements sequentially. |
| `prepare` | `(&self, sql: &str) -> Result<PreparedStatement>` | Parse, bind, optimize, and plan once for zero-replan repeated execution. Captures catalog version stamps (`schema_stamps`, `view_stamps`, `index_stamps`) and binds to the originating `Database` handle. |
| `execute_prepared` | `(&mut self, stmt: &PreparedStatement, params: &[Value]) -> Result<SqlResult>` | Re-validates database handle and catalog stamps, then executes `stmt` with `params`. |
| `execute_stream` | `(&self, sql: &str) -> Result<SqlBatchStream<'_>>` | Lazy vectorized stream for a read-only query (`SELECT`, `EXPLAIN`, `SHOW`, `DESCRIBE`). Rejects DML/DDL with `Error::SqlExec`. |
| `execute_stream_params` | `(&self, sql: &str, params: &[Value]) -> Result<SqlBatchStream<'_>>` | Parameterized lazy vectorized stream. |
| `execute_stream_params_with_token` | `(&self, sql: &str, params: &[Value], cancel: CancelToken) -> Result<SqlBatchStream<'_>>` | Like `execute_stream_params`, with a caller-supplied `CancelToken` active during eager upstream pipeline breakers (sorts, hash builds, CTE spools) as well as subsequent batch pulls. |
| `execute_prepared_stream` | `(&self, stmt: &PreparedStatement, params: &[Value]) -> Result<SqlBatchStream<'_>>` | Stream a previously prepared read-only statement. |
| `execute_prepared_stream_with_token` | `(&self, stmt: &PreparedStatement, params: &[Value], cancel: CancelToken) -> Result<SqlBatchStream<'_>>` | Stream a prepared read-only statement with an upfront `CancelToken`. |

### `SqlResult` variants ([sql/mod.rs](../src/sql/mod.rs))

```rust
pub enum SqlResult {
    Query {
        columns: Vec<ColumnMeta>, // name, data_type, nullable
        rows: Vec<Vec<Value>>,
    },
    Mutation {
        rows_affected: u64,
    },
    CommandOk {
        tag: String,
    },
}
```

- `SqlResult::Query` is returned by `SELECT`, `SHOW TABLES`, `SHOW INDEXES`, `DESCRIBE`, `EXPLAIN`,
  and DML statements with a `RETURNING` clause.
- `SqlResult::Mutation` is returned by `INSERT`, `UPDATE`, and `DELETE` without `RETURNING`.
- `SqlResult::CommandOk` is returned by DDL, `BEGIN`, `COMMIT`, `ROLLBACK`, `VACUUM`, and
  `CHECKPOINT`.
- `SqlResult::format_pretty(&self) -> String` formats any variant as an ASCII table or status line.

### Streaming queries, `CancelToken`, and `ReadOnlyGuard` ([executor.rs](../src/sql/executor.rs))

`SqlBatchStream<'a>` implements `Iterator<Item = Result<ExecBatch>>` and also exposes:

- `next_batch(&mut self) -> Option<Result<ExecBatch>>`
- `columns(&self) -> &[ColumnMeta]` and `schema(&self) -> SchemaRef` (every emitted `ExecBatch` is
  zero-copy schema-aligned to match `schema()`)
- `stats(&self) -> ExecutionStats`
- `cancel(&self)` and `cancel_token(&self) -> CancelToken`

`CancelToken` wraps `Arc<AtomicBool>` (`new()`, `cancel()`, `is_cancelled()`, `flag()`). Calling
`cancel()` from any thread stops a running stream cleanly:

- If cancelled **before or during** the eager breaker phase of `execute_stream_params_with_token` /
  `execute_prepared_stream_with_token`, opening the stream returns `Err(Error::Cancelled)`.
- If cancelled **after** the stream is open, the next `next_batch()` poll releases the owned MVCC
  snapshot and returns `None` (or stops an in-progress batch early).

An autocommit `SqlBatchStream` owns a `ReadOnlyGuard` ([executor.rs](../src/sql/executor.rs))
wrapping an `OwnedTransaction`. `ReadOnlyGuard` is also re-exported for direct Rust callers who want
RAII `finish_readonly()` cleanup (`ReadOnlyGuard::new(txn)`, `txn()`, `finish(self)`). While an
autocommit stream is open, its snapshot pins `oldest_active_read_ts()`, so concurrent `DROP TABLE` /
`DROP INDEX` fail and `vacuum()` cannot reclaim newer dead versions until the stream is drained,
cancelled, or dropped. Note that `PointGet` and metadata streams (`EXPLAIN`/`SHOW`/`DESCRIBE`)
materialize eagerly and do not keep a snapshot pinned while iterating.

Pipeline-backed streams also re-validate their `PreparedStatement` catalog stamps before **every**
batch, so a concurrent `ALTER TABLE ADD COLUMN` or `DROP MATERIALIZED VIEW` surfaces as an invalidation
error on the next poll rather than producing mismatched columns. See
[prepared statement invalidation](SQL.md#diagnosing-prepared-statement-invalidation) for the full
list of invalidating changes.

### Prepared and streaming SQL example

```rust
use std::sync::Arc;

use fdb::{CancelToken, Database, DbConfig, SqlResult, SqlSession, Value};

fn main() -> fdb::Result<()> {
    let path = std::env::args_os().nth(1).expect("pass a fresh database directory");
    let db = Arc::new(Database::open(path, DbConfig::default())?);
    let mut sql = SqlSession::new(db);
    sql.execute("CREATE TABLE readings (sensor VARCHAR NOT NULL, value BIGINT NOT NULL)")?;

    let insert = sql.prepare("INSERT INTO readings VALUES ($1, $2)")?;
    match sql.execute_prepared(&insert, &[Value::VarChar("north".into()), Value::Int64(24)])? {
        SqlResult::Mutation { rows_affected } => assert_eq!(rows_affected, 1),
        other => panic!("unexpected result: {other:?}"),
    }
    sql.execute_prepared(&insert, &[Value::VarChar("south".into()), Value::Int64(18)])?;
    assert_eq!(sql.last_exec_stats().rows_scanned, 0);

    let query = sql.prepare("SELECT sensor, value FROM readings WHERE value >= $1")?;
    let token = CancelToken::new();
    let mut stream = sql.execute_prepared_stream_with_token(&query, &[Value::Int64(20)], token)?;
    assert_eq!(stream.columns().len(), 2);

    let mut rows = 0;
    for batch in &mut stream {
        rows += batch?.num_rows();
    }
    assert_eq!(rows, 1);
    assert!(stream.stats().batches_processed >= 1);
    Ok(())
}
```

## Change Data Capture (CDC) slot and reader APIs

Layer 2 of `fdb` writes commit-ordered, consolidated pure Z-set deltas (`ExecBatch` with non-zero
`Int64Array` weights) and schema DDL events into `<db_dir>/cdc/`. See [CDC.md](CDC.md) for the
retention model, degradation semantics, and on-disk segment lifecycle.

### `Database` CDC methods ([db.rs](../src/db.rs))

| Method | Signature | Behavior |
| --- | --- | --- |
| `create_cdc_slot` | `(&self, name: &str, from_commit_ts: u64, table_filter: Option<Vec<TableId>>) -> Result<CdcSlot>` | Creates a durable slot persisted in `cdc/manifest.current` starting at `from_commit_ts` (inclusive). Arms delta recording if `cdc.enabled` was `false`. |
| `create_cdc_slot_with_snapshot` | `(self: &Arc<Self>, name: &str, table_filter: Option<Vec<TableId>>) -> Result<(CdcSlot, OwnedTransaction)>` | Drains in-flight commits and atomically creates a durable slot aligned with an MVCC `OwnedTransaction` such that `snap.read_ts() == slot.acked_commit_ts`. Guarantees zero gaps and zero duplicates between scanning `snap` and tailing `open_cdc_slot(name)`. |
| `open_cdc_slot` | `(&self, name: &str) -> Result<CdcReader>` | Opens a `CdcReader` starting at `slot.acked_commit_ts + 1` with the slot's `table_filter`. |
| `open_cdc_reader` | `(&self, from_commit_ts: u64, table_filter: Option<Vec<TableId>>) -> Result<CdcReader>` | Opens an ad-hoc `CdcReader` starting at `from_commit_ts` (inclusive). **Pins nothing** — sealed segments can be reclaimed under it, causing `Error::CdcSlotExpired`. |
| `ack_cdc_slot` | `(&self, name: &str, commit_ts: u64) -> Result<()>` | Advances a durable slot's acknowledged watermark and triggers sealed segment GC. |
| `drop_cdc_slot` | `(&self, name: &str) -> Result<()>` | Removes a durable slot and triggers segment GC. |
| `list_cdc_slots` | `(&self) -> Vec<CdcSlot>` | Lists all durable slots persisted in the CDC manifest. |
| `cdc_stats` | `(&self) -> CdcStats` | Operational counters for retained segments, watermarks, GC, and degradation. |
| `cdc_degradation` | `(&self) -> Option<CdcDegradation>` | Details of the first CDC stream failure (`reason`, `at_commit_ts`, `retryable`), if any. |

### `CdcReader` and stream types ([cdc/reader.rs](../src/cdc/reader.rs), [cdc/mod.rs](../src/cdc/mod.rs))

| Type / Method | Definition / Behavior |
| --- | --- |
| `CdcReader::next_batch(&mut self) -> Result<Option<CdcBatch>>` | Non-blocking poll for the next matching `CdcBatch`; returns `Ok(None)` at the current tail. |
| `CdcReader::next_batch_blocking(&mut self, timeout: Option<Duration>) -> Result<Option<CdcBatch>>` | Waits on the log's condition variable until a matching batch arrives, `timeout` elapses, or the owning `Database` is dropped. |
| `CdcReader::position(&self) -> u64` | Highest `commit_ts` returned or skipped so far (`0` before reading commit 1). |
| `CdcBatch` | `{ commit_ts: u64, txn_id: TxnId, entries: Vec<CdcEntry> }` — one atomic committed transaction or DDL event. |
| `CdcEntry` | `ZSetDelta { table_id: TableId, schema_version: u32, delta: ExecBatch }` or `Ddl(CdcDdlEvent)`. |
| `CdcDdlEvent` | `CreateTable { table_id, schema }`, `AddColumn { table_id, schema_version, column }`, or `DropTable { table_id }`. Provides `table_id(&self) -> TableId`. |
| `CdcSlot` | `{ name: String, acked_commit_ts: u64, table_filter: Option<Vec<TableId>> }`. |

### Gap-free CDC bootstrap and tail example

```rust
use std::sync::Arc;
use std::time::Duration;

use fdb::{CdcEntry, ColumnDef, DataType, Database, DbConfig, Value};

fn main() -> fdb::Result<()> {
    let path = std::env::args_os().nth(1).expect("pass a fresh database directory");
    let db = Arc::new(Database::open(path, DbConfig::default())?);
    let orders = db.create_table(
        "orders",
        vec![
            ColumnDef::new("sku", DataType::VarChar, false),
            ColumnDef::new("qty", DataType::Int64, false),
        ],
    )?;

    // Seed an initial row before the consumer exists.
    let mut t1 = db.begin_txn();
    let r1 = t1.insert(orders, vec![Value::VarChar("widget".into()), Value::Int64(2)])?;
    t1.commit()?;

    // Atomically capture a consistent snapshot and a durable slot aligned to it.
    let (slot, snap) = db.create_cdc_slot_with_snapshot("warehouse_sync", Some(vec![orders]))?;
    assert_eq!(snap.read_ts(), slot.acked_commit_ts);
    let initial_batches = snap.scan_all_arrow(orders, None)?;
    snap.finish_readonly()?;
    assert_eq!(initial_batches.iter().map(|b| b.visible_count()).sum::<usize>(), 1);

    // Apply a subsequent update after the snapshot.
    let mut t2 = db.begin_txn();
    t2.update(orders, r1, &[(1, Value::Int64(5))])?;
    let update_ts = t2.commit()?;

    // Tail from the slot starting strictly after the snapshot watermark.
    let mut reader = db.open_cdc_slot("warehouse_sync")?;
    let batch = reader
        .next_batch_blocking(Some(Duration::from_secs(1)))?
        .expect("committed update delta");
    assert_eq!(batch.commit_ts, update_ts);
    match &batch.entries[0] {
        CdcEntry::ZSetDelta { table_id, delta, .. } => {
            assert_eq!(*table_id, orders);
            // An UPDATE emits one retraction (-1) and one insertion (+1).
            assert_eq!(delta.num_rows(), 2);
            assert_eq!(delta.weights_slice(), Some(&[-1, 1][..]));
        }
        other => panic!("expected ZSetDelta, got {other:?}"),
    }

    db.ack_cdc_slot("warehouse_sync", batch.commit_ts)?;
    assert_eq!(reader.position(), update_ts);
    Ok(())
}
```

## Live DBSP materialized views (`src/dbsp/view.rs`)

`Database` maintains live incremental materialized views synchronously in Stage 3 commit order
([db.rs](../src/db.rs), [view.rs](../src/dbsp/view.rs)). Registering a view drains in-flight
commits, validates columns and optional `ColumnPredicate`s, seeds the view from the current
committed snapshot, and arms logical delta recording.

### `Database` view management methods ([db.rs](../src/db.rs))

| Method | Signature | Description |
| --- | --- | --- |
| `register_distinct_view` | `(&self, name: impl Into<String>, table_id: TableId, predicate: Option<ColumnPredicate>, projection: Option<Vec<usize>>) -> Result<Arc<DistinctView>>` | Incremental distinct set over a table with optional filter and column projection. |
| `register_group_by_view` | `(&self, name: impl Into<String>, table_id: TableId, predicate: Option<ColumnPredicate>, group_cols: Vec<usize>, specs: Vec<AggSpec>) -> Result<Arc<GroupByView>>` | Retraction-safe incremental group-by aggregation (`Count`, `CountNonNull`, `SumI64`, `SumF64`, `AvgF64`, `Min`, `Max`). |
| `register_join_view` | `(&self, name: impl Into<String>, left_table_id: TableId, left_key_col: usize, right_table_id: TableId, right_key_col: usize) -> Result<Arc<JoinView>>` | Incremental bilinear equi-join across two tables. |
| `get_view` | `(&self, name: &str) -> Option<RegisteredView>` | Look up a registered view by name (`RegisteredView::Distinct`, `GroupBy`, or `Join`). |
| `list_views` | `(&self) -> Vec<String>` | Sorted list of registered view names. |
| `drop_view` | `(&self, name: &str) -> bool` | Unregisters all views matching `name`; returns `true` if at least one view was removed. |

### View handle APIs ([view.rs](../src/dbsp/view.rs))

| View type | Public fields | Key methods |
| --- | --- | --- |
| `DistinctView` | `name: String`, `table_id: TableId`, `predicate: Option<ColumnPredicate>`, `projection: Option<Vec<usize>>` | `snapshot(&self) -> ZSet<RowTuple>`, `last_delta(&self) -> ZSet<RowTuple>`, `steps(&self) -> u64`, `apply_delta(&self, batch: &ArrowZSetBatch) -> Result<()>` |
| `GroupByView` | `name: String`, `table_id: TableId`, `predicate: Option<ColumnPredicate>`, `group_cols: Vec<usize>`, `specs: Vec<AggSpec>` | `snapshot(&self) -> BTreeMap<RowTuple, Vec<AggValue>>`, `last_delta(&self) -> ZSet<(RowTuple, Vec<AggValue>)>`, `steps(&self) -> u64`, `apply_delta(&self, batch: &ArrowZSetBatch) -> Result<()>` |
| `JoinView` | `name: String`, `left_table_id: TableId`, `left_key_col: usize`, `right_table_id: TableId`, `right_key_col: usize` | `snapshot(&self) -> ZSet<(OrdValue, RowTuple, RowTuple)>`, `last_delta(&self) -> ZSet<(OrdValue, RowTuple, RowTuple)>`, `steps(&self) -> u64`, `apply_deltas(&self, left: Option<&ArrowZSetBatch>, right: Option<&ArrowZSetBatch>) -> Result<()>` |
| `RegisteredView` | Enum variants `Distinct(Arc<DistinctView>)`, `GroupBy(Arc<GroupByView>)`, `Join(Arc<JoinView>)` | `name(&self) -> &str` |

Important lifecycle caveats verified in [db.rs](../src/db.rs) and [view.rs](../src/dbsp/view.rs):

- **In-memory registry**: Views registered through `register_*_view` (and SQL `CREATE MATERIALIZED VIEW`)
  live in `Database`'s in-memory `ViewRegistry` and are **not** automatically restored across
  `Database::open`. Re-register your views after reopening a database; each registration seeds
  itself from the recovered base tables. (`ViewRefreshMode` is re-exported from
  [meta.rs](../src/page/meta.rs) for the on-disk catalog format, but durable view hydration is not
  wired into `Database::open`.)
- **Table drop protection**: `Database::drop_table` fails with `Error::SqlExec` while any
  registered view references that table. Call `drop_view` first.
- **Duplicate view names**: `register_*_view` does not reject duplicate view names at the Rust API
  level (`get_view(name)` returns the first match, and `drop_view(name)` removes all matching
  registrations). Keep view names unique in your application.
- **Standalone DBSP operators**: You can also drive `ZSet<K>`, `IndexedZSet<K, V>`,
  `ArrowZSetBatch` (including `ArrowZSetBatch::from_unweighted`), `Delay`, `Integrate`,
  `Differentiate`, `IncrementalFilter`, `IncrementalMap`, `IncrementalDistinct`,
  `IncrementalGroupBy`, and `IncrementalJoin` directly outside `Database`. See
  [DBSP_ZSETS.md](DBSP_ZSETS.md) for the algebraic model.

### Live `GroupByView` example

```rust
use fdb::{
    AggSpec, AggValue, ColumnDef, ColumnPredicate, DataType, Database, DbConfig, Value,
    values_to_tuple,
};

fn main() -> fdb::Result<()> {
    let path = std::env::args_os().nth(1).expect("pass a fresh database directory");
    let db = Database::open(path, DbConfig::default())?;
    let sales = db.create_table(
        "sales",
        vec![
            ColumnDef::new("dept", DataType::VarChar, false),
            ColumnDef::new("amount", DataType::Int64, false),
            ColumnDef::new("active", DataType::Bool, false),
        ],
    )?;

    let view = db.register_group_by_view(
        "active_dept_stats",
        sales,
        Some(ColumnPredicate::Eq {
            col: 2,
            value: Value::Bool(true),
        }),
        vec![0],
        vec![AggSpec::Count, AggSpec::SumI64 { col: 1 }, AggSpec::Max { col: 1 }],
    )?;

    let mut t1 = db.begin_txn();
    let r1 = t1.insert(
        sales,
        vec![Value::VarChar("eng".into()), Value::Int64(100), Value::Bool(true)],
    )?;
    t1.insert(
        sales,
        vec![Value::VarChar("eng".into()), Value::Int64(250), Value::Bool(true)],
    )?;
    t1.insert(
        sales,
        vec![Value::VarChar("eng".into()), Value::Int64(999), Value::Bool(false)],
    )?;
    t1.commit()?;

    let key = values_to_tuple(&[Value::VarChar("eng".into())]);
    let snap = view.snapshot();
    assert_eq!(
        snap.get(&key),
        Some(&vec![
            AggValue::Count(2),
            AggValue::SumI64(350),
            AggValue::Max(Some(Value::Int64(250).as_ord())),
        ])
    );

    // Deleting a row retracts its contribution in O(|Δ|) on commit.
    let mut t2 = db.begin_txn();
    t2.delete(sales, r1)?;
    t2.commit()?;

    let snap_after = view.snapshot();
    assert_eq!(
        snap_after.get(&key),
        Some(&vec![
            AggValue::Count(1),
            AggValue::SumI64(250),
            AggValue::Max(Some(Value::Int64(250).as_ord())),
        ])
    );
    assert_eq!(view.steps(), 2);
    Ok(())
}
```

## Thread safety (`Send` and `Sync`)

Every major public type in `fdb` has been verified against the Rust compiler's `Send` and `Sync`
auto-traits:

| Type | `Send` | `Sync` | Recommended multi-threaded pattern |
| --- | --- | --- | --- |
| `Database` | Yes | Yes | Wrap in `Arc<Database>` and share across all worker threads. |
| `Transaction<'db>` | Yes | Yes | Share `&Transaction` across scoped read workers; mutations require `&mut`. |
| `OwnedTransaction` | Yes | Yes | Move across threads or share `&OwnedTransaction` across scoped read workers (such as morsel scans); mutations require `&mut`. |
| `PaxRangeCursor<'a>` | Yes | Yes | Single-owner cursor (`next_batch` / `next_leaf_batch` require `&mut self`); safe to move across threads within `'a`. |
| `ArrowPaxBatch`, `ExecBatch`, `TableMorselPlan` | Yes | Yes | Detached value types; freely send or share across threads. |
| `SqlSession` | Yes | Yes | Use one `SqlSession` per concurrent SQL worker; `execute*` mutates session state (`&mut self`), while `prepare` and `execute_stream*` take `&self`. |
| `PreparedStatement` | Yes | Yes | Share `&PreparedStatement` or `Arc<PreparedStatement>` across sessions belonging to the same `Database` handle. |
| `SqlBatchStream<'a>` | Yes | **No** | Move to another thread if needed, but iterate from one thread at a time (`!Sync` because it wraps `PipelineBatchIter`, whose `StageStepperState` holds `Option<Box<dyn Any + Send>>` operator state). |
| `PipelineBatchIter` | Yes | **No** | Single-consumer pull iterator (`!Sync` for the same `Box<dyn Any + Send>` reason). |
| `CancelToken` | Yes | Yes | `Clone` and hand to a watchdog/timeout thread to call `cancel()` concurrently. |
| `ReadOnlyGuard` | Yes | Yes | RAII wrapper around `OwnedTransaction`; safe to move across threads. |
| `CdcLog` | Yes | Yes | Internally synchronized; shared via `Arc<CdcLog>` inside `Database` and `CdcReader`. |
| `CdcReader` | Yes | Yes | Single-consumer cursor (`next_batch*` require `&mut self`); safe to move to a dedicated tailer thread. |
| `DistinctView`, `GroupByView`, `JoinView`, `RegisteredView` | Yes | Yes | Internally locked (`RwLock` + reservation `Mutex`); share `Arc<*View>` freely to call `snapshot()` / `last_delta()` concurrently with commits. |
| `ZSet`, `IndexedZSet`, `ArrowZSetBatch` | Yes | Yes | Value types (when `K`/`V` are `Send`/`Sync`). |
| `MemoryManager`, `SpillManager`, `MemoryReservation`, `Pipeline`, `ExecContext<'a>` | Yes | Yes | Designed for shared parallel pipeline execution. |
| `Error`, `DbConfig`, `DatabaseStats` | Yes | Yes | Standard error and telemetry value types. |

## Drop semantics and resource lifetimes

Understanding what happens on `Drop` avoids leaked snapshots, unexpected WAL traffic, and
unnecessary recovery work:

| Type | What `Drop` does | Recommended practice |
| --- | --- | --- |
| `Database` ([db.rs](../src/db.rs)) | Calls `self.cdc.close()` (waking blocked `CdcReader::next_batch_blocking` calls), then stops and joins the `HintSweeper` background thread (declared as the first field so it exits before storage handles close), then releases `fdb.lock`. **Does NOT run `checkpoint()` or flush dirty buffer pool pages.** | Call `db.checkpoint()?` before shutting down if you want dirty pages flushed to `data.pax` and `wal.log` truncated; otherwise the next `Database::open` recovers committed transactions from `wal.log`. |
| `Transaction<'db>` ([db.rs](../src/db.rs)) | If not already committed or aborted, runs `abort_internal` (writes `WalRecord::TxnAbort` and undoes writes), discarding any rollback error. | Call `commit()` or `abort()` explicitly when you need to observe errors. Prefer `OwnedTransaction::finish_readonly()` over dropping a read-only `Transaction<'db>` to avoid writing a `TxnAbort` WAL frame. |
| `OwnedTransaction` ([db.rs](../src/db.rs)) | Same as `Transaction<'db>`: if unfinished, runs `abort_internal` (logs `TxnAbort` and undoes writes) and discards any error. | Call `finish_readonly()?` for read-only snapshots, `commit()?` for writes, or `abort()?` to observe rollback errors. |
| `ReadOnlyGuard` ([executor.rs](../src/sql/executor.rs)) | Releases its `OwnedTransaction` via `finish_readonly()` (discarding any error). | Call `guard.finish()?` on normal exit paths to propagate errors; rely on `Drop` for unwind/early-return cleanup. |
| `SqlSession` ([sql/mod.rs](../src/sql/mod.rs)) | Drops `active_txn: Option<OwnedTransaction>`, rolling back any uncommitted explicit `BEGIN` transaction. | Issue explicit `COMMIT` or `ROLLBACK` before dropping a session in a transaction. |
| `SqlBatchStream<'a>` ([executor.rs](../src/sql/executor.rs)) | Drops its `StreamInner` (releasing PAX cursors and buffers) **before** dropping `StreamTxn`, which drops any owned `ReadOnlyGuard` and unpins the autocommit snapshot. | Drain, `cancel()`, or drop streams promptly so GC and DDL are not blocked. |
| `PaxRangeCursor<'a>` ([exec/mod.rs](../src/exec/mod.rs)) | Drops buffered leaf `Buffer` handles and releases any internal historical read guard. | Drop promptly when stopping a scan early. |
| `CdcReader` ([cdc/reader.rs](../src/cdc/reader.rs)) | Closes its open segment file handle. Does **not** acknowledge or drop any CDC slot. | Persist progress explicitly with `db.ack_cdc_slot(name, commit_ts)?`. |
| `MemoryReservation` ([memory.rs](../src/exec/spill/memory.rs)) | Atomically returns all reserved bytes to `MemoryManager` and the query's `QueryMemoryAccount`. | Let RAII release memory automatically on scope exit or error. |

## Error handling and retry patterns

`fdb::Result<T>` is `std::result::Result<T, fdb::Error>` ([error.rs](../src/error.rs)). Every error
falls into a clear operational action class (see [ERRORS.md](ERRORS.md) for the complete variant
catalog):

```mermaid
flowchart TD
    OP["Write or commit returns Err(err)"] --> KIND{"Match Error"}
    KIND -- "WriteConflict / CdcConsumerRaced" --> RETRY["Abort txn and retry logical\noperation from fresh snapshot"]
    KIND -- "TxnNeedsAbort" --> ABORT["Abort txn (or SQL ROLLBACK);\ndo not issue further ops on it"]
    KIND -- "CommittedWithDegradedCdc" --> NO_RETRY["DO NOT RETRY: write is durable\nat commit_ts; correlate CDC\nrecovery and reopen when ready"]
    KIND -- "CommitOutcomeUnknown" --> REOPEN["Release Database, reopen for\nWAL recovery, check app state\nbefore deciding to retry"]
    KIND -- "RecoveryRequired" --> REOPEN2["Release Database and reopen\nto complete recovery"]
    KIND -- "UniqueViolation / TypeMismatch /\nNotNullViolation / InvalidSchema" --> CALLER["Surface constraint or input\nerror; txn remains active unless\nTxnNeedsAbort was triggered"]
```

### Handling specific error classes

| Error variant | Transaction state | Application action |
| --- | --- | --- |
| `WriteConflict { row_id, holder }` | Active (mutation rejected before applying) | Abort the current transaction and retry the logical operation from a fresh snapshot (bounded attempts + jittered backoff) if your application allows retries. |
| `CdcConsumerRaced { txn }` | Marked abort-only; **not** committed | Occurs only when `cdc.enabled == false` and a CDC slot or view was registered after this transaction already discarded deltas. Abort and retry; the retry records deltas because the latch is now armed. |
| `TxnNeedsAbort(txn_id)` | Marked abort-only after an unrecoverable write error or delta cap breach | Call `abort()` (or `ROLLBACK` in an explicit `SqlSession` transaction). Every subsequent operation except `abort` / `ROLLBACK` returns `TxnNeedsAbort`. |
| `CommittedWithDegradedCdc { txn_id, commit_ts, source }` | **Committed and durable** at `commit_ts` | **Do not retry** — replaying could apply the write twice. Record `commit_ts`, alert operators, and reopen the database to re-project the WAL logical tail into `<dir>/cdc/`. |
| `CommitOutcomeUnknown { txn_id, commit_error, abort_error }` | Unknown (WAL could not confirm commit or abort) | Drop all handles to `Database`, reopen to run WAL recovery, and check application state (for example, an application-generated idempotency key) before deciding whether to retry. |
| `RecoveryRequired(table_id)` | N/A (table/catalog left in incomplete drop or structural failure) | Drop all handles to `Database` and reopen for recovery. |
| `CdcSlotExpired { slot, requested_ts, min_available_ts }` | N/A | Consumer fell behind `cdc.max_retention_bytes` (or used an unpinned ad-hoc reader). Re-bootstrap via `create_cdc_slot_with_snapshot`. |
| `ScanCursorFailed` | Active | Discard the failed `PaxRangeCursor` and open a new cursor if appropriate. |
| `Cancelled` | Active (query aborted via `CancelToken`) | Handle cancellation cleanly; the session/transaction remains usable. |
| `MemoryLimitExceeded { requested, limit }` / `BufferPoolFull` | Active (or abort-only if during a write) | Reduce concurrency or increase `DbConfig::exec.memory_limit_bytes` / `buffer_pool_pages`. |

### Retry loop helper for `WriteConflict` and `CdcConsumerRaced`

When two concurrent transactions update or delete the same `RowId` (or insert conflicting unique
keys), `fdb` implements first-committer/first-writer detection and returns `Error::WriteConflict`.
A clean retry helper runs the entire logical read-modify-write unit inside a closure, aborts the
conflicting transaction explicitly, backs off briefly, and never retries `CommittedWithDegradedCdc`
or `CommitOutcomeUnknown`:

```rust
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use fdb::{ColumnDef, DataType, Database, DbConfig, Error, Result, Transaction, Value};

fn run_with_retry<T>(
    db: &Database,
    max_attempts: usize,
    mut op: impl FnMut(&mut Transaction<'_>) -> Result<T>,
) -> Result<(T, u64)> {
    let mut backoff = Duration::from_millis(1);
    for attempt in 1..=max_attempts {
        let mut txn = db.begin_txn();
        match op(&mut txn) {
            Ok(val) => match txn.commit() {
                Ok(commit_ts) => return Ok((val, commit_ts)),
                Err(Error::CdcConsumerRaced { .. }) if attempt < max_attempts => {
                    // `commit` consumed `txn`, so its Drop already ran rollback.
                    thread::sleep(backoff);
                    backoff = (backoff * 2).min(Duration::from_millis(50));
                }
                // Never retry CommittedWithDegradedCdc or CommitOutcomeUnknown!
                Err(err) => return Err(err),
            },
            Err(Error::WriteConflict { .. }) if attempt < max_attempts => {
                txn.abort()?;
                thread::sleep(backoff);
                backoff = (backoff * 2).min(Duration::from_millis(50));
            }
            Err(err) => {
                // Best-effort explicit abort; preserve the original error if abort succeeds.
                let _ = txn.abort();
                return Err(err);
            }
        }
    }
    unreachable!("max_attempts must be >= 1")
}

fn main() -> Result<()> {
    let path = std::env::args_os().nth(1).expect("pass a fresh database directory");
    let db = Arc::new(Database::open(path, DbConfig::default())?);
    let counters = db.create_table("counters", vec![ColumnDef::new("n", DataType::Int64, false)])?;

    let mut init = db.begin_txn();
    let row_id = init.insert(counters, vec![Value::Int64(0)])?;
    init.commit()?;

    // Four threads concurrently increment the same row with automatic conflict retry.
    thread::scope(|scope| {
        for _ in 0..4 {
            let db = Arc::clone(&db);
            scope.spawn(move || {
                for _ in 0..10 {
                    run_with_retry(&db, 32, |txn| {
                        let row = txn.get(counters, row_id)?.expect("counter row");
                        let Value::Int64(cur) = row.values[0] else {
                            unreachable!();
                        };
                        txn.update(counters, row_id, &[(0, Value::Int64(cur + 1))])?;
                        Ok(())
                    })
                    .expect("increment should succeed within retry budget");
                }
            });
        }
    });

    let read = db.begin_owned_txn();
    let final_row = read.get(counters, row_id)?.expect("counter row");
    read.finish_readonly()?;
    assert_eq!(final_row.values[0], Value::Int64(40));
    Ok(())
}
```
