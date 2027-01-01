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

The crate root [lib.rs](../src/lib.rs) re-exports the engine surface by functional area. What comes from the crate `fdb-query` is available under `fdb` too, for example as `fdb::exec::ExecBatch`:

| Area | Root re-exports (`fdb::*`) | Source module |
| --- | --- | --- |
| Database & transactions | `Database`, `DbConfig`, `DatabaseStats`, `ViewCheckpointStats`, `ViewRecoveryStats`, `Transaction`, `OwnedTransaction` | [db.rs](../src/db/mod.rs) |
| Schema & values | `TableId`, `IndexId`, `ViewId`, `UserId`, `RowId`, `TxnId`, `PageId`, `Lsn`, `Weight`, `DataType`, `ColumnDef`, `TableSchema`, `IndexDef`, `Value`, `OrdValue`, `Row`, `RowTuple`, `values_to_tuple` | [types.rs](../crates/fdb-query/src/types.rs) |
| Errors | `Error`, `Result` | [error.rs](../crates/fdb-query/src/error.rs) |
| Storage, WAL & hints | `DEFAULT_PAGE_SIZE`, `BufferPoolStats`, `FetchHint`, `GroupCommitConfig`, `WalStats`, `HintSweeperConfig`, `HintSweeperStats`, `HintSweepResult`, `VacuumStats`, `VacuumStep`, `TableMorselPlan`, `ViewRefreshMode` | [page/mod.rs](../src/page/mod.rs), [buffer_pool.rs](../src/storage/buffer_pool.rs), [manager.rs](../src/wal/manager.rs), [hint_sweeper.rs](../src/mvcc/hint_sweeper.rs), [btree/mod.rs](../src/btree/mod.rs), [meta.rs](../src/page/meta.rs) |
| Arrow scans & predicates | `ArrowPaxBatch`, `PaxRangeCursor`, `PaxScanConfig`, `ColumnPredicate`, `NumericAggSummary`, `aggregate_i64_batches`, `aggregate_f64_batches`, `DEFAULT_CURSOR_CHUNK_LEAVES`, `DEFAULT_TARGET_BATCH_SIZE` | [exec/mod.rs](../crates/fdb-query/src/exec/mod.rs), [cursor.rs](../src/exec/cursor.rs) |
| Vectorized pipelines & spill | `ExecBatch`, `ExecBatchCoalescer`, `ExecContext`, `ExecutionConfig`, `ExecutionStats`, `AtomicExecutionStats`, `Pipeline`, `PipelineBatchIter`, `PipelineSource`, `VectorizedOp`, `PipelineSink`, `BoxedSource`, `BoxedOp`, `BoxedSink`, `execute_pipeline`, `execute_pipelines`, `VecExpr`, `ColumnarValue`, `MemoryManager`, `MemoryReservation`, `SpillManager`, `MergeCursor`, `MergeMode`, `DEFAULT_MEMORY_LIMIT_BYTES`, `DEFAULT_SPILL_TRIGGER_RATIO`, `DEFAULT_SPINE_MEM_BUDGET_BYTES`, `MAX_WORKER_THREADS` | [exec/mod.rs](../crates/fdb-query/src/exec/mod.rs), [batch.rs](../crates/fdb-query/src/exec/batch.rs), [pipeline/mod.rs](../crates/fdb-query/src/exec/pipeline/mod.rs), [spill/mod.rs](../crates/fdb-query/src/exec/spill/mod.rs) |
| Execution telemetry | `RecursionProgress`, `ExecutionProgress`, `RecursiveTelemetry`, `RecursionTermination`, `StageTelemetry`, `StageKey`, `AnalyzeTelemetry` | [exec/telemetry.rs](../crates/fdb-query/src/exec/telemetry.rs) |
| SQL engine | `SqlSession`, `SqlResult`, `SqlBatchStream`, `PreparedStatement`, `ColumnMeta`, `CancelToken`, `ReadOnlyGuard`, `StatementKind`, `ViewReader`, `ViewRows`, `ViewChange` | [sql/mod.rs](../src/sql/mod.rs), [executor.rs](../src/sql/executor.rs), [prepared.rs](../src/sql/prepared.rs), [sql/types.rs](../crates/fdb-query/src/sql/types.rs) |
| Logical CDC | `CdcConfig`, `CdcCaptureMode`, `CdcRecordingScope`, `CdcRetentionOverride`, `CdcEffectiveRetention`, `CdcLog`, `CdcReader`, `CdcBatch`, `CdcEntry`, `CdcDdlEvent`, `CdcSlot`, `CdcViewSnapshot`, `CdcStats`, `ViewCdcStats`, `CdcDegradation`, `DEFAULT_CDC_SEGMENT_SIZE_BYTES`, `DEFAULT_CDC_MAX_RETENTION_BYTES`, `DEFAULT_CDC_WAL_CHUNK_ROWS`, `DEFAULT_CDC_WAL_CHUNK_BYTES`, `MIN_CDC_WAL_CHUNK_BYTES`, `DEFAULT_CDC_MAX_TXN_DELTA_ROWS`, `DEFAULT_CDC_MAX_TXN_DELTA_BYTES`, `MAX_FRAME_PAYLOAD_LEN` | [cdc/mod.rs](../src/cdc/mod.rs), [cdc/log.rs](../src/cdc/log.rs), [cdc/reader.rs](../src/cdc/reader.rs) |
| Z-set ingestion | `IngestTarget`, `IngestDelta`, `IngestRowsDelta`, `IngestCounts`, `IngestConfig`, `RowConflict`, `ConflictKind`, `IngestStream`, `IngestPosition`, `IngestStreamInfo`, `PushOutcome` | [ingest/mod.rs](../src/ingest/mod.rs) |
| Copies of other databases | `Subscription`, `StepOutcome`, `SubscriptionWorker`, `SubscriptionStatus`, `SubscriptionActivity`, `SubscriptionOptions`, `ReplicationScope`, `SubscriptionEntry`, `SubscriptionState`, `OnDrop`, `AbandonedSlot`, `ReplicationSource`, `DatabaseSource`, `SnapshotEvent`, `SourceEvent`, `SourceIdentity`, `SourceSlotState`, `RestrictedScope`, `SlotRights` | [ingest/subscriber.rs](../src/ingest/subscriber.rs), [ingest/source.rs](../src/ingest/source.rs), [rights/scope.rs](../src/rights/scope.rs) |
| DBSP, spines & live views | `AbelianGroup`, `ZSet`, `IndexedZSet`, `ArrowZSetBatch`, `Delay`, `Integrate`, `Differentiate`, `IncrementalFilter`, `IncrementalMap`, `IncrementalDistinct`, `IncrementalGroupBy`, `IncrementalJoin`, `AggSpec`, `AggValue`, `ColumnarSpine`, `SpineKeySpec`, `SpineSnapshot`, `SpineStats`, `DbspCircuit`, `MaterializedView`, `ViewSpineStats` | [dbsp/mod.rs](../src/dbsp/mod.rs), [zset.rs](../crates/fdb-query/src/dbsp/zset.rs), [operator.rs](../crates/fdb-query/src/dbsp/operator.rs), [circuit.rs](../crates/fdb-query/src/dbsp/circuit/mod.rs), [view.rs](../src/dbsp/view.rs), [spine.rs](../crates/fdb-query/src/exec/spill/spine/mod.rs) |
| Native scalar functions | `UdfConfig`, `FunctionSpec`, `FunctionInfo`, `UdfStats`, `WorkerLauncher`, `WorkerHandles`, `WorkerProcess`, `UdfFailure`, `InvalidFunctionReason`, `UdfUnavailableReason` | [udf/mod.rs](../src/udf/mod.rs), [error.rs](../crates/fdb-query/src/error.rs) |

`fdb-query` has more public names than these, because `fdb` needs them. **What is not in the table, and what is hidden in the generated documentation, can change at any time.** Meant for others are only [`fdb_query::local`](#views-without-a-database-localrs), `types`, `error` and `exec::batch::ExecBatch`.

Two useful types are public in submodules rather than re-exported at the crate root:

- `fdb::wal::recovery::RecoveryResult` ([recovery.rs](../src/wal/recovery.rs)), returned by
  `Database::last_recovery()`.
- `fdb::index::key::{encode_key_prefix, encode_scan_bounds, prefix_successor}`
  ([key.rs](../crates/fdb-query/src/index/key.rs)), used to build byte bounds for `index_scan_range()`.

## Opening and configuring a `Database`

`Database::open(dir, config)` ([db.rs](../src/db/mod.rs)) creates a fresh database directory or recovers
an existing one. Open it once and share an `Arc<Database>` across threads, sessions, and owned
transactions.

```mermaid
flowchart LR
    OPEN["Database::open(dir, config)"] --> VALIDATE["Validate page_size\nand exec config"]
    VALIDATE --> LOCK["Create dir and acquire\nexclusive fdb.lock"]
    LOCK --> CHECK{"data.pax exists\nand non-empty?"}
    CHECK -- "No" --> INIT["Init MetaPage + Catalog\nand fsync data.pax + dir"]
    CHECK -- "Yes" --> RECOVER["Override config.page_size from disk,\nrun ARIES WAL recovery,\nproject WAL tail into cdc/"]
    INIT --> START["Start HintSweeper and statistics threads\nand return Database"]
    RECOVER --> START
```

Key behaviors of `Database::open`:

- **Exclusive directory lock**: `open` acquires an OS file lock on `<dir>/fdb.lock` via
  `lock_exclusive`. If another process or handle holds the lock, `open` retries briefly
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

`DbConfig` ([db.rs](../src/db/mod.rs)) collects all engine settings in one struct implementing `Default`:

| Field | Type | Default | Role |
| --- | --- | --- | --- |
| `page_size` | `usize` | `DEFAULT_PAGE_SIZE` (`32768`) | PAX page size in bytes (power of 2 in `8192..=65536`; only applies when creating a new DB). |
| `buffer_pool_pages` | `usize` | `512` | Number of 64-byte aligned Arrow frames in `BufferPool` (clamped to a minimum of `16`). |
| `avg_varlen_budget` | `u32` | `32` | Default per-slot local heap byte reservation per variable-length column on PAX leaves. |
| `sync_on_commit` | `bool` | `true` | Whether durable WAL commits call `fdatasync`. |
| `hint_sweeper` | `HintSweeperConfig` | `enabled: true`, `quiet_read_stamping: true`, `sweep_interval_ms: 100`, `max_queue_len: 4096`, `batch_pages_per_tick: 32` | Controls lazy inline quiet-read hint stamping and the background hint-sweeper thread. |
| `group_commit` | `GroupCommitConfig` | `enabled: true`, `max_delay_us: 0`, `max_batch_size: 64`, `auto_flush_bytes: 1 MiB` | Epoch-based WAL `fdatasync` coalescing when `sync_on_commit` is `true`. |
| `exec` | `ExecutionConfig` | `memory_limit_bytes: 512 MiB`, `spill_trigger_ratio: 0.75`, `spill_dir: None`, `worker_threads: available_parallelism`, `target_batch_size: 4096`, `cursor_chunk_leaves: 64`, `spine_mem_budget_bytes: 32 MiB`, `view_checkpoint_delta_bytes: 64 MiB`, `in_memory_view_budget_bytes: 256 MiB`, `in_memory_view_user_budget_bytes: 0`, `in_memory_view_default_limit_bytes: 64 MiB`, `in_memory_view_default_limit_step_ms: 0`, `in_memory_view_user_limit_step_ms: 0`, `user_views_in_memory_only: false` | Parallel pipeline workers, scan batching, memory limits, and spill configuration. |
| `ingest` | `IngestConfig` | `max_rows_per_txn: 8 Mi` | Limit for one `OwnedTransaction::apply_zset` call. |
| `max_database_bytes` | `Option<u64>` | `None` | Limit for all files of the database together, see [A full database](OPERATIONS.md#a-full-database). |
| `always_buffer_logical_deltas` | `bool` | `false` | Buffer logical deltas in every write transaction even when no CDC consumer is registered, avoiding `Error::CdcConsumerRaced` without writing WAL/CDC frames when unwatched. |
| `udf` | `UdfConfig` | `enabled: false`, `workers: (cores / 2).max(1)`, `poll: 10 µs`, `memory: 16 MiB`, `timeout: 100 ms`, `launcher: None` | Per-open opt-in and worker pool settings for compiled native scalar functions (never persisted; see [CONFIGURATION.md](CONFIGURATION.md#udfconfig-native-scalar-functions)). |

Logical CDC settings (`CdcConfig`) are stored internally in `CatalogData` rather than `DbConfig` — inspect and mutate them via `Database::cdc_config()`, `Database::set_cdc_config(...)`, `Database::update_cdc_config(...)`, `Database::set_table_cdc_retention(...)`, `Database::set_view_cdc_retention(...)`, or SQL DDL (`ALTER DATABASE SET CDC`, `ALTER TABLE ... ENABLE/DISABLE CDC`, `ALTER TABLE/MATERIALIZED VIEW ... SET CDC RETENTION`). See [CONFIGURATION.md](CONFIGURATION.md) for validation rules and workload tuning guidance.

### `Database` introspection, maintenance, and DDL methods

#### Introspection and telemetry ([db.rs](../src/db/mod.rs))

| Method | Signature | Description |
| --- | --- | --- |
| `dir` | `(&self) -> &Path` | Database directory path. |
| `config` | `(&self) -> &DbConfig` | Effective `DbConfig` (with on-disk `page_size` resolved). |
| `database_id` | `(&self) -> DatabaseId` | Random 128-bit ID from the creation of the database. A copy of its files has the same one. |
| `memory_manager` | `(&self) -> &Arc<MemoryManager>` | Shared execution memory tracker. |
| `spill_manager` | `(&self) -> &Arc<SpillManager>` | Shared temporary spill file manager. |
| `last_recovery` | `(&self) -> Option<&RecoveryResult>` | Recovery report from `Database::open` (`None` for a freshly created database). |
| `needs_recovery` | `(&self) -> bool` | `true` if a sync failed, a table or index suffered a structural failure, or a `DROP` left an incomplete catalog state (reopen required for recovery). |
| `latest_commit_ts` | `(&self) -> u64` | The latest commit. All readers of `REFRESH SYNC` views have its changes by then: if a commit is just handing them out, this waits for it. |
| `hint_sweeper_stats` | `(&self) -> HintSweeperStats` | Cumulative hint-bit stamping counters. |
| `wal_stats` | `(&self) -> WalStats` | Cumulative WAL and group-commit counters. |
| `cdc_stats` | `(&self) -> CdcStats` | Logical CDC log telemetry snapshot. |
| `cdc_degradation` | `(&self) -> Option<CdcDegradation>` | First recorded CDC stream degradation cause, if degraded. |
| `stats` | `(&self) -> DatabaseStats` | Combined snapshot of storage, buffer pool, MVCC visibility, sweeper, WAL, and CDC counters. |

#### `DatabaseStats` reference ([db.rs](../src/db/mod.rs))

`Database::stats()` returns a point-in-time `DatabaseStats` snapshot combining all subsystem metrics:

| Field | Type | Meaning |
| --- | --- | --- |
| `page_size` | `usize` | Effective database page size in bytes. |
| `total_pages_allocated` | `u32` | Next page ID allocator high-water mark (`data.pax` page count). |
| `data_bytes_written` | `u64` | Size of all pages that this open has written to `data.pax`, including its recovery. A page counts each time it is written. |
| `size` | `DatabaseSize` | How large the files are: `data_bytes`, `free_data_bytes` (the part of it that can be used again), `wal_bytes`, `cdc_bytes`, `view_bytes`, `temporary_bytes`, `limit_bytes` (`max_database_bytes`), and `writable_bytes` (normal write admission ceiling, `limit_bytes` minus the reserve). `total_bytes()` is the sum ([usage.rs](../src/storage/usage.rs)). |
| `table_count` | `usize` | Number of tables currently in the catalog. |
| `latest_commit_ts` | `u64` | Latest published MVCC commit timestamp. |
| `current_lsn` | `Lsn` | Most recently allocated WAL LSN. |
| `buffer_pool` | `BufferPoolStats` | `capacity_pages`, `resident_pages`, `hits`, `misses`, `evictions`, `arrow_snapshots`, `inplace_mutations`, `cow_clones` ([buffer_pool.rs](../src/storage/buffer_pool.rs)). |
| `visibility_fast_path_hits` | `u64` | Leaves satisfied via the all-visible `max_commit_ts` fast path. |
| `visibility_slow_path_scans` | `u64` | Leaves requiring per-slot MVCC visibility evaluation. |
| `hint_sweeper` | `HintSweeperStats` | `pages_inspected`, `pages_hinted`, `slots_hinted`, `quiet_read_pages_hinted`, `vacuum_pages_hinted`, `bg_pages_hinted`, `explicit_pages_hinted`, `skipped_busy_pages` ([hint_sweeper.rs](../src/mvcc/hint_sweeper.rs)). |
| `wal` | `WalStats` | `records_appended`, `bytes_written`, `write_flushes`, `sync_epochs`, `sync_epoch_errors`, `synced_commits`, `max_commits_per_sync`, `synced_waiters`, `piggybacked_waiters`, `fast_path_syncs`, `max_waiters_per_sync` ([manager.rs](../src/wal/manager.rs)). |
| `cdc` | `CdcStats` | `segments`, `bytes_retained`, `last_commit_ts`, `min_available_commit_ts`, `min_pinned_commit_ts`, `total_batches_appended`, `total_bytes_appended`, `segments_gc_deleted`, `segments_gc_unlink_failures`, `degraded`, `degraded_retryable` ([cdc/mod.rs](../src/cdc/mod.rs)). |
| `view_seeds` | `ViewSeedStats` | How views were filled and refilled. For views with a [`LIMIT` that keep only the first rows](DBSP_ZSETS.md#limit-views-that-keep-only-the-first-rows), `commit_refills` counts reads that a commit waited for, `post_commit_refills` those after a commit, and `replay_refills` views that were filled anew because replaying the log had used up their rows. |
| `view_recovery` | `ViewRecoveryStats` | What this open did for the views: `restored`, `replayed_frames`, `replayed_bytes`, `replay_steps`, `reseeded_no_checkpoint`, `reseeded_other_layout`, `reseeded_missing_history`, `reseeded_unprojected_wal`, `reseeded_upstream`, `base_scans`, `base_rows` ([view_recovery.rs](../src/db/view_recovery.rs)). |
| `view_checkpoints` | `ViewCheckpointStats` | Since open: `attempts`, `published`, `failures`, `bytes_written`, `runs_written`, `runs_reused`, `last_background_error`, `deferred_unlinks` ([view_checkpoint.rs](../src/db/view_checkpoint.rs)). |
| `view_ttl` | `ViewTtlStats` | Views dropped because nobody used them, since open: `expired`, `failures`, `last_expired`, `last_error` ([view_ttl.rs](../src/db/view_ttl.rs)). |
| `statistics` | `StatisticsStats` | [What the planner is told about tables](SQL_INTERNALS.md#column-statistics-eng-6), since open: `samples_by_statements`, `samples_by_thread`, `samples_by_refresh`, `sampling_time`, `checks`, `editions` (how often a table had become so different that another plan may be better), `failures`, `last_error`, and the prepared statements that got a new plan, `plans_renewed_for_indexes` and `plans_renewed_for_data`. `sampled_bytes` is the memory of the samples now ([statistics.rs](../src/db/statistics.rs)). |
| `in_memory_views` | `InMemoryViewStats` | `views`, `budget_bytes`, `claimed_bytes` (live bytes currently reserved across all in-memory views), for [pools of users](CONFIGURATION.md#memory-for-the-views-of-a-user) `user_budget_bytes`, `user_pools`, `user_pools_used_bytes` and `fullest_user_pool_bytes`, and since open `evictions`, of which `evicted_out_of_memory`, `evicted_failed` and `evicted_too_slow` ([db.rs](../src/db/mod.rs)). |
| `udf` | `UdfStats` | Cumulative native scalar function counters since open: `calls` (logical worker batch attempts), `rows` (active input rows), `starts` (workers launched including validators), `crashes`, and `wait_time` (pool-queue and crash-throttle wait time) ([udf/mod.rs](../src/udf/mod.rs)). |

#### Maintenance APIs ([db.rs](../src/db/mod.rs))

| Method | Signature | Behavior |
| --- | --- | --- |
| `refresh_statistics` | `(&self, table_id: TableId) -> Result<()>` | Bring the statistics of a table up to date now. The database does this by itself after enough changes, but at most every 10 seconds for a table that does not grow. Use it after replacing most values of a table, if the next query must have the best plan. |
| `checkpoint` | `(&self) -> Result<Lsn>` | Calls `checkpoint_with_outcome()` and returns its `lsn`. |
| `checkpoint_with_outcome` | `(&self) -> Result<CheckpointOutcome>` | Saves all materialized views, and fails if one cannot be saved. Then acquires `checkpoint_gate.write()`, reclaims any deferred drops whose pre-drop read snapshots have ended, flushes and fsyncs `<dir>/cdc/`, persists the catalog, flushes WAL and all dirty buffer pool pages, writes `WalRecord::Checkpoint` + `MetaPage`. Returns `CheckpointOutcome { lsn, wal_truncated }`; **truncates `wal.log` (`wal_truncated == true`) whenever no write transactions are active, no logged split of an unfinished index failed to be installed, and CDC is not retryably degraded** (active read-only snapshots do not block WAL truncation), otherwise appends a non-truncating checkpoint. |
| `vacuum` | `(&self, table_id: TableId) -> Result<VacuumStats>` | Reclaims MVCC row versions that [no reader sees](TRANSACTIONS.md#which-versions-are-dead), compacts fragmented PAX leaves, stamps hint bits, and prunes dead entries from all secondary indexes on `table_id` in bounded batches of 256. Returns `VacuumStats` (`pages_scanned`, `slots_reclaimed`, `pages_compacted`, `overflow_chains_freed`, `pages_freed`, `index_entries_reclaimed`, `pages_hinted`, `hints_stamped`). Frees empty leaves, and lets commits in between small batches. |
| `vacuum_step` | `(&self, table_id: TableId, max_pages: usize) -> Result<VacuumStep>` | Does a part of `vacuum`: about `max_pages` leaves or groups of index entries, at least one. Goes on where the last step stopped. `VacuumStep` has the `VacuumStats` of this step and `done`, after which the next step starts from the beginning. The position is lost on reopen. |
| `sweep_hints` | `(&self, table_id: TableId) -> Result<HintSweepResult>` | Synchronously stamps `xmin_committed_hint` and leaf `max_commit_ts` on all PAX leaves of `table_id` without writing WAL records. Returns `HintSweepResult` (`pages_scanned`, `pages_hinted`, `slots_hinted`). |
| `sweep_all_hints` | `(&self) -> Result<HintSweepResult>` | Runs `sweep_hints` across every table currently in the catalog and sums the results. |

#### Table and index DDL APIs ([db.rs](../src/db/mod.rs))

All DDL operations take `commit_ddl_gate.write()` and `catalog_persist_lock` to serialize catalog
updates with commits. `drop_index` and `drop_table` also take `checkpoint_gate.write()` and reject
with `Error::TransactionsActive` only if an active write transaction has modified that table; when
read snapshots or writers on unrelated tables are active, they unlink the catalog entry immediately
and defer physical page reclamation until all pre-drop readers finish (reclaimed on `checkpoint()`,
subsequent drops, or reopen). `create_index` holds these locks only for a moment and lets others
write while it works.

| Method | Signature | Notes & constraints |
| --- | --- | --- |
| `create_table` | `(&self, name: impl Into<String>, columns: Vec<ColumnDef>) -> Result<TableId>` | Validates `TableSchema`, initializes an empty root leaf, persists catalog, and emits `CdcDdlEvent::CreateTable`. Fails with `Error::TableAlreadyExists` or `Error::InvalidSchema`. |
| `create_table_with_indexes` | `(&self, name: impl Into<String>, columns: Vec<ColumnDef>, index_specs: Vec<(String, Vec<usize>, bool, bool)>) -> Result<(TableId, Vec<IndexId>)>` | Atomically creates a table and its initial indexes. Each tuple is `(name, column_indices, unique, is_primary)`. Primary key columns must be `NOT NULL` and at most one index may have `is_primary == true`. |
| `alter_table_add_column` | `(&self, table_id: TableId, col: ColumnDef) -> Result<u32>` | Appends a column and returns the new `schema_version`. A `NOT NULL` added column **must** set `ColumnDef::with_default(...)`. Existing PAX leaves upgrade lazily on write/vacuum. Emits `CdcDdlEvent::AddColumn`. |
| `drop_table` | `(&self, name: &str) -> Result<()>` | Drops the table and its secondary indexes, reclaiming pages immediately if idle or deferring physical reclamation past active read snapshots (`CatalogData::pending_drops`). Rejects with `Error::TransactionsActive` if an active write transaction modified the table, or `Error::SqlExec` if registered DBSP views depend on it. Emits `CdcDdlEvent::DropTable`. |
| `truncate_table` | `(&self, name: &str) -> Result<()>` | Removes all rows from `name`. When watched by CDC or materialized views, runs a transactional full retraction; otherwise atomically swaps empty table/index roots, logs `WalRecord::TruncateTable`, resets `_row_id` to `1`, and reclaims pages (requiring no active transactions). |
| `truncate_tables` | `(&self, names: &[&str]) -> Result<()>` | Validates and truncates multiple permanent tables (`TRUNCATE [TABLE] t1, t2`). |
| `table_id` | `(&self, name: &str) -> Result<TableId>` | Looks up a table ID by exact name (`Error::TableNotFound` if missing). |
| `table_schema` | `(&self, table_id: TableId) -> Result<TableSchema>` | Clones the current `TableSchema` (`table_id`, `name`, `version`, `columns`). |
| `table_schema_version` | `(&self, table_id: TableId) -> Result<u32>` | Lightweight read of `schema.version` without cloning `TableSchema`. |
| `list_tables` | `(&self) -> Vec<String>` | Sorted list of all table names. |
| `table_exists` | `(&self, name: &str) -> bool` | Checks whether a table with `name` exists. |
| `create_index` | `(&self, name: impl Into<String>, table_id: TableId, column_indices: Vec<usize>, unique: bool) -> Result<IndexId>` | Builds a secondary B+ tree index for all rows [while others read and write](INDEXES.md#14-how-an-index-is-built). With `unique == true`, fails if two rows have the same non-null key (`Error::UniqueViolation`), and waits for open transactions that decide about that. So do not call it on the thread that has to end them. `drop_table` and `alter_table_add_column` fail meanwhile (`Error::IndexBeingBuilt`). |
| `create_index_with_cancel` | `(&self, name: impl Into<String>, table_id: TableId, column_indices: Vec<usize>, unique: bool, cancel: &CancelToken) -> Result<IndexId>` | Like `create_index`, stopping with `Error::Cancelled` soon after `cancel.cancel()`. Returns abandoned pages immediately for small indexes or on the next checkpoint / index build. |
| `drop_index` | `(&self, name: &str) -> Result<()>` | Removes a secondary index, reclaiming pages immediately if idle or deferring physical reclamation past active read snapshots. Rejects with `Error::TransactionsActive` if an active write transaction modified the table, or `Error::SqlExec` if `IndexDef::is_primary` is `true`. |
| `index_exists` | `(&self, name: &str) -> bool` | Checks whether an index with `name` exists. |
| `index_by_name` | `(&self, name: &str) -> Result<IndexDef>` | Returns the `IndexDef` for `name` (`Error::IndexNotFound` if missing). |
| `index_def` | `(&self, index_id: IndexId) -> Result<IndexDef>` | Returns the `IndexDef` for `index_id` (`Error::IndexIdNotFound` if missing). |
| `list_indexes` | `(&self, table_id: TableId) -> Result<Vec<IndexDef>>` | Lists all indexes attached to `table_id` (`Error::TableIdNotFound` if missing). |
| `all_indexes` | `(&self) -> Vec<IndexDef>` | Lists all indexes across all tables, sorted by `IndexId`. |

#### Native scalar functions ([udf/mod.rs](../src/udf/mod.rs))

Native scalar functions are disabled by default (`DbConfig::udf.enabled = false`). Open the database with `cfg.udf.enabled = true` (and `fdb-udf-worker` installed beside the host binary, or a custom `cfg.udf.launcher: Option<Arc<dyn WorkerLauncher>>`) to register and call compiled ELF64 shared objects on Linux x86-64:

| Method / Type | Signature / Role |
| --- | --- |
| `FunctionSpec::new(name, parameters, return_type)` | Builds a function specification with optional `export: Option<String>`, `immutable: bool`, `memory: Option<usize>`, and `timeout: Option<Duration>`. |
| `Database::create_function(&self, spec: &FunctionSpec, code: &[u8]) -> Result<FunctionInfo>` | Validates signature, limits, and ELF binary in a disposable confined worker without starting pool threads, then durably stores and publishes the definition in `fdb_functions`. |
| `Database::drop_function(&self, name: &str) -> Result<()>` | Refuses if referenced by any ordinary or materialized view, removes the catalog entry and `EXECUTE` grants, retires pooled workers, and shuts down the worker pool on last drop. |
| `Database::list_functions(&self) -> Vec<FunctionInfo>` | Metadata-only listing sorted by name (`id`, `name`, `parameters`, `return_type`, `export`, `immutable`, `memory`, `timeout`, `code_bytes`; never exposes ELF bytes and works when `udf.enabled = false`). |
| `Database::stats().udf` | Returns [`UdfStats`](../src/udf/mod.rs) (`calls`, `rows`, `starts`, `crashes`, `wait_time`). |

```rust
use std::sync::Arc;
use fdb::{DataType, Database, DbConfig, FunctionSpec, SqlSession};

let mut cfg = DbConfig::default();
cfg.udf.enabled = true;
let db = Arc::new(Database::open(path, cfg)?);

let mut spec = FunctionSpec::new("gross", vec![DataType::Int64, DataType::Int64], DataType::Int64);
spec.immutable = true;
db.create_function(&spec, &rust_so_bytes)?;

let mut session = SqlSession::new(Arc::clone(&db));
let res = session.execute("SELECT gross(1000, 19)")?;
```

To use native functions in `fdb_query::local` (`LocalView`), pass `Some(provider)` implementing `fdb_query::exec::udf::UdfProvider` as the fourth argument of `LocalQuery::new(tables, types, sql, udfs)`. Passing `None` starts no processes and treats function names as unknown.

#### Users and rights ([rights/store.rs](../src/rights/store.rs))

`Database::change_rights(&self, statements: &[&str]) -> Result<()>` runs `CREATE USER`, `DROP USER`, `GRANT` and `REVOKE` statements as one change, see [SQL.md](SQL.md#users-and-rights). If one fails, none applies. Each string holds one statement, and later ones see the effect of earlier ones.

For typed host calls without SQL string assembly, use `Database::apply_rights(&self, statements: &[RightsStatement]) -> Result<()>` or `Database::set_user_grants(&self, user: &str, database_actions: &[Action], grants: &[TableGrantSpec]) -> Result<()>`. `set_user_grants` creates `user` if absent and atomically replaces all of its grants in one durable transaction; any optional `condition` on a `TableGrantSpec` is parsed strictly as a single row predicate expression rather than spliced into SQL. If the resulting rights of `user` are unchanged, its rights stamp and live materialized views are preserved.

```rust
db.change_rights(&[
    "CREATE USER notes",
    "GRANT SELECT, INSERT, UPDATE (body) ON notes TO notes WHERE app = 'notes'",
    "GRANT CREATE VIEW ON DATABASE TO notes",
])?;
```

The change is durable when the call returns, also if `sync_on_commit` is off. After `CommitOutcomeUnknown` or an I/O error of the log, the old rights stay in effect and further changes fail until the database is reopened. They apply to [sessions with a user](#sessions-with-a-user).

A change can also drop [views that users created](SQL.md#views-of-a-user). They are unreadable when the call returns. If removing one from disk fails, the call still succeeds, and the next change or the next open removes it.

### Data types and `Value` mapping ([types.rs](../crates/fdb-query/src/types.rs))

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
| Typical use | Short-lived lexical write transactions | Stateful sessions (`SqlSession`), zero-WAL read snapshots, moving a handle across threads |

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

### Transaction methods ([db.rs](../src/db/mod.rs))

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
| `set_view_step_limits` | `(&mut self, per_view: Option<Duration>, per_user: Option<Duration>)` | Replaces the per-view and per-user [time limits](SQL.md#limit-the-time-of-a-view) of in-memory views that have them, for this commit only. `None` turns the corresponding limit off. A view or user without a limit does not get one. |
| `commit` | `(mut self) -> Result<u64>` | Consumes the handle, writes WAL (`LogicalDeltaChunk`s + `TxnCommit`), flushes/syncs via group commit, publishes visibility, appends CDC frame, applies registered DBSP views, and returns `commit_ts`. |
| `abort` | `(mut self) -> Result<()>` | Consumes the handle, logs `WalRecord::TxnAbort`, undoes all in-page writes, and deletes newly inserted index entries. |
| `finish_readonly` | `(mut self) -> Result<()>` *(only on `OwnedTransaction`)* | Removes the transaction from the active set without writing a WAL record. If any rows were written, falls back to normal `abort()`. |
| `apply_zset` | `(&mut self, delta: &[IngestDelta]) -> Result<IngestCounts>` *(only on `OwnedTransaction`)* | Changes tables by exactly the given Z-set deltas or changes nothing. See [Applying Z-set deltas](#applying-z-set-deltas-ingestmodrs). |
| `apply_zset_rows` | `(&mut self, delta: &[IngestRowsDelta<'_>]) -> Result<IngestCounts>` *(only on `OwnedTransaction`)* | Like `apply_zset`, accepting direct `(Vec<Value>, Weight)` row slices without building Arrow `RecordBatch`es. |
| `check_zset_rows` | `(&self, delta: &[IngestRowsDelta<'_>]) -> Result<IngestCounts>` *(only on `OwnedTransaction`)* | Runs all validation and conflict checks of `apply_zset_rows` without writing. |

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
the versions that only they see, `checkpoint()` to truncate `wal.log`, and DDL (`drop_index`, `drop_table`) to
succeed.

### Applying Z-set deltas ([ingest/mod.rs](../src/ingest/mod.rs))

`OwnedTransaction::apply_zset` is the opposite of a CDC feed: it takes signed rows and writes them
to tables. A row with weight `-k` deletes `k` rows with exactly these contents, a row with weight
`+k` inserts `k` rows. The caller needs no `RowId`. After the commit, the CDC feed of the table
delivers the same delta.

```rust
let target = db.ingest_target("products")?;
let mut txn = db.begin_owned_txn();
txn.apply_zset(&[IngestDelta { target, rows }])?;
txn.commit()?;
```

- **Input.** `rows` has the columns of `IngestTarget::schema()` in order. Without weights, every row counts as
  `+1`. Equal rows are folded first, so rows that cancel out have no effect. As in the CDC log,
  `NULL` equals `NULL` and `-0.0` differs from `+0.0`.
- **Targets.** Permanent tables and [some views](#views-as-targets). A call can change several
  tables, each with one delta.
- **Conflicts.** All conflicts are found before the first write and returned together in
  `Error::IngestConflict`. The transaction stays usable. An error during the writes makes it
  abort-only.
- **Stale targets.** `ADD COLUMN`, a rename and a created or dropped index invalidate an
  `IngestTarget`. For a view, so do a created or dropped trigger and dropping the view. The call
  fails with `Error::IngestTargetInvalid`. Resolve the target again.
- **Updates.** A retraction and an insertion with the same primary key become an update in place if
  no other uniquely indexed column changes. Otherwise the row is deleted and inserted. Rows can
  therefore swap unique values within one call.
- **Repeated calls.** The call does not remember what it applied. Use an
  [ingest stream](#applying-each-batch-once-ingeststreamrs) if you may have to send a delta again.

A retraction is located through the primary key, else a unique index without `NULL` in the key, else
another index, else a scan. One scan serves all retractions of a table, but it reads the whole
table. **Create an index on a selective column** of large tables without a primary key. It does not
have to be unique. If too many rows share a key, the call gives up on the index and scans. Run
`VACUUM` on tables whose keys are often deleted and inserted again, because indexes keep the entries
of deleted rows until then.

**What it costs.** Median time of `apply_zset` in a table of 1,000,000 rows, without the commit,
from [`ingest-bench`](CONTRIBUTING.md#benchmarks) on a laptop:

| Rows found through | Update 1 row | Update 10,000 rows | Delete 10,000 rows |
| --- | --- | --- | --- |
| Primary key | 0.02 ms | 87 ms | 42 ms |
| Index with ten rows per key | 0.03 ms | 126 ms | 258 ms |
| Scan | 50 ms, up to 110 ms | 174 ms | 157 ms |

#### Views as targets

An application that shows a view can send its edits as rows of that view:

```rust
// CREATE TABLE products (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL, price BIGINT NOT NULL,
//                        cost BIGINT NOT NULL DEFAULT 0, listed BOOLEAN NOT NULL DEFAULT TRUE);
// CREATE MATERIALIZED VIEW catalog AS SELECT id, name, price FROM products WHERE listed;
let target = db.ingest_target("catalog")?;
// -1 (1, 'Pen', 20)
// +1 (1, 'Pen', 25)
txn.apply_zset(&[IngestDelta { target, rows }])?;
```

This sets the price of product 1. `cost` keeps its value although the view does not show it.

`Database::ingest_target` accepts an ordinary or materialized view if all of these hold. Otherwise
it fails with the reason.

- The view is a projection and filter of one table, directly or through other views. These are the
  [views that SQL can write to](SQL.md#writes-through-ordinary-views). SQL statements still cannot
  write to a materialized view.
- No view on the way to the table has an `INSTEAD OF` trigger.
- The view shows what identifies a row: the primary key, all columns of a unique index over
  `NOT NULL` columns, or every column of the table.

| Rows in the delta | Effect on the table |
| --- | --- |
| Retraction and insertion with the same key | The row is updated. Hidden columns keep their values. |
| Insertion only | A new row. Hidden columns get their defaults. |
| Retraction only | The row is deleted. |
| Retraction and insertion with another key | The row is deleted and a new one inserted. **Hidden columns lose their values and get their defaults.** |

In the last case, the delta does not say that both rows are the same product. In the example,
changing `id` from 1 to 2 sets `cost` to 0. To keep hidden values, change the key in the table.

- **The view must show each new row as it was sent.** A row that the filter excludes, or whose
  computed column has another value than its expression, fails with `Error::IngestRejected`. If two
  columns of the view show the same column of the table, neither can be changed.
- **Conflicts** report rows as the view shows them. `KeyExists` without a `current` row means that
  the key belongs to a row the view hides.
- **Lagging views.** The delta is compared with the table, not with the stored view. An edit of an
  outdated row of a `REFRESH ASYNC` view is a conflict, never a wrong write.
- **Errors of the commit.** A materialized view can refuse a commit, for example with
  `Error::LateEvent`. The caller gets this error unchanged.
- **TTL.** Applying a delta counts as a use of the view. `ingest_target` alone does not.

### Applying each batch once ([ingest/stream.rs](../src/ingest/stream.rs))

After a crash or a timeout, a caller often does not know whether its last commit succeeded. An
ingest stream makes it safe to send the batch again. It stores the number of the last batch in the
same transaction as the rows.

```rust
let mut stream = db.open_ingest_stream("sensor-7")?;
let mut seq = stream.position()?.last_seq;
for batch in batches_after(seq) {
    seq += 1;
    match stream.push(seq, &batch)? {
        PushOutcome::Applied { commit_ts } => {}
        PushOutcome::AlreadyApplied { as_of_commit_ts } => {}
    }
}
```

| Method | Description |
| --- | --- |
| `Database::open_ingest_stream(self: &Arc<Self>, name: &str) -> Result<IngestStream>` | Opens or creates a stream. The name has 1 to 255 bytes. Every application instance needs its own. |
| `IngestStream::push(&mut self, seq: u64, delta: &[IngestDelta]) -> Result<PushOutcome>` | Applies batch `seq` in a transaction of its own, unless that happened before. |
| `IngestStream::position(&self) -> Result<IngestPosition>` | The last applied number and a commit by which it was applied. |
| `Database::drop_ingest_stream(&self, name: &str) -> Result<bool>` | Forgets a stream. The next one with this name starts at 1. |
| `Database::list_ingest_streams(&self) -> Result<Vec<IngestStreamInfo>>` | All streams. In SQL: `SHOW INGEST STREAMS`. |

- **Numbers** start at 1 and have no gaps. A number that was applied returns `AlreadyApplied` and
  its rows are ignored. A larger one than the next fails with `Error::IngestSequence`.
- **Rejected batches** do not use up their number. After an `IngestConflict`, push the corrected
  batch with the same number. A batch without any effect does use its number.
- **One handle.** Opening a stream invalidates all earlier handles. They fail with
  `Error::IngestStreamFenced`, so a hanging instance cannot write after its replacement took over.
- **Conflicts with other transactions** are retried up to 8 times, for up to 130 ms.
- **Timestamps.** `as_of_commit_ts` is the commit of the batch, or a later one if the database was
  reopened since. A CDC feed that has reached it contains the batch.
- **Errors after the commit.** After `CommittedWithDegradedCdc` the batch is applied. After
  `CommitOutcomeUnknown` the stream is unusable: reopen the database and read `position`.
- **Durability.** With `sync_on_commit: false`, a power loss can undo a batch that was reported as
  applied. Rows and number are lost together, so continue from `position`.

### Keeping a local copy of a view in sync

An application can follow a view through its feed and edit it through an ingest stream. fdb does not
contain this client, but the tests have a complete one in
[view_client.rs](../tests/support/view_client.rs). It keeps two things:

- `confirmed`: the view as the feed delivered it, up to commit `through`
- `pending`: its own edits in order, each with a number, a delta and later its `commit_ts`

It displays `confirmed` plus the deltas in `pending`. An edit is therefore visible at once.

1. **Start.** Call `open_view_cdc_reader_with_snapshot`, or create a
   [durable view slot](CDC.md#durable-view-subscriptions). Both give a snapshot and a feed that
   starts right after it.
2. **Edit.** Append the delta to `pending` with the next number.
3. **Push** the oldest edit that has no `commit_ts`. After `PushOutcome::Applied`, store its
   `commit_ts` with the edit. Send the next edit only after the result of this one.
4. **Receive** an event of the feed. In one step, add its rows to `confirmed`, set `through` to its
   commit, and remove all edits with `commit_ts <= through`.
5. **After `IngestConflict`,** read the feed until `through >= read_ts`. Then redo the edit against
   `confirmed`, or ask the user, and push it with the same number. Review later edits too, since
   they may depend on it. If the edit is given up, push an empty batch with its number.
6. **After a lost connection,** open the stream again and read `position`. Read the feed until
   `through >= as_of_commit_ts`. Only then remove all edits up to `last_seq`, and continue with
   step 3.

The feed delivers exactly the rows that were pushed, so removing the edit and adding the event
cancel out. Two rules prevent an edit from being displayed twice:

- **Do not process events while a push is in flight.** The application could not recognize its own
  commit yet.
- **Compare with `<=`.** The feed of a `REFRESH ASYNC` view without a durable slot can combine
  several commits into one event.

`CdcReader` does not report commits that leave the view unchanged. To reach a commit with it, call
`wait_for_view_commit_ts`, then `next_batch` until it returns `None`. A slot reports such commits as
`CdcReadEvent::Progress`.

### Frames for another process ([ingest/frame.rs](../src/ingest/frame.rs))

fdb has no server. To send deltas over your own connection, turn them into `Frame`s, which are
self-contained byte strings. The layout is in [Storage format](STORAGE_FORMAT.md#88-frames-for-other-processes-fdbz-format-v1).

```rust
// Client
let push = PushBatch { stream: "sensor-7".into(), epoch, seq, deltas: vec![PushDelta { relation: "t".into(), rows }] };
connection.write_all(&Frame::Push(push).encode()?)?;

// Server, for each connection
let mut decoder = FrameDecoder::new(db.memory_manager());
if let Frame::Push(push) = decoder.decode(&bytes)? {
    stream.push(push.seq, &push.resolve(&db)?)?;
}
```

| Item | Description |
| --- | --- |
| `Frame::encode(&self) -> Result<Vec<u8>>` | One frame. Its payload is limited to 256 MiB. |
| `frame_len(header: &[u8]) -> Result<usize>` | The length of a frame from its first `FRAME_HEADER_LEN` bytes, to cut a byte stream into frames. |
| `FrameDecoder::decode(&mut self, bytes: &[u8]) -> Result<Frame>` | Decodes exactly one frame and checks that the parts of a commit arrive without gaps. |
| `encode_commit(batch, max_bytes, emit) -> Result<()>` | A `CdcBatch` of a slot as `CommitPart` frames. Changes of a view are read piece by piece and may exceed memory. |
| `encode_snapshot_rows(relation, rows, max_bytes, emit) -> Result<()>` | Rows of a slot's snapshot as `SnapshotRows` frames. |
| `RelationShape::of_table(schema, primary_key)` | The columns of a table for `SnapshotBegin`. |
| `PushBatch::resolve(&self, db) -> Result<Vec<IngestDelta>>` | Finds the targets by name. The push then compares all column names and types. |

- **Untrusted input.** The decoder checks every length against the received bytes and never panics.
  Everything wrong is `Error::IngestFrameCorrupt`. The checksum detects damage, not tampering, so
  authenticate and encrypt the connection yourself.
- **Limit the input.** `frame_len` can return up to 256 MiB. Set a lower limit for your connection
  and do not allocate the whole length before the bytes arrive.
- **Memory.** Decoded rows are counted by the given `MemoryManager` until they are dropped. If they
  do not fit, `decode` returns `Error::MemoryLimitExceeded`, and the same frame can be tried again.
- **Epoch.** `PushBatch::epoch` is only transported. Compare it with `IngestPosition::epoch` to
  refuse a client whose stream was opened again.
- **Incomplete commits.** Apply the parts of a commit together, once the one with `last` arrived.
- **Column names** are part of a push. In snapshots and commits, rows have the columns `c0`, `c1`
  and so on. The names are in the `RelationShape` and in DDL events.

### Copying tables of another database ([ingest/subscriber.rs](../src/ingest/subscriber.rs))

A subscription copies tables, or the output of one materialized view, into new tables of this
database. Only the subscription may change these tables.

```rust
let source = Box::new(DatabaseSource::new(primary));
let options = SubscriptionOptions::new(ReplicationScope::AllTables);
let subscription = replica.create_subscription("primary", source, options)?;
let worker = subscription.spawn()?;

let commit_ts = write_something_at_the_source();
replica.wait_for_source_commit("primary", commit_ts, None)?;
worker.stop()?;
```

| Item | Description |
| --- | --- |
| `Database::create_subscription(self: &Arc<Self>, name, source, options) -> Result<Subscription>` | Returns when the initial copy is complete. |
| `Database::attach_subscription(self: &Arc<Self>, name, source) -> Result<Subscription>` | Continues a stored subscription, for example after a restart. An incomplete initial copy starts again. Fails if the source is another database or if commits are missing on either side. |
| `Database::drop_subscription(&self, name, OnDrop) -> Result<Option<AbandonedSlot>>` | `Keep` makes the copies ordinary tables, `Drop` removes them. A slot that is left on the source is in the result. |
| `Database::subscription(&self, name) -> Option<SubscriptionEntry>` | The stored state. |
| `ReplicationScope` | `AllTables`, `Tables` with an optional predicate for each, or `View` with an optional predicate and the columns that become the primary key. |
| `SubscriptionOptions::name_prefix` | Put before the name of every copied table. |
| `ReplicationSource` | What a source has to provide. `DatabaseSource` does so for a database in the same process. For another process, implement it over your connection and send [frames](#frames-for-another-process-ingestframers). |
| `DatabaseSource::with_user(db, user) -> Result<Self>` | A source that delivers only what a user may read, see [below](#copies-with-the-rights-of-a-user-rightsscopers). |

- **New tables only.** The names of the copies must be free. Columns, defaults and the primary key are
  copied, other indexes are not. Create useful ones locally.
- **Rows.** A table without a primary key, or a view without `key`, keeps equal rows as often as the
  source has them. If two rows of a view have the same `key`, the copy fails with
  `Error::UniqueViolation`.
- **While loading,** reading the tables fails with `Error::SubscriptionNotReady`. So do views, indexes
  and CDC slots on them, and a slot for all tables of this database. A transaction that began before
  the copy was complete keeps failing with this error.
- **After an error** in `create_subscription`, there is usually nothing left. If cleaning up failed
  too, for example because the source is unreachable or a transaction is active, the subscription
  still exists. Attach it again or drop it.
- **Writes.** Changing rows, `TRUNCATE`, `DROP`, a rename, `ADD COLUMN` and a unique index fail with
  `Error::ReplicatedTableReadOnly`. Reads, other indexes, views, CDC slots, `VACUUM` and checkpoints
  work as for any table.
- **Cycles.** A database cannot follow itself or a copy of its own files. It cannot follow all tables
  of a database that follows it, directly or through others. If such a ring appears later, one of the
  subscriptions halts when a table is created on its source.
- **One source.** Only one `Subscription` can exist for a name at a time. Dropping it detaches the
  source and changes nothing stored.
- **Slots.** While nothing follows the source, its slot there keeps the change log up to the
  retention limits. Drop subscriptions you do not need.

### Following the source ([ingest/follow.rs](../src/ingest/follow.rs))

| Item | Description |
| --- | --- |
| `Subscription::step(&mut self, timeout) -> Result<StepOutcome>` | Applies the next commit of the source, or waits for one. `Retrying` means that the last attempt failed for a reason that passes by itself and the next one was not due in time. |
| `Subscription::spawn(self) -> Result<SubscriptionWorker>` | Calls `step` on a thread until the worker is stopped or dropped, a step fails for good, the subscription is dropped or the database closes. |
| `SubscriptionWorker::stop(self) -> Result<()>` | Ends the thread and detaches the source. Returns the error if a step failed. `is_finished` tells whether it ended by itself. |
| `Database::wait_for_source_commit(&self, name, commit_ts, timeout) -> Result<bool>` | Waits until the copies contain a commit of the source, also while attempts are repeated. Fails if the subscription is halted or dropped. |
| `Database::list_subscriptions(&self) -> Result<Vec<SubscriptionStatus>>` | Position, latest known source commit, counters and the last error. In SQL: `SHOW SUBSCRIPTIONS`. |

- **One commit at a time.** Each commit of the source becomes one local commit, with all its tables.
  A local snapshot always shows the state of one source commit. Tables of different subscriptions
  have no common state. The timestamps of local commits differ from those of the source.
- **After a crash,** the source may send commits again. They are skipped, because the position is
  stored in the same transaction as the rows.
- **Acknowledgements** follow about once per second, when the source has nothing more, and when a worker
  is stopped. If nothing
  in the scope changed, one follows after 5 seconds or later.
- **Changes of the schema.** `CREATE TABLE` (only with `AllTables`), `ADD COLUMN`, a new table name and
  `DROP TABLE` are repeated in the order of the source's commits. `step` returns `SchemaChanged` for
  them. The prefix is put before new names too. A new table gets the primary key of the source, but
  no other indexes. With `Tables`, the tables are followed by their identity: a renamed one is still
  copied, and a new one with an old name is not. If all are dropped, the subscription continues.
- **A dropped table waits** for a moment without any transaction in the database of the copy. Until
  then all later commits wait too, so **a long query on the copy delays replication**.
- **Durability.** Applied commits do not wait for a WAL sync, whatever `sync_on_commit` says. The log
  is synced about once per second, before each acknowledgement, after a failure and when the source is
  detached. If you call `step` yourself, this happens only during these calls. **A power loss can
  undo about the last second of replicated commits**, also after `wait_for_source_commit`. The source
  sends them again once it is attached. They are lost only if the source is lost at the same time.
  Commits of your own transactions are durable as usual, with everything they have read.
- **Speed.** In a test with 8 writing threads the source made 3,126 commits per second, and the copy
  kept up. When catching up it applied 25,812 commits per second.
- **Temporary failures** are tried again after 10 ms, and after up to 5 seconds if they continue: I/O
  errors of the source, too little memory, a full buffer pool, and transactions that are in the way. The
  subscription is `Retrying` meanwhile, and `last_error` has the reason. Hundreds of long
  queries that began [at different times](TRANSACTIONS.md#version-co-location-and-errorpageversionchainfull)
  while the same row kept changing belong here too.
- **Other errors** halt the subscription. Nothing of the failed commit is applied. Remove the cause,
  then attach the source or call `step` again. This tries the same commit again. Commits cannot be
  skipped. Typical causes are a local view that reads a table to be dropped or renamed, a local table
  with the name of a new one, a local synchronous view that rejects the commit, a commit above
  `ingest.max_rows_per_txn`, and a row that is missing here.
- **Closing.** A worker does not keep its own database open. It ends within about 100 ms after the last
  other reference is gone. Stop it first to open the same directory again right away. A
  `DatabaseSource` keeps the source open until the worker has ended.
- **Chains.** The applied commits are in the CDC log of the copy, so another database can follow it.
  If the middle database starts a new subscription, the last one receives its initial copy in several
  commits and **can show a part of a table until that copy is complete**. A durable slot on a copy
  delivers only commits that a power loss cannot undo. Ad-hoc readers (`open_cdc_reader`,
  `open_view_cdc_reader`) do not promise that, so do not store what they deliver from a copy.
  Two databases can also follow single tables of each other.

## Arrow batch scans, cursors, and morsel parallelism

Both `Transaction<'db>` and `OwnedTransaction` expose four Arrow-native scan methods over
half-open `Range<RowId>` ranges ([db.rs](../src/db/mod.rs), [exec/mod.rs](../crates/fdb-query/src/exec/mod.rs)):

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

#### Copies with the rights of a user ([rights/scope.rs](../src/rights/scope.rs))

A host can fill a second database with exactly what one [user](SQL.md#users-and-rights) may read, for
example for the heavy reports of an app:

```rust
let source = Box::new(DatabaseSource::with_user(primary, "reports")?);
let tasks = ("tasks".to_string(), Some("done".to_string()));
let options = SubscriptionOptions::new(ReplicationScope::Tables(vec![tasks]));
let subscription = replica.create_subscription("tasks", source, options)?;
```

- **The copy equals a `SELECT` of the user** at every commit of the source. The condition of the
  right is added to the predicate of the slot. A predicate of the subscription is not evaluated on
  hidden rows, so it cannot show one by failing.
- **The user needs `SELECT` without a list of columns,** because a subscription copies whole rows and
  follows `ADD COLUMN`. Otherwise it fails with `AccessDenied`. To leave out columns, grant a right to
  a materialized view. `AllTables` is refused too, because it would include future tables.
- **The subscription halts with `RightsChanged` once the right changes,** also if the user may read
  more than before. No event arrives after `GRANT` or `REVOKE` has returned, not even one with a
  commit from before. The copy stays as it is. Drop the subscription and create it again. This may
  then be refused.
- **Dropping one of its relations ends it too,** because the rights end with the relation. So
  `DROP TABLE` is not repeated in the copy. `ADD COLUMN` and a rename are.
- **Other changes of rights do not matter,** nor does granting the same condition again.
- **Attach with the same user after a restart.** The slot still has the condition, and it is compared
  with the current right. A source without a user would accept the slot as well, and one with a user
  refuses a slot that was created without one.
- **After a rename,** a condition such as `old_name.space = 1` cannot be used for a new subscription.
  Grant the right again with the new name.

If you create the slot yourself instead of using `DatabaseSource`:

| Method | Description |
| --- | --- |
| `Database::restrict_scope(self: &Arc<Self>, user, &ReplicationScope) -> Result<RestrictedScope>` | Adds the rights of the user, or refuses the scope. `RestrictedScope::scope` is what to create the slot with. |
| `Database::slot_rights(self: &Arc<Self>, user, &CdcSlot) -> Result<SlotRights>` | Call it after creating the slot, before handing out any row, and again after a restart. Fails with `RightsChanged` if the slot does not have the current rights of the user. |
| `SlotRights::check(&self) -> Result<()>` | Call it for every event, **after** reading the event and before handing it out. |
| `RestrictedScope::check(&self) -> Result<()>` | The same without a slot. It also fails if a name in the scope now belongs to another relation. |

The batches of such a slot contain no rows that it does not have, but a number behind a `NULL` can
still be in their buffers, for example the one that `NULLIF` in a view has removed. Call
`ExecBatch::detached` before writing the buffers out. `DatabaseSource::with_user` does it for you.

A subscription of the host itself, with `DatabaseSource::new`, has no limits.

### `PaxRangeCursor<'a>` and `ArrowPaxBatch` ([exec/cursor.rs](../src/exec/cursor.rs), [exec/mod.rs](../crates/fdb-query/src/exec/mod.rs))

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

`Database::split_table_morsels(table_id, range, target_morsels)` ([db.rs](../src/db/mod.rs),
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
execution runtime, `src/lib.rs` re-exports the core primitives from [exec/mod.rs](../crates/fdb-query/src/exec/mod.rs),
[batch.rs](../crates/fdb-query/src/exec/batch.rs), [pipeline/mod.rs](../crates/fdb-query/src/exec/pipeline/mod.rs), and
[spill/mod.rs](../crates/fdb-query/src/exec/spill/mod.rs):

| Symbol(s) | Role |
| --- | --- |
| `ExecBatch`, `ExecBatchCoalescer` | Universal Arrow `RecordBatch` + optional non-null `Int64Array` Z-set weights (`slice`, `filter`, `take`, `negate`, `drop_zero_weights`, batch coalescing). |
| `ExecContext<'a>` | Shared read-only query context carrying the tables of the statement (`&dyn TableAccess`, in `fdb` its `OwnedTransaction`), `params`, `ExecutionConfig`, `AtomicExecutionStats`, cancellation `&AtomicBool`, `MemoryManager`, and `SpillManager`. Made with `ExecContext::new(&db, &txn, &params, &config, &stats, &cancelled)`: the first argument is anything that implements `ExecResources`, the second `TableAccess`. The context does not lead back to the database or the transaction. |
| `Pipeline`, `PipelineBatchIter`, `execute_pipeline`, `execute_pipelines` | Synchronous morsel-driven push-pipeline scheduler (`Source -> VectorizedOp* -> Sink`) and lazy pull iterator. |
| `PipelineSource`, `VectorizedOp`, `PipelineSink`, `BoxedSource`, `BoxedOp`, `BoxedSink` | Extensible operator traits and type-erased wrappers. |
| `VecExpr`, `ColumnarValue` | Vectorized Arrow expression tree and array/scalar evaluation result. |
| `MemoryManager`, `MemoryReservation`, `SpillManager`, `MergeCursor`, `MergeMode` | Bounded-memory accounting (RAII reservations tied to `ExecutionConfig::memory_limit_bytes`), ephemeral spill files, and k-way sorted run merging. |
| `ExecutionStats`, `AtomicExecutionStats` | Per-query counters (`rows_scanned`, `batches_processed`, `pipelines_executed`, `peak_memory_bytes`, `bytes_spilled`, `spill_files_created`, `spine_compactions`, `grace_hash_builds`, `ram_hash_builds`, the recursion counters `recursive_rounds` (executed step rounds), `recursive_frontier_rows` (rows of all nonempty frontiers, anchors included), `recursive_max_frontier_rows` and `recursive_invariant_builds` (hash tables and spools built once and reused by every round), and the ENG-4 adaptive counters `recursive_inlj_rounds` / `recursive_hash_rounds`, one per round of an adaptive step variant). |
| `RecursionProgress`, `ExecutionProgress` | A running recursion's progress: `cte_name` (members of a mutual recursion group joined by `,`), `rounds_completed`, `current_frontier_rows` and `cumulative_rows` (anchor included). Published after the anchor and after each round; read through `SqlBatchStream::progress` or `CancelToken::progress`. |
| `RecursiveTelemetry`, `RecursionTermination`, `StageTelemetry`, `StageKey`, `AnalyzeTelemetry` | Per-pipeline measurements behind `EXPLAIN ANALYZE`: rows, wall time, spill bytes, peak memory, and for recursive stages the round count, termination reason, frontier sizes and histogram, and adaptive index/hash rounds. |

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
| `read_ts` | `(&self) -> Option<u64>` | The latest commit that the open transaction sees, besides its own changes. `None` outside of a transaction. [Combines a query with the changes of a view](#follow-a-view-without-contents). |
| `set_user` | `(&mut self, user: Option<&str>) -> Result<()>` | Run the following calls with the rights of a user, or without limits for `None`. See [below](#sessions-with-a-user). |
| `user` | `(&self) -> Option<&str>` | The user that calls run as. |
| `set_cancel_token` | `(&mut self, token: Option<CancelToken>)` | Lets another thread [cancel](#cancel-a-statement) the following calls. |
| `set_allowed` | `(&mut self, kinds: &[StatementKind])` | Allows only these [kinds of statements](#allow-only-some-statements) from now on. |
| `last_original_error` | `(&self) -> Option<Arc<Error>>` | The full error behind the last failing call or stream pull while a user is set. Cleared at the start of every subsequent user call or stream pull so stale errors never leak across calls; left untouched when `user()` is `None`. |
| `ingest_target` | `(&self, relation: &str) -> Result<IngestTarget>` | Like `Database::ingest_target`, but with a user only for [what it reads](#z-sets-of-a-user). |
| `is_ingest_target_valid` | `(&self, target: &IngestTarget) -> bool` | Cheap freshness check for a cached `IngestTarget` against this session's database, active user, open transaction snapshot, schema, indexes, views, and rights (see also `IngestTarget::is_valid`). |
| `apply_zset` | `(&mut self, delta: &[IngestDelta]) -> Result<IngestCounts>` | Like `OwnedTransaction::apply_zset`, in the open transaction or in one of its own. With a user, checks every row. |
| `check_zset` | `(&mut self, delta: &[IngestDelta]) -> Result<IngestCounts>` | The counts or the error of `apply_zset`, without writing. |
| `apply_zset_rows` | `(&mut self, delta: &[IngestRowsDelta<'_>]) -> Result<IngestCounts>` | Like `apply_zset`, taking direct `(Vec<Value>, Weight)` slices without constructing Arrow `RecordBatch`es. |
| `check_zset_rows` | `(&self, delta: &[IngestRowsDelta<'_>]) -> Result<IngestCounts>` | Like `check_zset`, taking direct `(Vec<Value>, Weight)` slices without writing. |
| `get_by_key` | `(&self, table: &str, key: &[Value]) -> Result<Option<Vec<Value>>>` | Primary-key point lookup on a permanent table enforcing `StatementKind::Query`, cancellation, and the active user's `SELECT` column and row rights without SQL parsing or pipeline setup. |
| `get_many_by_key` | `(&self, table: &str, keys: &[&[Value]]) -> Result<Vec<Option<Vec<Value>>>>` | Batched primary-key lookups under one MVCC snapshot (the open transaction or a single autocommit snapshot), enforcing the same user rights as `get_by_key`. |
| `create_in_memory_view_params` | `(&self, name: &str, sql_query: &str, params: &[Value], options: InMemoryViewOptions) -> Result<()>` | Create a parameterized in-memory materialized view (`$1`, `$2`, ...) without formatting parameter values into SQL text. Enforces `StatementKind::Schema`, the session's `CancelToken`, and the active user's `CREATE VIEW` and `SELECT` rights. |
| `open_view_cdc_reader` | `(&self, view: &str) -> Result<ViewReader>` | The changes of a materialized view after the `position()` of the reader, without its rows. Needs the same rights as the next one. Also for a view [without contents](#follow-a-view-without-contents). |
| `open_view_cdc_reader_with_snapshot` | `(&self, view: &str) -> Result<(ViewReader, ViewRows)>` | The rows of a materialized view and all later changes, with a user only as long as it [reads the same as the creator](#follow-a-view-with-the-rights-of-a-user). |
| `set_setting` | `(&mut self, name: &str, value: Value) -> Result<()>` | Validate and set a session-scoped setting (`max_recursion_rounds`, `max_recursion_rows`, `random_seed`, `recursive_lazy_build_threshold`, `statement_memory_limit_bytes`, `worker_threads`). |
| `setting` | `(&self, name: &str) -> Result<Value>` | Read the current typed `Value` of a session setting (including active `SET LOCAL` transaction overrides). |
| `settings` | `(&self) -> &SessionSettings` | Borrow the full `SessionSettings` state for this session. |
| `last_exec_stats` | `(&self) -> ExecutionStats` | Telemetry from the most recent materialized call (`execute`, `execute_params`, `execute_prepared`, or the final statement of `execute_batch`). Streaming queries report stats via `SqlBatchStream::stats()`. |
| `execute` | `(&mut self, sql: &str) -> Result<SqlResult>` | Parse, bind, plan, and execute one SQL statement. |
| `execute_params` | `(&mut self, sql: &str, params: &[Value]) -> Result<SqlResult>` | Execute one SQL statement with positional parameters (`$1`, `$2`, ...). The session [keeps the plans](SQL.md#sql-text-that-comes-again) of the last 64 texts. |
| `execute_batch` | `(&mut self, sql: &str) -> Result<Vec<SqlResult>>` | Split and execute one or more semicolon-separated SQL statements sequentially. |
| `prepare` | `(&self, sql: &str) -> Result<PreparedStatement>` | Parse, bind, optimize, and plan once for zero-replan repeated execution. Remembers what the plan depends on, and binds to the originating `Database` handle. |
| `execute_prepared` | `(&mut self, stmt: &PreparedStatement, params: &[Value]) -> Result<SqlResult>` | Re-validates database handle and catalog stamps, then executes `stmt` with `params`. Plans it again first if an index of its tables was created or dropped, or if [a table has become a different one](SQL.md#prepared-statements-sqlsessionprepare). |
| `execute_stream` | `(&self, sql: &str) -> Result<SqlBatchStream<'_>>` | Lazy vectorized stream for a read-only query (`SELECT`, `EXPLAIN`, `SHOW`, `DESCRIBE`). Rejects DML/DDL with `Error::SqlExec`. |
| `execute_stream_params` | `(&self, sql: &str, params: &[Value]) -> Result<SqlBatchStream<'_>>` | Parameterized lazy vectorized stream. |
| `execute_stream_params_with_token` | `(&self, sql: &str, params: &[Value], cancel: CancelToken) -> Result<SqlBatchStream<'_>>` | Like `execute_stream_params`, with a caller-supplied `CancelToken` active during eager upstream pipeline breakers (sorts, hash builds, CTE spools) as well as subsequent batch pulls. |
| `execute_prepared_stream` | `(&self, stmt: &PreparedStatement, params: &[Value]) -> Result<SqlBatchStream<'_>>` | Stream a previously prepared read-only statement. |
| `execute_prepared_stream_with_token` | `(&self, stmt: &PreparedStatement, params: &[Value], cancel: CancelToken) -> Result<SqlBatchStream<'_>>` | Stream a prepared read-only statement with an upfront `CancelToken`. |

### Sessions with a user

A host that runs the SQL of an app sets the [user](SQL.md#users-and-rights) of this app first:

```rust
session.set_user(Some("reports"))?;
let result = session.execute(sql_of_the_app);
if result.is_err() {
    // Can name what the app must not know.
    eprintln!("{:?}", session.last_original_error());
}
session.set_user(None)?;
```

- **The user belongs to each call, not to the transaction.** A host can begin a transaction, let a user read and write in it and commit it afterwards. The user also sees what the host changed in it, as far as its rights go.
- **An unknown user** fails with `UserNotFound` and the session keeps its user. If the user is dropped later, every further call fails, also after a new user got the same name.
- **A change of rights applies to the next call.** Statements that a user prepared before, open streams and ingest targets then fail with `RightsChanged` or `IngestTargetInvalid`. They also do if they use an ordinary view of another user, or a view above one, and the rights of its creator changed. No other change matters to them. A prepared statement only runs for whoever prepared it.
- **An app can follow a materialized view,** see [below](#follow-a-view-with-the-rights-of-a-user).
- **A user can create tables and views.** `CdcReader`s, slots and `MaterializedView` handles of such a view fail with `RightsChanged` once its creator lost a right that it was built with. Prepared statements and streams of the host that use an ordinary view of a user fail once the rights of this user change.
- **An app can end a transaction.** `COMMIT` and `ROLLBACK` of a user also end one that the host has begun. Check `in_transaction` after each call if yours must stay open, or do not pass such statements on.
- **Batches contain nothing else.** The buffers of a batch from a stream of a user hold only the values of its rows, so they can be written into shared memory or sent as Arrow IPC. Batches of the host can share buffers with rows that a filter has removed. `ExecBatch::detached` makes such a copy of any batch.
- **Only SQL and Z-sets are restricted.** Never let the app reach the `SqlSession` or the `Database` itself, see [What an app may reach](#what-an-app-may-reach).
- **Time is not hidden.** How long a statement takes can depend on hidden rows.

#### Allow only some statements

`SqlSession::set_allowed` limits a session, with or without a user, to some kinds of statements. A host can pass on queries and writes of an app, for example, and create its views itself:

```rust
session.set_allowed(&[StatementKind::Query, StatementKind::Write, StatementKind::Show]);
```

| `StatementKind` | Statements |
| --- | --- |
| `Query` | `SELECT`, `VALUES`, `get_by_key`, `get_many_by_key`, also `open_view_cdc_reader` and `open_view_cdc_reader_with_snapshot` |
| `Write` | `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `TRUNCATE`, also `apply_zset`, `check_zset`, `apply_zset_rows`, and `check_zset_rows` |
| `Transaction` | `BEGIN`, `COMMIT`, `ROLLBACK` |
| `Show` | `SHOW`, `DESCRIBE` |
| `Schema` | `CREATE`, `ALTER TABLE` and `DROP` for tables, views, indexes and triggers, also `CREATE TABLE ... AS`, `SELECT ... INTO`, and `create_in_memory_view_params` |
| `Admin` | `SET`, `RESET`, `GRANT`, `REVOKE`, `CREATE USER`, `DROP USER`, everything that configures the CDC log or the life of a view, `VACUUM`, `CHECKPOINT` |

- **`EXPLAIN` has the kind of the statement that it explains.** `PreparedStatement::kind` returns the kind. `PreparedStatement::plan` returns the current plan, for example for `explain()`.
- **Everything else fails with `StatementNotAllowed`** before a name in it is looked up. An open transaction goes on.
- **`execute_batch` runs the statements before the refused one,** because each is checked when its turn comes. Those after it do not run.
- **The set counts when a statement starts.** A statement that was prepared earlier is checked again. A stream or a reader that is already open goes on.
- **It does not replace rights.** `Query` allows every query, and a `SELECT` of the host reads everything.

#### Follow a view with the rights of a user

`SqlSession::open_view_cdc_reader_with_snapshot` returns the rows of a materialized view at one commit and a reader for the changes of all later ones. Several apps with the same rights can share one view:

```rust
let (mut reader, mut rows) = session.open_view_cdc_reader_with_snapshot("open_tasks")?;
while let Some(batch) = rows.next_batch()? {
    show(batch); // Rows with weights
}
while let Some(mut change) = reader.next_batch_blocking(None)? {
    while let Some(batch) = change.rows.next_batch()? {
        update(change.commit_ts, batch);
    }
}
```

- **A user may follow a view that would have the same contents if it had created the view.** It needs a `SELECT` right to each table and view that the view names, with the same columns and the same text of the condition as the creator. A relation that the creator owns counts like one without limits. If it reads more, less or something else, there is no such view for it (`TableNotFound`).
- **A right to the view itself does not help.** Then the error is `AccessDenied` instead. A right with a condition cannot be applied to changes that were computed for somebody else.
- **A view of the host is always refused.** Create a view that apps follow in a session with one of the users.
- **Once `GRANT`, `REVOKE` or `DROP USER` has returned, nothing arrives that the user may not read anymore.** The reader, also one that waits, and all rows that were not read yet fail with `RightsChanged`. Other readers go on. If the rights of the creator change, the view is dropped and all of its readers fail.
- **A reader that is too slow** fails with `CdcSlotExpired`, and a reader of an evicted [in-memory view](SQL.md#in-memory-views) with `ViewEvicted`. For a user, both leave out the commits, and an eviction does not name another view. After any error, open a new reader.
- **`next_batch_blocking` returns `None`** after its timeout or if the view was dropped.
- **Batches contain nothing else,** like those of a stream. Without a user, they are not copied.
- **The reader does not need the session.** It keeps the database open and the view from expiring. The [token](#cancel-a-statement) and the [allowed kinds](#allow-only-some-statements) of the session only count while it is opened.

#### Follow a view without contents

A view with [`contents = none`](SQL.md#views-without-contents) has no snapshot. Combine its changes with an ordinary query, which can also read just a part of the rows through an index:

```rust
let mut reader = session.open_view_cdc_reader("open_tasks")?;
session.execute("BEGIN")?;
let read_ts = session.read_ts().expect("BEGIN has succeeded");
show(session.execute("SELECT id, title FROM tasks WHERE list = 3 AND NOT done")?);
session.execute("COMMIT")?;

while let Some(mut change) = reader.next_batch_blocking(None)? {
    if change.commit_ts <= read_ts {
        continue; // The query has seen it.
    }
    while let Some(batch) = change.rows.next_batch()? {
        update(change.commit_ts, batch); // All lists. Keep the rows of list 3.
    }
}
```

- **Open the reader before the transaction.** The transaction then never reads at a commit before `position()`, so no change is missing between the two.
- **Once `latest_commit_ts()` has returned a commit, `next_batch` finds all changes up to it.** So the shown rows are complete up to this commit when `next_batch` returns `None`. `read_ts()` does not wait for the readers like this: right after `BEGIN`, a change that the query sees may still be on its way.
- **After any error of the reader, start again** with a new reader and a new query. After `ViewEvicted`, also drop the view and create it again.
- **It works for every `REFRESH SYNC` view,** and the rights are the same as [above](#follow-a-view-with-the-rights-of-a-user).

#### A host with two users

The host below runs the SQL of two apps. Each app has a session of its own, so that one cannot end the transaction of the other.

```rust
use std::collections::BTreeMap;
use std::sync::Arc;

use fdb::exec::batch::rows_to_record_batch;
use fdb::{Database, DbConfig, Error, ExecBatch, IngestDelta, SqlResult, SqlSession, Value};

struct Host {
    db: Arc<Database>,
    /// One session for each installed app.
    apps: BTreeMap<String, SqlSession>,
}

impl Host {
    fn install(&mut self, app: &str, rights: &[&str]) -> fdb::Result<()> {
        // `app` is a name that the host has checked, not input from the app.
        let create = format!("CREATE USER {app}");
        let mut change = vec![create.as_str()];
        change.extend(rights);
        // Either all of it applies or nothing.
        self.db.change_rights(&change)?;
        let mut session = SqlSession::new(Arc::clone(&self.db));
        session.set_user(Some(app))?;
        self.apps.insert(app.into(), session);
        Ok(())
    }

    /// Runs what an app has sent. How the host knows which app it was is its own task.
    fn call(&mut self, app: &str, sql: &str, params: &[Value]) -> fdb::Result<SqlResult> {
        let session = self.apps.get_mut(app).expect("an installed app");
        let result = session.execute_params(sql, params);
        if let Err(error) = &result {
            // The app gets `error`. The original can name what it must not know.
            eprintln!("{app}: {error} ({:?})", session.last_original_error());
        }
        result
    }

    fn uninstall(&mut self, app: &str) -> fdb::Result<()> {
        self.apps.remove(app);
        self.db.change_rights(&[&format!("DROP USER {app}")])
    }
}

fn main() -> fdb::Result<()> {
    let dir = std::env::temp_dir().join("fdb_two_users");
    let _ = std::fs::remove_dir_all(&dir);
    let db = Arc::new(Database::open(&dir, DbConfig::default())?);

    // The tables of the host come first, so that no app can take their names.
    let mut host = SqlSession::new(Arc::clone(&db));
    host.execute_batch(
        "CREATE TABLE tasks (space BIGINT, id BIGINT, title VARCHAR NOT NULL,
             price BIGINT NOT NULL DEFAULT 0, done BOOLEAN NOT NULL DEFAULT FALSE,
             PRIMARY KEY (space, id));
         INSERT INTO tasks VALUES (1, 1, 'Paint', 50, FALSE), (2, 1, 'Gift', 777, FALSE);",
    )?;

    let mut hosted = Host { db: Arc::clone(&db), apps: BTreeMap::new() };
    hosted.install("tasks_app", &["GRANT SELECT, INSERT, UPDATE, DELETE ON tasks TO tasks_app"])?;
    hosted.install(
        "reports",
        &[
            "GRANT SELECT (space, id, title, done), UPDATE (done) ON tasks TO reports
                 WHERE space = 1",
            "GRANT CREATE VIEW ON DATABASE TO reports",
        ],
    )?;

    // Both send the same query, but `reports` sees one row and no price.
    let all = "SELECT * FROM tasks";
    let SqlResult::Query { rows, .. } = hosted.call("tasks_app", all, &[])? else { panic!() };
    assert_eq!((rows.len(), rows[0].len()), (2, 5));
    let SqlResult::Query { rows, .. } = hosted.call("reports", all, &[])? else { panic!() };
    assert_eq!((rows.len(), rows[0].len()), (1, 4));

    // A hidden column does not exist, a hidden row is not found, the rest is denied.
    assert!(hosted.call("reports", "SELECT price FROM tasks", &[]).is_err());
    let sql = "UPDATE tasks SET done = TRUE WHERE space = $1";
    let done = hosted.call("reports", sql, &[Value::Int64(2)])?;
    assert!(matches!(done, SqlResult::Mutation { rows_affected: 0 }));
    let denied = hosted.call("reports", "DELETE FROM tasks", &[]);
    assert!(matches!(denied, Err(Error::AccessDenied { .. })));

    // A Z-set has the columns that the user reads. The price stays as it is.
    let session = hosted.apps.get_mut("reports").expect("installed");
    let target = session.ingest_target("tasks")?;
    let task = |done| {
        let title = Value::VarChar("Paint".into());
        vec![Value::Int64(1), Value::Int64(1), title, Value::Bool(done)]
    };
    let rows = rows_to_record_batch(target.schema(), &[task(false), task(true)])?;
    let rows = ExecBatch::with_weights(rows, vec![-1, 1].into())?;
    assert_eq!(session.apply_zset(&[IngestDelta { target, rows }])?.updated, 1);

    // The view shows what `reports` may read, also to `tasks_app`.
    hosted.call("reports", "CREATE MATERIALIZED VIEW open_tasks AS
        SELECT space, COUNT(*) AS n FROM tasks WHERE NOT done GROUP BY space", &[])?;
    db.change_rights(&["GRANT SELECT ON open_tasks TO tasks_app"])?;
    hosted.call("tasks_app", "SELECT * FROM open_tasks", &[])?;

    // Its views go with an app.
    hosted.uninstall("reports")?;
    let gone = hosted.call("tasks_app", "SELECT * FROM open_tasks", &[]);
    assert!(matches!(gone, Err(Error::TableNotFound(_))));

    drop((hosted, host, db));
    std::fs::remove_dir_all(&dir)?;
    Ok(())
}
```

#### What an app may reach

Every method that takes SQL, a name or an ID either checks the user of its session or is only for the host:

| With the rights of the user | Only for the host |
| --- | --- |
| `SqlSession`: `execute`, `execute_params`, `execute_batch`, `prepare`, all `execute_prepared*` and `execute_stream*` | `SqlSession`: `set_user`, `set_allowed`, `db`, `set_setting`, `setting`, `settings`, `last_exec_stats`, `last_original_error` |
| `SqlSession`: `ingest_target`, `apply_zset`, `check_zset`, `open_view_cdc_reader_with_snapshot` | `SqlBatchStream`: `stats` and `progress`, whose counters include hidden rows |
| `DatabaseSource::with_user`, [as a source of copies](#copies-with-the-rights-of-a-user-rightsscopers) | `DatabaseSource::new` |
| | All of `Database`, also `get_view`, `ingest_target`, CDC readers and slots. `restrict_scope` and `slot_rights` check a user that the host names. |
| | All of `OwnedTransaction`, `Transaction`, `IngestStream`, `Subscription` and `MaterializedView` |
| | The functions of the modules, such as `sql::binder::parse_and_bind` and `sql::executor::execute_plan` |

#### Z-sets of a user

```rust
// GRANT SELECT (space, id, title, done), UPDATE (done) ON tasks TO reports WHERE space = 1;
session.set_user(Some("reports"))?;
let target = session.ingest_target("tasks")?; // space, id, title, done
// -1 (1, 7, 'Paint', FALSE)
// +1 (1, 7, 'Paint', TRUE)
let counts = session.apply_zset(&[IngestDelta { target, rows }])?;
```

For a user, a table or view behaves like a [view](#views-as-targets) that shows only the readable columns and rows. The target needs the `SELECT` right, and the readable columns must identify a row: the primary key, a unique index over `NOT NULL` columns, or every column.

| Rows in the delta | Needs | Hidden columns |
| --- | --- | --- |
| Insertion only | `INSERT`. Columns without this right must hold their defaults. | Get their defaults |
| Retraction and insertion with the same key | `UPDATE` for the columns that differ | Keep their values |
| Retraction only | `DELETE` | |
| Retraction and insertion with another key | `DELETE` and `INSERT` | **Get their defaults** |

Old and new rows must meet the condition of the action and that of `SELECT`. If one row does not, nothing is written and the call fails with `AccessDenied`. The transaction remains usable.

- **Hidden rows do not exist.** Retracting one is a `RowMissing` conflict without a `current` row. Inserting its key is a conflict too, so **a user can find out that a key is taken**. It cannot do so for keys that its rights would not let it insert.
- **A target belongs to its user and the current rights.** For anybody else, also for the host, after any `GRANT` or `REVOKE`, and after the database was opened again it fails with `IngestTargetInvalid`. Resolve it again. This also applies to a target of the host if a user created the view or one below it. A user cannot use a target from `Database::ingest_target` either.
- **`check_zset` also accepts tables that a subscription owns.** A host can check a change of a user there and then make it at the source. It does not see what only fails while writing or committing, such as a `WriteConflict`.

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

### Cancel a statement

Give the session a token and cancel it from any thread. The running call then fails with
`Error::Cancelled` and has changed nothing:

```rust
let token = fdb::CancelToken::new();
session.set_cancel_token(Some(token.clone()));
std::thread::spawn(move || {
    std::thread::sleep(std::time::Duration::from_secs(5));
    token.cancel();
});
let result = session.execute(sql);
session.set_cancel_token(None);
```

- **The token applies to every later call,** also `prepare`, `ingest_target`, `apply_zset`,
  `check_zset` and the streams that the session opens. It stays cancelled, so set a new one for the
  next statement.
- **An open transaction goes on as after any other error.** If the statement had already changed
  rows, only `ROLLBACK` is left. Otherwise you can go on.
- **`ROLLBACK` ignores the token.**
- **A cancelled `COMMIT` rolls everything back** and ends the transaction. Views that it was
  computing stay as they were, and no in-memory view is evicted. Once the commit is being written to
  the log it can no longer be cancelled, and succeeds.
- **A stream** returns `Some(Err(Error::Cancelled))` once, then `None`, also if it was cancelled
  while it computed a batch. If it ends without the error, no row is missing. Its own token ends it
  without an error.

A statement notices the token within a few milliseconds. A query that sorts, or has window functions
or ordered aggregates, has to free what it collected, which takes up to 30 ms with a memory limit of
256 MiB. Some work is always finished, so the call can return later:

| Work | What bounds it |
| --- | --- |
| Undoing rows that the statement wrote | Their number: about 30 ms for 20,000 inserted rows with one index |
| Parsing the SQL text | Its length: usually 10 to 30 ms per 100 KB, and up to 80 ms if it consists of very short words. So limit the length of what untrusted users send. For large imports use parameters or [Z-sets](#z-sets-of-a-user) |
| Waiting for a lock | Whoever holds it: a commit that is being written, a `CHECKPOINT` or `VACUUM` of a page or batch, or a view that is being registered. A `CREATE MATERIALIZED VIEW` holds up other DDL while it reads its tables, but it can be cancelled itself |
| Waiting for the disk while a temporary file is written or deleted | The disk. While another program kept a virtual disk busy, cancelling the creation of a large view took up to 1 s instead of 20 ms. Another thread closes the deleted files of a cancelled statement, which takes longest |
| `CREATE TABLE AS` while another transaction is active | The rest of its rows. The new table could not be dropped then, so the statement succeeds |
| Freeing the pages of `DROP`, `TRUNCATE` and indexes | Their number, once the change is in the log |

### Streaming queries, `CancelToken`, and `ReadOnlyGuard` ([executor.rs](../src/sql/executor.rs))

`SqlBatchStream<'a>` implements `Iterator<Item = Result<ExecBatch>>` and also exposes:

- `next_batch(&mut self) -> Option<Result<ExecBatch>>`
- `next_batch_with_eof(&mut self) -> Option<Result<(ExecBatch, bool)>>`: pulls the next batch and
  returns `true` alongside it when the stream is already known to be exhausted, immediately
  releasing any owned autocommit MVCC read snapshot without requiring a follow-up poll
- `look_ahead(&mut self) -> Result<bool>`: whether another batch follows. If that is not known yet, it
  computes the next batch and keeps it for the next call of `next_batch`. The answer is always right,
  also for filtered scans, where `eof` can be `false` although no later row matches. As soon as no
  more batches have to be computed, the snapshot is released. An error ends the stream, as with
  `next_batch`. Cancellation and the rights of the user are checked again before the kept batch is
  returned
- `is_exhausted(&self) -> bool`: conservative check returning `true` when no further batches can
  be produced (`StreamInner::Done`, empty materialized streams, or drained streaming pipelines)
- `columns(&self) -> &[ColumnMeta]` and `schema(&self) -> SchemaRef` (every emitted `ExecBatch` is
  zero-copy schema-aligned to match `schema()`)
- `stats(&self) -> ExecutionStats`
- `progress(&self) -> Option<RecursionProgress>`: the most recently evaluated recursive CTE's
  rounds and frontier sizes, or `None` for a query without recursion
- `cancel(&self)` and `cancel_token(&self) -> CancelToken`

`CancelToken` is a shared handle (`new()`, `cancel()`, `is_cancelled()`, `flag()`,
`progress()`). Calling `cancel()` from any thread stops a running stream cleanly. The token
of the session ends its streams [with an error](#cancel-a-statement).

A stream evaluates its recursive CTEs while `execute_stream_params_with_token` or
`execute_prepared_stream_with_token` is opening it, before the stream value exists. To watch a
long recursion, keep a clone of the token and call `token.progress()` from another thread: it
returns `None` until the anchor has run, then a `RecursionProgress` updated after every round. Each
stream opened with the token resets it.

```rust
let token = fdb::CancelToken::new();
let watcher = token.clone();
std::thread::spawn(move || loop {
    if let Some(p) = watcher.progress() {
        eprintln!("{}: round {}, frontier {}", p.cte_name, p.rounds_completed, p.current_frontier_rows);
    }
    std::thread::sleep(std::time::Duration::from_secs(1));
});
let stream = session.execute_stream_params_with_token(sql, &[], token)?;
```

Cancellation:

- If cancelled **before or during** the eager breaker phase of `execute_stream_params_with_token` /
  `execute_prepared_stream_with_token`, opening the stream returns `Err(Error::Cancelled)`.
- If cancelled **after** the stream is open, the next `next_batch()` poll releases the owned MVCC
  snapshot and returns `None` (or stops an in-progress batch early).

An autocommit `SqlBatchStream` owns a `ReadOnlyGuard` ([executor.rs](../src/sql/executor.rs))
wrapping an `OwnedTransaction`. `ReadOnlyGuard` is also re-exported for direct Rust callers who want
RAII `finish_readonly()` cleanup (`ReadOnlyGuard::new(txn)`, `txn()`, `finish(self)`). While an
autocommit stream is open, its snapshot pins `oldest_active_read_ts()`, so `vacuum()` cannot
reclaim newer dead versions and deferred `DROP TABLE` / `DROP INDEX` page reclamation waits until
the stream is drained (or receives `eof == true` from `next_batch_with_eof()`, or looks ahead at the
last batch), cancelled, or
dropped. Note that `PointGet` and metadata streams (`EXPLAIN`/`SHOW`/`DESCRIBE`) materialize
eagerly and do not keep a snapshot pinned while iterating.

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

### `Database` CDC methods ([db.rs](../src/db/mod.rs))

| Method | Signature | Behavior |
| --- | --- | --- |
| `create_cdc_slot` | `(&self, name: &str, from_commit_ts: u64, subscription: CdcSubscription) -> Result<CdcSlot>` | Inclusive covered start for an initialized replica. |
| `create_cdc_slot_with_snapshot` | `(self: &Arc<Self>, name: &str, subscription: CdcSubscription) -> Result<(CdcSlot, CdcSnapshot)>` | Freeze selected schemas and visible rows at the pending slot cut. |
| `complete_cdc_bootstrap` | `(&self, slot: &str, generation: u64) -> Result<()>` | Completes the bootstrap of a table or view slot without its `CdcBootstrap` handle, for example after a restart. Call it only once the snapshot is durable at the destination. Can be repeated. Fails with `CdcStaleGeneration` for any other generation. |
| `create_view_cdc_slot_with_snapshot` | `(&self, name: &str, view_name: &str) -> Result<(CdcSlot, CdcViewSnapshot)>` | Subscribe durably to the output of a materialized view. See [durable view subscriptions](CDC.md#durable-view-subscriptions). |
| `create_filtered_view_cdc_slot_with_snapshot` | `(&self, name: &str, view_name: &str, predicate: &str) -> Result<(CdcSlot, CdcViewSnapshot)>` | The same for the output rows that satisfy a SQL expression. |
| `create_view_cdc_slot` | `(&self, name: &str, view_name: &str, from_commit_ts: u64, predicate: Option<&str>) -> Result<CdcSlot>` | Inclusive start in output that another slot still retains, for an initialized replica. |
| `view_cdc_stats` | `(&self, name: &str) -> Result<Option<ViewCdcStats>>` | Progress, lag, size and failures of a view's durable output. `None` without a durable subscription. |
| `open_cdc_slot` | `(&self, name: &str) -> Result<CdcSlotReader>` | Resume a ready generation after the durable cut. |
| `open_cdc_reader` | `(&self, from_commit_ts: u64, table_filter: Option<Vec<TableId>>) -> Result<CdcReader>` | Opens an ad-hoc `CdcReader` starting at `from_commit_ts` (inclusive). **Pins nothing** — sealed segments can be reclaimed under it, causing `Error::CdcSlotExpired`. |
| `drop_cdc_slot` | `(&self, name: &str, generation: u64) -> Result<()>` | Remove one generation and trigger GC. |
| `list_cdc_slots` | `(&self) -> Vec<CdcSlot>` | Lists all durable slots persisted in the CDC manifest. |
| `cdc_config` | `(&self) -> CdcConfig` | Returns the persisted internal `CdcConfig` stored in `CatalogData`. |
| `cdc_recording_scope` | `(&self) -> CdcRecordingScope` | Returns the effective base-table recording scope (`None`, `Tables(Vec<TableId>)`, or `AllTables`). |
| `set_delta_buffering` / `delta_buffering_scope` | `(&self, scope: CdcRecordingScope)` / `(&self) -> CdcRecordingScope` | Configures in-memory delta buffering for matching tables so new CDC consumers can register without triggering `Error::CdcConsumerRaced`, while emitting zero WAL `LogicalDeltaChunk` or `.clog` frames when no consumer needs them. |
| `set_cdc_config` / `update_cdc_config` | `(&self, ...) -> Result<CdcConfig>` | Validates, persists in WAL-backed `CatalogData`, reconciles `manifest.current` floors, and propagates retention live. |
| `set_table_cdc_retention` / `set_view_cdc_retention` | `(&self, id, Option<CdcRetentionOverride>) -> Result<CdcConfig>` | Sets or clears granular per-table or per-view retention (`min_retention_secs`, `max_retention_secs`, `max_retention_bytes`). |
| `cdc_stats` | `(&self) -> CdcStats` | Operational counters for retained segments, watermarks, GC, compaction, and degradation. |
| `cdc_degradation` | `(&self) -> Option<CdcDegradation>` | Details of the first CDC stream failure (`reason`, `at_commit_ts`, `retryable`), if any. |

### `CdcReader` and stream types ([cdc/reader.rs](../src/cdc/reader.rs), [cdc/mod.rs](../src/cdc/mod.rs))

| Type / Method | Definition / Behavior |
| --- | --- |
| `CdcReader::next_batch(&mut self) -> Result<Option<CdcBatch>>` | Non-blocking poll for the next matching `CdcBatch`; returns `Ok(None)` at the current tail. |
| `CdcReader::next_batch_blocking(&mut self, timeout: Option<Duration>) -> Result<Option<CdcBatch>>` | Waits on the log's condition variable until a matching batch arrives, `timeout` elapses, or the owning `Database` is dropped. |
| `CdcReader::position(&self) -> u64` | Highest `commit_ts` returned or skipped so far (`0` before reading commit 1). |
| `CdcBatch` | `{ commit_ts: u64, txn_id: TxnId, entries: Vec<CdcEntry> }` — one atomic committed transaction or DDL event. |
| `CdcEntry` | `ZSetDelta { table_id: TableId, schema_version: u32, delta: ExecBatch }` or `Ddl(CdcDdlEvent)`. |
| `CdcDdlEvent` | `CreateTable { table_id, schema, primary_key }`, `AddColumn { table_id, schema_version, column }`, or `DropTable { table_id }`. Provides `table_id(&self) -> TableId`. |
| `CdcSlot` | Public fields are `name`, `acked_commit_ts`, `generation`, `subscription` and `bootstrap_pending`. |
| `CdcSlotReader` | `next_event()` and `next_event_blocking(timeout)` yield `CdcReadEvent::Batch` or `Progress`. Use `generation()`, `position()`, `stats()` and `ack(ts)`. See [scoping and receipts](CDC.md#scope-and-durable-events). |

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
    let scope = fdb::CdcSubscription::Tables(vec![fdb::CdcTableSubscription {
        table_id: orders, predicate: Some("qty > 0".into()),
    }]);
    let (slot, snap) = db.create_cdc_slot_with_snapshot("warehouse_sync", scope)?;
    assert_eq!(snap.read_ts(), slot.acked_commit_ts);
    let mut rows = 0;
    let done = snap.scan(|_, batch| { rows += batch.num_rows(); Ok(()) })?;
    assert_eq!(rows, 1);
    // In production, commit the snapshot at the destination here.
    done.complete()?;

    // Apply a subsequent update after the snapshot.
    let mut t2 = db.begin_txn();
    t2.update(orders, r1, &[(1, Value::Int64(5))])?;
    let update_ts = t2.commit()?;

    // Tail from the slot starting strictly after the snapshot watermark.
    let mut reader = db.open_cdc_slot("warehouse_sync")?;
    let Some(fdb::CdcReadEvent::Batch(batch)) =
        reader.next_event_blocking(Some(Duration::from_secs(1)))?
    else { panic!("expected committed update delta") };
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

    reader.ack(batch.commit_ts)?;
    assert_eq!(reader.position(), update_ts);
    Ok(())
}
```

## Live DBSP materialized views (`src/dbsp/view.rs`)

`Database` maintains live incremental materialized views synchronously in Stage 3 commit order
([db.rs](../src/db/mod.rs), [view.rs](../src/dbsp/view.rs)). Registering a view drains in-flight
commits, validates columns and optional `ColumnPredicate`s, seeds the view from the current
committed snapshot, and arms logical delta recording.

### `Database` view management methods ([db.rs](../src/db/mod.rs))

| Method | Signature | Description |
| --- | --- | --- |
| `create_materialized_view` | `(&self, name: &str, sql_query: &str, refresh_mode: ViewRefreshMode) -> Result<Arc<MaterializedView>>` | Parse, optimize, validate, seed, save, and register a spine-backed DBSP materialized view (`Sync` or `Async`). Durable when it returns. |
| `create_in_memory_view` | `(&self, name: &str, sql_query: &str, refresh_mode: ViewRefreshMode, limit_bytes: Option<usize>) -> Result<Arc<MaterializedView>>` | Like `create_materialized_view`, but the view lives in RAM only and is gone when the database closes. `None` uses the configured default limit. The default time limit applies as well. See [In-memory views](SQL.md#in-memory-views). |
| `create_in_memory_view_params` | `(&self, name: &str, sql_query: &str, params: &[Value], options: InMemoryViewOptions) -> Result<Arc<MaterializedView>>` | Like `create_in_memory_view`, binding positional parameters (`$1`, `$2`, ...) directly from `params` into the view IR without SQL literal serialization, configured via `InMemoryViewOptions`. |
| `view_memory_stats` | `(&self, name: &str) -> Result<ViewMemoryStats>` | `limit_bytes`, `used_bytes`, `peak_bytes`, `state_bytes`, `runs` and `evicted_at` of an in-memory view, `user_pool` (`ViewPoolStats`) if it shares a pool with the other views of its user, and `last_step` and `slowest_step`, its computing time per commit if it has a time limit. Fails with `Error::SqlPlan` for other views. |
| `set_view_ttl` | `(&self, name: &str, ttl: Option<Duration>) -> Result<()>` | Delete `name` once it has not been used for `ttl` (whole seconds). `None` keeps it. **Expiry deletes the definition too**, and reopening the database starts the TTL again. See [Delete unused views](SQL.md#delete-unused-views). |
| `view_ttl` | `(&self, name: &str) -> Result<Option<ViewTtl>>` | The `ttl` of `name` and how long it has been `idle`, or `None` if it never expires. Asking is not a use. |
| `get_view` | `(&self, name: &str) -> Option<Arc<MaterializedView>>` | Look up a registered view by name. |
| `list_views` | `(&self) -> Vec<String>` | Sorted list of registered view names. |
| `drop_view` | `(&self, name: &str) -> Result<bool>` | Durably removes `name` and deletes its checkpoint (stopping any `Async` worker outside locks); fails with `Error::SqlExec` if dependent views exist or a CDC slot names the view. |
| `view_applied_commit_ts` | `(&self, name: &str) -> Result<u64>` | Highest `commit_ts` applied to `name`. |
| `checkpoint_view` | `(&self, name: &str) -> Result<u64>` | Save `name` and the `Sync` views that read from it. Returns the commit its checkpoint covers. Never resets the WAL. Fails with the worker's error if an `Async` view has stopped. |
| `view_checkpoint_commit_ts` | `(&self, name: &str) -> Result<Option<u64>>` | Commit that the durable checkpoint of `name` covers, or `None` before the first one. |
| `wait_for_view_commit_ts` | `(&self, name: &str, target_ts: u64, timeout: Option<Duration>) -> Result<bool>` | Block until `name` catches up to `target_ts` (or propagate async worker failure). |
| `open_view_cdc_reader` | `(&self, name: &str) -> Result<CdcReader>` | Stream the `CdcEntry::ViewZSetDelta` changes of `name` after the reader's `position()`, until the process ends. For a subscription that survives it, use `create_view_cdc_slot_with_snapshot`. |
| `open_view_cdc_reader_with_snapshot` | `(&self, name: &str) -> Result<(CdcReader, SpineSnapshot)>` | Atomically capture `name`'s current `SpineSnapshot` and subscribe a `CdcReader` at the exact same published commit boundary. |

### `MaterializedView` handle API ([view.rs](../src/dbsp/view.rs))

- **Metadata:** `name()`, `view_id()`, `registration_id()`, `refresh_mode()`, `sql_definition()`, `storage() -> ViewStorage`, `has_contents()`, `output_columns()`, `output_schema()`, `source_table_ids()`, `source_view_ids()`, `commit_mode()`, `explain_dbsp()`.
- **Lock-free reads & telemetry:** `snapshot_output() -> Result<SpineSnapshot>` (fails only for an in-memory view that was evicted or has no contents), `materialize_rows() -> Result<Vec<Vec<Value>>>`, `last_delta() -> Option<SpineSnapshot>`, `steps() -> u64`, `applied_commit_ts() -> u64`, `last_error() -> Option<String>`, `spine_stats() -> ViewSpineStats`, `wait_for_commit_ts(target_ts, timeout)`, `set_cdc_buffer_limits(max_batches, max_bytes)`.

Important lifecycle notes verified in [db.rs](../src/db/mod.rs) and [view.rs](../src/dbsp/view.rs):

- **Durable across restarts:** `Database::open` restores every view except [in-memory ones](SQL.md#in-memory-views) from its checkpoint and the CDC log. See [Keep views across restarts](DBSP_ZSETS.md#keep-views-across-restarts). `registration_id()` is new in every session, `view_id()` stays. A `SpineSnapshot` or `Arc<MaterializedView>` that outlives the `Database` keeps the directory locked, because it may still read the files. Drop it before opening the same directory again.
- **Table & view drop protection:** `Database::drop_table` fails with `Error::SqlExec` while any registered view references that table, and `Database::drop_view` fails with `Error::SqlExec` while another view depends on it or a CDC slot names it.
- **Unique view names:** `create_materialized_view` rejects names that collide with an existing table or materialized view.
- **Standalone DBSP operators:** You can also drive `ZSet<K>`, `IndexedZSet<K, V>`, `ArrowZSetBatch` (including `ArrowZSetBatch::from_unweighted`), `Delay`, `Integrate`, `Differentiate`, `IncrementalFilter`, `IncrementalMap`, `IncrementalDistinct`, `IncrementalGroupBy`, `IncrementalJoin`, and `ColumnarSpine` directly outside `Database`. See [DBSP_ZSETS.md](DBSP_ZSETS.md).

### Live `MaterializedView` example

```rust
use fdb::{ColumnDef, DataType, Database, DbConfig, Value, ViewRefreshMode};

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

    let view = db.create_materialized_view(
        "active_dept_stats",
        "SELECT dept, COUNT(*), SUM(amount), MAX(amount) FROM sales WHERE active = true GROUP BY dept",
        ViewRefreshMode::Sync,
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

    assert_eq!(
        view.materialize_rows()?,
        vec![vec![
            Value::VarChar("eng".into()),
            Value::Int64(2),
            Value::Int64(350),
            Value::Int64(250),
        ]]
    );

    // Deleting a row retracts its contribution incrementally on commit.
    let mut t2 = db.begin_txn();
    t2.delete(sales, r1)?;
    t2.commit()?;

    assert_eq!(
        view.materialize_rows()?,
        vec![vec![
            Value::VarChar("eng".into()),
            Value::Int64(1),
            Value::Int64(250),
            Value::Int64(250),
        ]]
    );
    assert_eq!(view.steps(), 2);
    Ok(())
}
```

## Views without a database ([local.rs](../crates/fdb-query/src/local.rs))

An app can keep the result of a query over its own rows up to date, for example a search in what it shows. It only
needs the crate `fdb-query`: no database, no files and no threads. The SQL, the circuits and so the rows are those of
a materialized view.

| Type | Purpose |
| --- | --- |
| `LocalTable` | Name and columns of a table. `batch` makes a `RecordBatch` of rows |
| `LocalQuery::new(tables, types, sql, udfs)` | Checks SQL without rows. Wrong columns and types are found here. `types` are those of `$1`, `$2` and so on, and `udfs` supplies an optional [`UdfProvider`]. `columns` has the columns of the result, `inputs` the tables that it reads |
| `LocalLimits` | `memory_bytes`, from 1 MiB to 4 GiB, and a flag to cancel |
| `LocalView::create(query, values, limits, rows)` | Reads the present rows. A new value of a parameter needs a new view |
| `LocalView::apply(changes)` | Applies rows with weights, `1` for added and `-1` for removed, and returns the changes of the result |
| `LocalView::rows` | All rows of the result at this moment |

```rust
let query = LocalQuery::new(
    std::slice::from_ref(&tasks),
    &[DataType::VarChar],
    "SELECT id, title FROM tasks WHERE title ILIKE '%' || $1 || '%'",
    None,
)?;
let limits = LocalLimits::memory(16 << 20);
let search = [Value::VarChar("fdb".into())];
let mut found = LocalView::create(&query, &search, limits, |_table, add| add(first_rows.clone()))?;
let changes = found.apply(&[("tasks", delta)])?;
```

[The example](../crates/fdb-query/examples/local_view.rs) has the rest of it and runs with
`cargo run -p fdb-query --example local_view`.

- **After an error, the view is as it was before.** It lacks the change that failed, so apply it again or create the view
  again. The [errors](ERRORS.md#views-without-a-database) are those of `fdb`.
- **Creating needs about three times the memory** of the rows that the view reads. Choose the limit for that.
- **Changes from the CDC log of `fdb` have the right form.** The `delta` of a `CdcEntry::ZSetDelta` can be passed to
  `apply` as it is.
- **It works in a sandbox** that allows neither to open files nor to start threads.
- **How long it takes:** see the [measurements](../plans/crates_results.md#14-q10--release-checks), or run
  `cargo run --release -p fdb-query --example local_view_bench` on your computer.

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
| `PreparedStatement` | Yes | Yes | Share a reference or a clone across sessions belonging to the same `Database` handle. Clones share the plan. |
| `SqlBatchStream<'a>` | Yes | **No** | Move to another thread if needed, but iterate from one thread at a time (`!Sync` because it wraps `PipelineBatchIter`, whose `StageStepperState` holds `Option<Box<dyn Any + Send>>` operator state). |
| `PipelineBatchIter` | Yes | **No** | Single-consumer pull iterator (`!Sync` for the same `Box<dyn Any + Send>` reason). |
| `CancelToken` | Yes | Yes | `Clone` and hand to a watchdog/timeout thread to call `cancel()` concurrently. |
| `ReadOnlyGuard` | Yes | Yes | RAII wrapper around `OwnedTransaction`; safe to move across threads. |
| `CdcLog` | Yes | Yes | Internally synchronized; shared via `Arc<CdcLog>` inside `Database` and `CdcReader`. |
| `CdcReader` | Yes | Yes | Single-consumer cursor (`next_batch*` require `&mut self`); safe to move to a dedicated tailer thread. |
| `MaterializedView`, `SpineSnapshot` | Yes | Yes | Lock-free `snapshot_output()` / `materialize_rows()` reads acquire only an immutable snapshot clone; share `Arc<MaterializedView>` freely across reader threads and concurrent commits. |
| `ZSet`, `IndexedZSet`, `ArrowZSetBatch` | Yes | Yes | Value types (when `K`/`V` are `Send`/`Sync`). |
| `LocalView`, `LocalQuery`, `LocalChanges` | Yes | Not promised | A view can be created on one thread and used on another. |
| `MemoryManager`, `SpillManager`, `MemoryReservation`, `Pipeline`, `ExecContext<'a>` | Yes | Yes | Designed for shared parallel pipeline execution. |
| `Error`, `DbConfig`, `DatabaseStats` | Yes | Yes | Standard error and telemetry value types. |

## Drop semantics and resource lifetimes

Understanding what happens on `Drop` avoids leaked snapshots, unexpected WAL traffic, and
unnecessary recovery work:

| Type | What `Drop` does | Recommended practice |
| --- | --- | --- |
| `Database` ([db.rs](../src/db/mod.rs)) | Calls `self.cdc.close()` (waking blocked `CdcReader::next_batch_blocking` calls), stops and joins the statistics thread, then the `HintSweeper` background thread (declared as the first field so it exits before storage handles close), then releases `fdb.lock`. **Does NOT run `checkpoint()` or flush dirty buffer pool pages.** | Call `db.checkpoint()?` before shutting down if you want dirty pages flushed to `data.pax` and `wal.log` truncated; otherwise the next `Database::open` recovers committed transactions from `wal.log`. |
| `Transaction<'db>` ([db.rs](../src/db/mod.rs)) | If not already committed or aborted, runs `abort_internal` (writes `WalRecord::TxnAbort` and undoes writes), discarding any rollback error. | Call `commit()` or `abort()` explicitly when you need to observe errors. Prefer `OwnedTransaction::finish_readonly()` over dropping a read-only `Transaction<'db>` to avoid writing a `TxnAbort` WAL frame. |
| `OwnedTransaction` ([db.rs](../src/db/mod.rs)) | Same as `Transaction<'db>`: if unfinished, runs `abort_internal` (logs `TxnAbort` and undoes writes) and discards any error. | Call `finish_readonly()?` for read-only snapshots, `commit()?` for writes, or `abort()?` to observe rollback errors. |
| `ReadOnlyGuard` ([executor.rs](../src/sql/executor.rs)) | Releases its `OwnedTransaction` via `finish_readonly()` (discarding any error). | Call `guard.finish()?` on normal exit paths to propagate errors; rely on `Drop` for unwind/early-return cleanup. |
| `SqlSession` ([sql/mod.rs](../src/sql/mod.rs)) | Drops `active_txn: Option<OwnedTransaction>`, rolling back any uncommitted explicit `BEGIN` transaction. | Issue explicit `COMMIT` or `ROLLBACK` before dropping a session in a transaction. |
| `SqlBatchStream<'a>` ([executor.rs](../src/sql/executor.rs)) | Drops its `StreamInner` (releasing PAX cursors and buffers) **before** dropping `StreamTxn`, which drops any owned `ReadOnlyGuard` and unpins the autocommit snapshot. | Drain, `cancel()`, or drop streams promptly so GC and DDL are not blocked. |
| `PaxRangeCursor<'a>` ([exec/cursor.rs](../src/exec/cursor.rs)) | Drops buffered leaf `Buffer` handles and releases any internal historical read guard. | Drop promptly when stopping a scan early. |
| `CdcReader` ([cdc/reader.rs](../src/cdc/reader.rs)) | Closes its open segment file handle. Does **not** acknowledge or drop any CDC slot. | For durable delivery use `CdcSlotReader::ack` after destination commit. |
| `MemoryReservation` ([memory.rs](../crates/fdb-query/src/exec/spill/memory.rs)) | Atomically returns all reserved bytes to `MemoryManager` and the query's `QueryMemoryAccount`. | Let RAII release memory automatically on scope exit or error. |

## Error handling and retry patterns

`fdb::Result<T>` is `std::result::Result<T, fdb::Error>` ([error.rs](../crates/fdb-query/src/error.rs)). Every error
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
| `CdcConsumerRaced { txn }` | Marked abort-only; **not** committed | Occurs when a CDC slot, materialized view, or explicit `CdcConfig` update enabled one of the tables this transaction already mutated while unwatched. Abort and retry; the retry latches the updated recording policy. |
| `TxnNeedsAbort(txn_id)` | Marked abort-only after an unrecoverable write error or delta cap breach | Call `abort()` (or `ROLLBACK` in an explicit `SqlSession` transaction). Every subsequent operation except `abort` / `ROLLBACK` returns `TxnNeedsAbort`. |
| `CommittedWithDegradedCdc { txn_id, commit_ts, source }` | **Committed and durable** at `commit_ts` | **Do not retry** — replaying could apply the write twice. Record `commit_ts`, alert operators, and reopen the database to re-project the WAL logical tail into `<dir>/cdc/`. |
| `CommitOutcomeUnknown { txn_id, commit_error, abort_error }` | Unknown (WAL could not confirm commit or abort) | Drop all handles to `Database`, reopen to run WAL recovery, and check application state (for example, an application-generated idempotency key) before deciding whether to retry. |
| `IngestConflict { read_ts, total, rows }` | Active, nothing was written | The rows changed since you read them. Read the current state up to at least `read_ts`, redo the change and apply it again. |
| `IngestRejected { relation, reason }` | Active, nothing was written | Fix the delta. It can never apply as it is. |
| `IngestTargetInvalid(reason)` | Active, or abort-only if a column was added during the writes | Call `Database::ingest_target` again and build the delta for the current columns. |
| `IngestSequence { expected, got }` | N/A, nothing was written | A batch is missing. Continue with batch `expected`. |
| `IngestFrameCorrupt(reason)` | N/A, nothing was written | Discard the frame and the incomplete commit it belongs to. Request them again with a new `FrameDecoder`. |
| `IngestStreamFenced(name)` | N/A, nothing was written | Another handle owns the stream, or it was dropped. Stop, or open the stream again if this instance should take over. |
| `ReplicatedTableReadOnly { table, subscription }` | Active, nothing was written | Write at the source, or end the subscription with `OnDrop::Keep`. |
| `SubscriptionNotReady(name)` | Active | Wait until `create_subscription` or `attach_subscription` returns, then begin a new transaction. |
| `SubscriptionInvalid(reason)` | N/A | The subscription cannot be created or continued like this. Fix what the reason names. |
| `RecoveryRequired(RecoveryCause::SyncFailed { file, message })` | No (a sync just failed, see [Transactions](TRANSACTIONS.md#after-a-failed-sync)) | Reading still works; `db.needs_recovery()` is `true`. Check storage, drop all handles to `Database`, and reopen for recovery. |
| `RecoveryRequired(RecoveryCause::PriorSyncFailure)` | No (an earlier sync failed) | Reading still works; `db.needs_recovery()` is `true`. Drop all handles to `Database` and reopen for recovery, then retry. |
| `RecoveryRequired(RecoveryCause::Table(table_id))` | N/A (table/catalog left in incomplete drop or structural failure, or an ingest stream whose last commit has an unknown outcome) | `db.needs_recovery()` is `true`. Drop all handles to `Database` and reopen for recovery. |
| `CdcSlotExpired { slot, requested_ts, min_available_ts }` | N/A | Consumer fell behind `cdc.max_retention_bytes` (or used an unpinned ad-hoc reader). Re-bootstrap via `create_cdc_slot_with_snapshot`. |
| `ScanCursorFailed` | Active | Discard the failed `PaxRangeCursor` and open a new cursor if appropriate. |
| `Cancelled` | Active, unless the statement had already changed rows (then only `ROLLBACK` is left) or was `COMMIT` (then rolled back) | [Set a new token](#cancel-a-statement) and go on. |
| `DatabaseFull { used, limit }` | Abort-only if during a write, otherwise active | [Make room](OPERATIONS.md#a-full-database), then try again. |
| `MemoryLimitExceeded { requested, limit, scope }` / `BufferPoolFull` | Active (or abort-only if during a write) | Inspect `scope` (`MemoryLimitScope`): `Global` and `GlobalViewPool` indicate transient shared pressure (retry or raise global budget); `Statement`, `View`, and `UserViewPool` indicate a local cap. Reduce concurrency or increase the matching budget / `buffer_pool_pages`. |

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

## Event-time maintenance

`Database::advance_view_event_time(&self, name: &str, micros: i64) -> Result<()>` opts all writers on the certified input columns into a monotone lower bound on net changes. Read [the operational contract](OPERATIONS.md#event-time-floors) first. `Database::view_event_time(&self, name: &str) -> Result<Option<ViewEventTime>>` returns the cut, bindings, applied reclamation floor and physical trace counts and bytes. A view with no floor returns `None`.
