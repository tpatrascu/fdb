# Configuration Reference

This guide documents every configuration structure accepted by `Database::open` and related subsystems in `fdb`: field types, defaults, validation and silent clamping rules, persistence vs. per-open scope, and workload tuning guidance.

For error handling when validation fails, see the [error reference](ERRORS.md). For runtime telemetry and maintenance commands, see the [operations guide](OPERATIONS.md). For on-disk header layouts, see the [storage format reference](STORAGE_FORMAT.md).

---

## Configuration Hierarchy and Open-Time Lifecycle

Embedded callers pass a [`DbConfig`](../src/db/mod.rs) to `Database::open(dir, config)`. `DbConfig` embeds five per-open subsystem structs:

- [`GroupCommitConfig`](../src/wal/manager.rs) (`DbConfig::group_commit`) — WAL sync coalescing and write-only auto-spill thresholds.
- [`HintSweeperConfig`](../src/mvcc/hint_sweeper.rs) (`DbConfig::hint_sweeper`) — quiet-read and background MVCC visibility hint stamping.
- [`ExecutionConfig`](../crates/fdb-query/src/exec/mod.rs) (`DbConfig::exec`) — execution RAM budget, spill policy, parallel workers, batch sizing, and scan chunking.
- [`IngestConfig`](../src/ingest/mod.rs) (`DbConfig::ingest`) — size limit for Z-set deltas applied to tables.
- [`UdfConfig`](../src/udf/mod.rs) (`DbConfig::udf`) — per-open opt-in, worker count, bounded polling, memory, timeout, and custom launcher for compiled native scalar functions (disabled by default).

Logical CDC settings ([`CdcConfig`](../src/cdc/mod.rs)) are **not** part of `DbConfig` — `CdcConfig` is an internal database catalog object persisted in WAL-backed `CatalogData` (`PageId(1)`) and configured live via `Database::set_cdc_config` / `update_cdc_config` / `set_table_cdc_retention` / `set_view_cdc_retention` or SQL (`ALTER DATABASE SET CDC`, `ALTER TABLE ... ENABLE/DISABLE CDC`, `ALTER TABLE/MATERIALIZED VIEW ... SET CDC RETENTION`).

Two additional lower-level config structs exist for direct API and contributor use: [`PaxScanConfig`](../crates/fdb-query/src/exec/mod.rs) (derived from `ExecutionConfig` or passed to direct PAX cursors) and [`OptimizeConfig`](../crates/fdb-query/src/sql/opt/mod.rs) (passed to `sql::opt::optimize_with_config`).

### Validation, Persistence Override, and Clamping Order

When `Database::open` executes in [`db.rs`](../src/db/mod.rs), settings are validated, overridden from disk (if reopening), and clamped by individual subsystems in a strict order:

```mermaid
flowchart TD
    START["Database::open(dir, config)"] --> V1["validate_page_size(config.page_size)\nError::InvalidConfig if not power of 2 in 8192..=65536"]
    V1 --> V2["config.exec.validate()\nError::InvalidConfig on zero/out-of-range fields"]
    V2 --> LOCK["Acquire exclusive fdb.lock\n(retries WouldBlock up to 50 x 10 ms)"]
    LOCK --> EXEC["MemoryManager::from_config(&config.exec)\nSpillManager::open_for_database(&dir, spill_dir, max_spill_bytes)"]
    EXEC --> EXIST{"Existing non-empty\ndata.pax?"}
    EXIST -- "Yes (reopen)" --> OVERRIDE["config.page_size = stored_page_size(data.pax, wal.log)\nReplaces caller's valid page_size"]
    EXIST -- "No (create)" --> KEEP["Keep caller's config.page_size\nWrite MetaPage and CatalogPage (with CdcConfig::default())"]
    OVERRIDE --> SUBSYS
    KEEP --> SUBSYS
    SUBSYS["Open subsystems:\n- CdcLog::open_sanitized -> apply persisted CatalogData::cdc_config\n- WalManager (clamps max_batch_size >= 1, auto_flush_bytes >= 4096)\n- BufferPool::new (clamps capacity >= 16)\n- HintSweeper::start (clamps interval >= 1, queue >= 16, batch in 1..=min(cap, 4096))"]
    SUBSYS --> READY["Return Database handle"]
```

> [!IMPORTANT]
> **Unclamped vs. effective values:** `Database::config()` returns the `DbConfig` stored on `Database`. On reopen, `db.config().page_size` reflects the persisted on-disk page size, but fields clamped inside subsystems (`buffer_pool_pages`, `group_commit.max_batch_size`, `group_commit.auto_flush_bytes`, and `hint_sweeper.*`) keep the caller's original values in `db.config()`. Read effective runtime values from subsystem accessors instead:
> - Effective buffer pool frames: `db.stats().buffer_pool.capacity_pages` ([`buffer_pool.rs`](../src/storage/buffer_pool.rs))
> - Effective execution memory cap and spill trigger: `db.memory_manager().limit_bytes()` and `db.memory_manager().spill_trigger_bytes()` ([`memory.rs`](../crates/fdb-query/src/exec/spill/memory.rs))
> - Effective spill directory path: `db.spill_manager().dir()` ([`manager.rs`](../crates/fdb-query/src/exec/spill/manager.rs))

---

## Top-Level `DbConfig` ([`db.rs`](../src/db/mod.rs))

Re-exported at the crate root as `fdb::DbConfig` ([`lib.rs`](../src/lib.rs)).

| Field | Type | Default | Valid Range & Validation / Clamping | Scope (Persisted vs. Per-Open) |
| --- | --- | --- | --- | --- |
| `page_size` | `usize` | `32768` (`DEFAULT_PAGE_SIZE`, 32 KiB) | Power of 2 in `8192..=65536` (`8192`, `16384`, `32768`, `65536`). Checked by `validate_page_size` ([`page/mod.rs`](../src/page/mod.rs)) **before** checking existing files; invalid values return `Error::InvalidConfig("page_size must be a power of 2 between 8192 and 65536, got <n>")`. | **Persisted on disk** in `MetaPageData::page_size` (`data.pax` page 0) at creation. On reopen, any valid caller-supplied `page_size` is overwritten by `stored_page_size` (falling back to a checkpoint `MetaPage` in `wal.log` if page 0 is unreadable). |
| `buffer_pool_pages` | `usize` | `512` (~16 MiB at 32 KiB pages) | No validation error. Silently clamped to `capacity_pages.max(16)` in `BufferPool::new` ([`buffer_pool.rs`](../src/storage/buffer_pool.rs)). | **Per-open** (in-memory only). |
| `avg_varlen_budget` | `u32` | `32` (`DEFAULT_AVG_VARLEN_BUDGET` in [`pax_leaf.rs`](../src/page/pax_leaf.rs)) | No validation error. Any `u32` is accepted. If too large for `PaxLayout::compute` to fit a page, layout falls back to `MIN_SLOT_CAPACITY` (4 slots) plus 128 bytes of heap reserve; only schemas too wide even for 4 slots fail with `Error::InvalidSchema`. | **Persisted per table** in `TableCatalogEntry::avg_varlen_budget` ([`meta.rs`](../src/page/meta.rs)) when a table is created. Existing tables retain their recorded budget across reopens; newly created tables use the current handle's `DbConfig::avg_varlen_budget`. |
| `sync_on_commit` | `bool` | `true` | Any `bool`. | **Per-open**. |
| `hint_sweeper` | `HintSweeperConfig` | `HintSweeperConfig::default()` | See [`HintSweeperConfig`](#hintsweeperconfig-mvcc-hint-bit-sweeping). | **Per-open**. |
| `group_commit` | `GroupCommitConfig` | `GroupCommitConfig::default()` | See [`GroupCommitConfig`](#groupcommitconfig-wal-sync-batching). | **Per-open**. |
| `exec` | `ExecutionConfig` | `ExecutionConfig::default()` | Validated via `ExecutionConfig::validate()`. See [`ExecutionConfig`](#executionconfig-vectorized-execution-and-spilling). | **Per-open**. |
| `ingest` | `IngestConfig` | `IngestConfig::default()` | `max_rows_per_txn` (default `8_388_608`, `0` = unlimited) limits one [`OwnedTransaction::apply_zset`](RUST_API.md#applying-z-set-deltas-ingestmodrs) call, counted as the sum of absolute weights after folding. A larger delta fails with `Error::IngestRejected` before any write. No validation error. | **Per-open**. |
| `max_database_bytes` | `Option<u64>` | `None` (unlimited) | At least 512 pages (4 MiB with 8 KiB pages, 16 MiB with 32 KiB pages). Otherwise `Error::InvalidConfig`. Limits all files of the database together, also the temporary ones. A write that does not fit fails with `Error::DatabaseFull`. See [A full database](OPERATIONS.md#a-full-database). | **Per-open**. |
| `always_buffer_logical_deltas` | `bool` | `false` | Any `bool`. When `true`, every write transaction buffers logical deltas in memory (as if `Database::set_delta_buffering(CdcRecordingScope::AllTables)` were called at open), eliminating `Error::CdcConsumerRaced` when views or CDC slots attach concurrently while writing zero WAL `LogicalDeltaChunk` or `.clog` frames for unwatched tables. | **Per-open**. |
| `udf` | `UdfConfig` | `UdfConfig::default()` (`enabled: false`) | Validated via `UdfConfig::validate()` without touching the filesystem or starting workers. See [`UdfConfig`](#udfconfig-native-scalar-functions). | **Per-open** (never persisted on disk). |

### Tuning Notes for `DbConfig`

- **`page_size`**: Must be chosen at database creation; there is no in-place page-size conversion. Smaller pages (`8192` or `16384`) reduce copy-on-write clone amplification during concurrent Arrow scans and pack more frames into a fixed RAM cache. Larger pages (`32768` or `65536`) increase rows per PAX leaf, raise maximum catalog size (`page_size - 36` bytes in `CatalogData::write_to` in [`meta.rs`](../src/page/meta.rs)), raise maximum secondary index key length, and reduce B+ tree depth. See [`ARCHITECTURE.md`](ARCHITECTURE.md) for benchmark comparisons.
- **`buffer_pool_pages`**: Total frame memory is approximately `buffer_pool_pages * page_size` (allocated upfront as 64-byte aligned Arrow `PageBuf` frames in `BufferPool::new`). The bulk-scan reuse ring (`FetchHint::BulkScan`) reserves `(cap / 8).max(2)` frames so full table scans do not evict hot OLTP pages. Size this to hold active internal B+ tree pages plus the hot leaf working set; if all frames are pinned simultaneously, fetches fail with `Error::BufferPoolFull`.
- **`avg_varlen_budget`**: `VarChar` and `VarBytes` values up to 12 bytes (`INLINE_MAX_LEN`) live inline inside the 16-byte Arrow `ByteView` slot and use zero local heap. Values longer than 12 bytes (up to the per-page overflow threshold) live in the leaf's local heap. `PaxLayout::compute` ([`pax_leaf.rs`](../src/page/pax_leaf.rs)) reserves `varlen_col_count * avg_varlen_budget` bytes per slot (with a floor of `overflow_threshold(page_size) + 64`). Set this higher (e.g., `64`–`256`) for tables with long strings/blobs to avoid early heap exhaustion and extra leaf compactions; set it lower (e.g., `0`–`16`) if variable-length columns are mostly short (<= 12 bytes) or `NULL` to maximize slots per leaf.
- **`sync_on_commit`**: When `true`, `TxnState::commit` calls `WalManager::flush_up_to`, which executes `fdatasync` (via group commit when enabled) before Stage 3 publishes the transaction. When `false`, commits only flush WAL bytes to the OS page cache (`flush_write_only`), sacrificing power-loss durability for lower single-thread commit latency. The commits of a [subscription](RUST_API.md#following-the-source-ingestfollowrs) are always written like this, because its source sends lost ones again. Note that **WAL-before-data** page eviction (`WalManager::sync_up_to`), `Database::checkpoint()`, DDL catalog syncs, and failed-commit `TxnAbort` cancellations always call durable `fdatasync` regardless of `sync_on_commit`.

---

## `GroupCommitConfig` (WAL Sync Batching)

Defined in [`wal/manager.rs`](../src/wal/manager.rs) and re-exported as `fdb::GroupCommitConfig` ([`lib.rs`](../src/lib.rs)). Controls WAL durability batching when `DbConfig::sync_on_commit` is `true` (and buffer write-only auto-flushing during large appends).

| Field | Type | Default | Valid Range & Validation / Clamping | Scope |
| --- | --- | --- | --- | --- |
| `enabled` | `bool` | `true` | Any `bool`. No validation error. | Per-open |
| `max_delay_us` | `u64` | `0` | Any `u64` (microseconds). `0` disables artificial lingering. No validation error. | Per-open |
| `max_batch_size` | `usize` | `64` | Clamped to `max_batch_size.max(1)` in `WalManager::sync_up_to_impl`. No validation error. | Per-open |
| `auto_flush_bytes` | `usize` | `1_048_576` (1 MiB) | Clamped to `auto_flush_bytes.max(4096)` in `WalManager` append paths. No validation error. | Per-open |

### Behavioral Details and Tuning

- **`enabled`**:
  - When `true` (default), `Database::execute_commit_stages` ([`db.rs`](../src/db/mod.rs)) releases `commit_assign_lock` immediately after buffering `LogicalDeltaChunk` + `TxnCommit` records (Stage 1), allowing concurrent committers to share a single `fdatasync` epoch in `WalManager::sync_up_to_impl` (Stage 2).
  - When `false`, `serialize_sync = true` holds `commit_assign_lock` across Stage 2, bypasses `WalManager`'s leader/follower epoch coordinator, and takes the serialized view fallback path when materialized views are updated. Primarily useful for A/B latency benchmarking or strict deterministic commit serialization.
- **`max_delay_us` and `max_batch_size`**:
  - With `max_delay_us = 0`, single-threaded commits incur zero intentional delay; concurrent commits still piggyback on any in-flight `fdatasync` epoch naturally.
  - With `max_delay_us > 0`, an elected epoch leader enters a linger loop **only if** `waiting_syncers < max_batch_size` **and** either another waiter is already queued (`waiting_syncers > 1`) or a newer append has already advanced `current_lsn()` past the leader's target LSN. A truly isolated single-threaded writer therefore still skips lingering. The leader exits early as soon as `waiting_syncers >= max_batch_size`.
  - Under high-concurrency small OLTP writes on NVMe/SSD, trying `max_delay_us = 100..=1000` with `max_batch_size = 32..=128` can dramatically increase `WalStats::synced_commits / WalStats::sync_epochs` at the cost of bounded tail latency.
- **`auto_flush_bytes`**:
  - When the in-memory WAL append buffer (`AppendState::pending`) has reached `auto_flush_bytes.max(4096)`, whoever adds the next record first writes it out (`write_all` to the OS page cache without `fdatasync`). If that fails, the record is not added, so an error always means that it is not in the log. On the commit path (`execute_commit_stages`), this write happens *after* `commit_assign_lock` is dropped so Stage 1 stays in the nanosecond range. Raising it (e.g., 4–16 MiB) reduces `write(2)` syscalls during large bulk writes at the expense of higher transient RAM per WAL buffer; lowering it bounds pending WAL memory.

---

## `HintSweeperConfig` (MVCC Hint-Bit Sweeping)

Defined in [`mvcc/hint_sweeper.rs`](../src/mvcc/hint_sweeper.rs) and re-exported as `fdb::HintSweeperConfig` ([`lib.rs`](../src/lib.rs)). Controls stamping `xmin_committed_hint` and `max_commit_ts` onto resident delete-free PAX leaf pages so `TxnManager::build_visibility` hits its `O(N/64)` all-visible fast path.

| Field | Type | Default | Valid Range & Validation / Clamping | Scope |
| --- | --- | --- | --- | --- |
| `enabled` | `bool` | `true` | Any `bool`. No validation error. When `true`, spawns a background thread named `"fdb-hint-sweeper"`; thread-spawn failure returns `Error::Io`. | Per-open |
| `quiet_read_stamping` | `bool` | `true` | Any `bool`. No validation error. | Per-open |
| `sweep_interval_ms` | `u64` | `100` | Time between two batches of resident pages while there can be some without hints. An idle database does not sweep. Silently clamped to `sweep_interval_ms.max(1)` in `HintSweeper::start_with_spawner`. No validation error. | Per-open |
| `max_queue_len` | `usize` | `4096` | Silently clamped to `max_queue_len.max(16)` in `HintSweeper::start_with_spawner`. Initial queue allocation is capped at `max_queue_len.min(1024)`. No validation error. | Per-open |
| `batch_pages_per_tick` | `usize` | `32` | Silently clamped to `batch_pages_per_tick.clamp(1, bp.stats().capacity_pages.min(4096))` at startup. No validation error. | Per-open |

### Behavioral Details and Tuning

- **Zero-CoW safety**: Both quiet-read stamping and background sweeping use `BufferPool::with_quiet_leaf_for_hint`, which skips any leaf that is pinned, latched, shared with an Arrow snapshot, or contains active deletes (`active_delete_count() != 0`), and takes `checkpoint_gate.try_read()` so it never blocks checkpoints or DDL.
- **`enabled = false`**: Disables the background `"fdb-hint-sweeper"` thread and makes `enqueue_page` / `enqueue_pages` no-ops (point reads will not enqueue unhinted leaves). Quiet-read stamping on scans (`quiet_read_stamping = true`), `VACUUM`, and explicit `Database::sweep_hints` / `Database::sweep_all_hints` still stamp hints.
- **`quiet_read_stamping`**: When `true`, Arrow scans attempt a non-blocking inline stamp immediately after dropping their `PageBuf` snapshot if `build_visibility` saw unhinted committed slots on a delete-free leaf; if the leaf is busy, it falls back to enqueuing the page for the background sweeper. Point reads never stamp inline—they only enqueue candidates when `enabled = true`.
- **Tuning**: Monitor `DatabaseStats::visibility_fast_path_hits`, `visibility_slow_path_scans`, and `HintSweeperStats` (`bg_pages_hinted`, `quiet_read_pages_hinted`, `skipped_busy_pages`). On write-heavy HTAP workloads where scans frequently miss the visibility fast path, lower `sweep_interval_ms` (e.g., `20`–`50`) and raise `batch_pages_per_tick` (e.g., `64`–`128`). For deterministic unit tests or single-threaded embedded tools that want no extra OS thread, set `enabled: false`.

---

## `ExecutionConfig` (Vectorized Execution and Spilling)

Defined in [`exec/mod.rs`](../crates/fdb-query/src/exec/mod.rs) and re-exported as `fdb::ExecutionConfig` along with its default constants ([`lib.rs`](../src/lib.rs)). Governs the morsel-driven vectorized pipeline scheduler, PAX range scans, bounded-memory reservations, and out-of-core spill files. See [`EXECUTION.md`](EXECUTION.md) for pipeline and spill mechanics.

| Field | Type | Default (Constant) | Exact Validation (`ExecutionConfig::validate`) & Clamping | Scope |
| --- | --- | --- | --- | --- |
| `memory_limit_bytes` | `usize` | `536_870_912` (`DEFAULT_MEMORY_LIMIT_BYTES`, 512 MiB) | Must be `> 0`. Otherwise `Error::InvalidConfig("exec.memory_limit_bytes must be > 0")`. (`MemoryManager::new` also clamps `.max(1)` for direct callers.) | Per-open |
| `spill_trigger_ratio` | `f64` | `0.75` (`DEFAULT_SPILL_TRIGGER_RATIO`) | Must be finite and in `(0.0, 1.0]`. Otherwise `Error::InvalidConfig("exec.spill_trigger_ratio must be finite in (0.0, 1.0], got <v>")`. | Per-open |
| `max_spill_bytes` | `Option<u64>` | `None` (unlimited) | Live bytes across managed spill files. `Some(0)` prevents any growth. | Per-open |
| `spill_dir` | `Option<PathBuf>` | `None` (uses `<db_dir>/tmp_spill`) | Not checked in `validate()`; validated lazily/at open in `SpillManager::open_for_database` ([`manager.rs`](../crates/fdb-query/src/exec/spill/manager.rs)). If the path exists and is not a directory, returns `Error::Io` (`NotADirectory`); if locked by another handle, returns `Error::Io` (`WouldBlock`). | Per-open |
| `worker_threads` | `usize` | `available_parallelism().unwrap_or(1).clamp(1, 256)` | Must be in `1..=256` (`MAX_WORKER_THREADS`). `0` returns `Error::InvalidConfig("exec.worker_threads must be > 0")`; `> 256` returns `Error::InvalidConfig("exec.worker_threads must be <= 256, got <n>")`. | Per-open |
| `target_batch_size` | `usize` | `4096` (`DEFAULT_TARGET_BATCH_SIZE`) | Must be `> 0`. Otherwise `Error::InvalidConfig("exec.target_batch_size must be > 0")`. | Per-open |
| `cursor_chunk_leaves` | `usize` | `64` (`DEFAULT_CURSOR_CHUNK_LEAVES`) | Must be `> 0`. Otherwise `Error::InvalidConfig("exec.cursor_chunk_leaves must be > 0")`. | Per-open |
| `spine_mem_budget_bytes` | `usize` | `33_554_432` (`DEFAULT_SPINE_MEM_BUDGET_BYTES`, 32 MiB) | Must be `> 0`. Otherwise `Error::InvalidConfig("exec.spine_mem_budget_bytes must be > 0")`. In-RAM run budget of each DBSP `ColumnarSpine`; runs past it, or past the global spill trigger, are compacted into `.spine` files. | Per-open |
| `view_checkpoint_delta_bytes` | `u64` | `67_108_864` (64 MiB) | Any value. `0` disables the trigger. Growth of the CDC log after which a background thread checkpoints all materialized views. Smaller values shorten the replay at open and the history the log keeps, and rewrite changed view state more often. See [view checkpoints](DBSP_ZSETS.md#keep-views-across-restarts). | Per-open |
| `in_memory_view_budget_bytes` | `usize` | `268_435_456` (`DEFAULT_IN_MEMORY_VIEW_BUDGET_BYTES`, 256 MiB) | Any value. `0` turns in-memory views off. Hard cap on total live reserved memory across all in-memory views (charged lazily as views allocate state, not upfront by summing limits). It is not part of `memory_limit_bytes`, so plan for both. | Per-open |
| `in_memory_view_user_budget_bytes` | `usize` | `0` | `0`, or from 1 MiB to `u32::MAX` and at most `in_memory_view_budget_bytes`. Otherwise `Error::InvalidConfig`. Cap on total live memory that all in-memory views of one user share (charged lazily against `in_memory_view_budget_bytes`). `0` caps each view individually. See [below](#memory-for-the-views-of-a-user). | Per-open |
| `in_memory_view_default_limit_bytes` | `usize` | `67_108_864` (`DEFAULT_IN_MEMORY_VIEW_LIMIT_BYTES`, 64 MiB) | Must be from 1 MiB to `u32::MAX`. Otherwise `Error::InvalidConfig`. Limit of an in-memory view created without `limit_bytes`. See [sizing](OPERATIONS.md#size-in-memory-views). | Per-open |
| `in_memory_view_default_limit_step_ms` | `u32` | `0` | Computing time in milliseconds that an in-memory `REFRESH SYNC` view created without `limit_step_ms` may use in one commit. `0` means no limit. Other values need Linux or Android, otherwise `Error::Unsupported`. For views that a user creates, it is also the most that `limit_step_ms` can give them. See [time limits](SQL.md#limit-the-time-of-a-view). | Per-open |
| `in_memory_view_user_limit_step_ms` | `u32` | `0` | Computing time in milliseconds that all in-memory `REFRESH SYNC` views of one user together may use in one commit. `0` means no limit. Other values need Linux or Android, otherwise `Error::Unsupported`. See [below](#time-for-the-views-of-a-user). | Per-open |
| `user_views_in_memory_only` | `bool` | `false` | If set, a user can create materialized views only `IN MEMORY`. Another one fails with `Error::AccessDenied`. Views that exist stay, and the host is not affected. | Per-open |

### Behavioral Details and Tuning

- **`memory_limit_bytes` and `spill_trigger_ratio`**:
  - Shared **database-wide** across all concurrent queries through a single `MemoryManager` ([`memory.rs`](../crates/fdb-query/src/exec/spill/memory.rs)).
  - `spill_trigger_bytes = ((memory_limit_bytes as f64) * ratio).floor().clamp(1.0, memory_limit_bytes as f64) as usize`.
  - Global reservation pressure starts when tracked bytes exceed `spill_trigger_bytes`. Operators can also spill when the remaining capacity under `memory_limit_bytes` cannot accommodate their working set. If a reservation cannot fit even after spilling, execution fails with `Error::MemoryLimitExceeded { requested, limit, scope }`.
  - Deeply nested statements continue on temporary stack segments, which count against `memory_limit_bytes` while they are mapped, beyond a free 4 MiB per thread. In release builds one statement maps at most about 33 MiB for parsing and binding. Ordinary statements map none on threads with the usual 2 MiB stack.
  - Several spill structures are sized from `memory_limit_bytes`. None of them is a separate knob:
    - Each run writer keeps its sparse block index resident up to `memory_limit_bytes / 64` (clamped to 4 KiB–1 MiB) and pages it to a temporary `x_<seq>.idx` file beyond that. The same size threshold pages the location directory, which then caches 32 records. If other work holds the memory needed for the move, the index stays resident and charged, and the writer tries again at the next block. Its in-memory seek anchors are capped at `memory_limit_bytes / 256` (clamped to 2–16 KiB).
    - Sequential spills (spools, window partitions, stage queue overflow, nested-loop join builds) write blocks of `memory_limit_bytes / 32` (clamped to 1–64 KiB, or one row when a row is wider). They protect that much write scratch, plus per-column and fixed charges, before retaining data.
    - Sorts, top-k and window functions protect enough flush scratch per sink to write the largest batch they have seen, even if nothing else is free: `3 × widest row + 8 × widest sort key`, plus schema and per-column overhead, for one row, and `5 × √((batch bytes + 36 × rows) × (1000 + 4 × widest sort key))` for the rest. If that is more than `memory_limit_bytes / 8`, or if it is not free, they protect less, but at least enough for one row. Such a sort can then fail with `Error::MemoryLimitExceeded` while others hold the memory.
    - DISTINCT workers protect a progress credit of `memory_limit_bytes / 64` (2–16 KiB). Aggregate DISTINCT raises it to `4 × widest row + 1 KiB`. SELECT DISTINCT and EXCEPT use `7 × widest row` plus gather metadata and 2 KiB.
    - Grace hash join reserves a radix write before retaining build rows or routing probe rows. Merge fan-in uses a workspace admitted for loaded heads, the largest refill, output gather, and the writer for intermediate passes.
    - DBSP transition and wide-weight conversion reserves space for the builder alongside its input. Wide conversion targets at most `memory_limit_bytes / 8` or the configured batch byte target, with a separately sized singleton.
    - Protected bytes count toward `used_bytes` like any other reservation. A query that cannot fund them before retaining data fails with `Error::MemoryLimitExceeded`, reporting the hard limit.
  - Workers in one query can request that siblings spill their local state after a mandatory admission is refused. The request ends when a sibling releases bytes or the workers acknowledge that nothing more can be freed. Cancellation wakes waiting workers. The synchronous query path uses no timed memory retry.
  - `MemoryManager::admission_trace()` returns the last 256 admission events (refusals with their cause, workspace loans, optional refusals and relief fallbacks), tagged with operator, phase, worker and partition. Read it after a `MemoryLimitExceeded` to see which allocation was refused and why.
  - **Remember total process RAM** also includes the buffer pool (`buffer_pool_pages * page_size`), WAL buffers, in-memory DBSP views, and uncommitted transaction delta buffers (`cdc.max_txn_delta_bytes`). Size `memory_limit_bytes` for the OLAP operator headroom, not 100% of host RAM.
- **`max_spill_bytes`** limits live reservations shared by all sessions of one open database. The manager admits each run header, block and final index, Bloom filter and footer, temporary index spool growth and new temporary PAX page before writing. A refusal returns `Error::SpillLimitExceeded`. Read `db.spill_manager().active_spill_bytes()` for current usage. Reusing an allocated page costs no additional bytes. The last file handle releases its entire charge, so total bytes written over time may exceed this limit. Durable database files and view checkpoints are outside this budget. An async view refused spill space while other holders use the budget rewinds its step and waits for them to release it. It fails only when nobody else holds spill, or when its step cannot fit beside its own runs.
- **Temporary table memory** comes from `memory_limit_bytes`. A session with temporary tables reserves one eighth of that budget in whole frames, clamped to 4–64 pages. It releases the reservation and backing file after the last table is gone and the transaction finishes, or when the session ends.
- **`spill_dir`**:
  - When `None`, temporary spill runs (`q_<query_id>_<seq>.run`) live directly under `<db_dir>/tmp_spill`.
  - When `Some(root)`, `SpillManager::open_for_database` canonicalizes `db_dir` and creates a database-private child directory `<root>/fdb-spill-<fnv1a_64_hex>` with `0o700` permissions on Unix and an advisory lock file `.fdb-spill.lock`. This lets multiple databases safely share a fast scratch mount (such as a local NVMe SSD or `/var/tmp`) without colliding.
  - The directory is created lazily on the first actual spill (if it already exists at open, `open_for_database` locks it immediately and sweeps any orphaned `q_<query_id>_<seq>.run`, `x_<seq>.idx`, `t_<session_id>_<seq>.pax` and `l_<pid>_<seq>.loc` files left by a prior crash).
  - Spill files are never `fsync`ed and unlink automatically when their `Arc<SpillFile>` drops.
- **`worker_threads`**:
  - Upper bound on threads used per parallel pipeline stage (the coordinator thread itself participates as one worker, so `worker_threads = 1` runs completely inline with no worker thread spawns).
  - Setting `worker_threads` lower than core count (e.g., `2`–`4`) is recommended in multi-tenant or high-concurrency OLTP services to prevent one analytical query from saturating CPU cores needed by latency-sensitive point transactions.
- **`target_batch_size` and `cursor_chunk_leaves`**:
  - `target_batch_size` controls the row count target for coalesced `ExecBatch` outputs across scans, joins, sorts, windows, and merge cursors. Larger batches (`4096`–`16384`) amortize per-batch dispatch overhead on analytical scans; smaller batches (`256`–`1024`) reduce peak per-operator buffering and improve time-to-first-batch for streaming queries and `LIMIT` queries.
  - `cursor_chunk_leaves` bounds how many PAX leaf `PageId`s `PaxRangeCursor` snapshots under a single `smo_lock.read()` acquisition. Lower values (`16`–`32`) reduce worst-case writer wait time during concurrent B+ tree splits; higher values (`64`–`256`) reduce lock acquisitions during sequential scans.

---

### Memory for the Views of a User

All [in-memory views](SQL.md#in-memory-views) share `in_memory_view_budget_bytes` **lazily**: memory is charged only as views and their readers actually allocate state, never reserved upfront from `limit_bytes` or `in_memory_view_user_budget_bytes`. With `in_memory_view_user_budget_bytes`, all in-memory views that one [user](SQL.md#users-and-rights) creates share a per-user cap on top of the global budget:

- **Creating a view claims nothing upfront.** Many users with small views can coexist inside `in_memory_view_budget_bytes` even when the sum of their configured caps exceeds the global budget.
- **Three nested limits apply:** each view's `limit_bytes` (`View`), the user's `in_memory_view_user_budget_bytes` (`UserViewPool`), and the database's `in_memory_view_budget_bytes` (`GlobalViewPool`).
- **If a view hits its own cap or its user's pool is full,** that view is evicted after compacting its own state. Views of other users and of the host are not affected.
- **If the global budget is exhausted during a commit,** `fdb` evicts the largest view of the largest consumer to free space (fair-share eviction) instead of penalizing a small consumer. During `CREATE`, global exhaustion fails with `Error::MemoryLimitExceeded { scope: GlobalViewPool, .. }` without evicting existing views.
- **Views of the host,** created without a user, are capped individually by their `limit_bytes` under the shared global budget.

### Time for the Views of a User

A commit computes all `REFRESH SYNC` views of its tables [that it can concern](SQL.md#many-views-on-one-table), one after the other. `limit_step_ms` bounds each of them, but 100 views that each take 10 ms still make every commit take a second. `in_memory_view_user_limit_step_ms` bounds what the in-memory views of one [user](SQL.md#users-and-rights) take together:

- **Once the time is used up, the view that is being computed is evicted,** and so is each view of the user that the commit has not reached yet. A commit computes older views first, so usually these stay. The reason is `EvictionReason::UserTooSlow`.
- **Every commit has the whole time again.** Views of other users and of the host are not affected.
- **The commit that evicts can take up to twice the limit.** The fast path of a commit stops when the time is used up, and the exact path begins again.
- **Users still add up.** Three users with 30 ms each can make a commit take 90 ms longer.
- `Transaction::set_view_step_limits` overrides or turns off the per-view and per-user limits independently for one transaction.

## `UdfConfig` (Native Scalar Functions)

Defined in [`udf/mod.rs`](../src/udf/mod.rs) and re-exported as `fdb::UdfConfig` ([`lib.rs`](../src/lib.rs)). Controls out-of-process execution of compiled native scalar functions (`LANGUAGE native`, Linux x86-64 only). Native functions are **disabled by default** (`enabled = false`).

| Field | Type | Default (Constant) | Exact Validation (`UdfConfig::validate`) & Limits | Scope |
| --- | --- | --- | --- | --- |
| `enabled` | `bool` | `false` | Any `bool`. Per-open opt-in only; never persisted on disk. | Per-open |
| `workers` | `usize` | `(available_parallelism / 2).max(1)` | Must be `>= 1`. Otherwise `Error::InvalidConfig`. Caps concurrent worker processes across the pool and active `CREATE FUNCTION` validators. | Per-open |
| `poll` | `Duration` | `10 µs` (`DEFAULT_UDF_POLL`) | Must be `<= 10 µs` (`MAX_UDF_POLL`). Otherwise `Error::InvalidConfig`. `Duration::ZERO` disables busy polling so workers sleep immediately on `futex`. | Per-open |
| `memory` | `usize` | `16 MiB` (`DEFAULT_UDF_MEMORY_BYTES`) | Must be positive and `<= isize::MAX`. Otherwise `Error::InvalidConfig`. Default per-worker function memory reservation (page-rounded ELF image plus scratch arena); individual functions may override via `FunctionSpec::memory`. | Per-open |
| `timeout` | `Duration` | `100 ms` (`DEFAULT_UDF_TIMEOUT`) | Must be positive and finite. Otherwise `Error::InvalidConfig`. Default per-part execution deadline for up to 512 active rows; individual functions may override via `FunctionSpec::timeout`. | Per-open |
| `launcher` | `Option<Arc<dyn WorkerLauncher>>` | `None` (sibling `fdb-udf-worker`) | Optional trusted replacement launcher (for example, a process broker or test harness). Must return promptly and reap its own children. | Per-open |

### Per-Open Opt-In and Empty-Catalog Behavior

- **Disabled (`udf.enabled = false`, the default):** `Database::open` never searches for `fdb-udf-worker`, never reserves worker memory, never creates shared mappings, and starts zero UDF worker processes, pool threads, or timers. Existing definitions stored in `fdb_functions` stay intact on disk: the host can inspect them (`SHOW FUNCTIONS`, `Database::list_functions`) and drop them (`DROP FUNCTION`), and authorized users see metadata in `SHOW FUNCTIONS`. Creating or calling a function fails with `Error::UdfUnavailable { reason: UdfUnavailableReason::Disabled }` (users without `EXECUTE` still see an unknown function name). Stored materialized views referencing native functions are marked blocked for that open (blocking affected reads and base-table writes without launching workers or persisting a failure marker) and resume catching up when the database is reopened with `udf.enabled = true`.
- **Enabled with an empty catalog (`udf.enabled = true` and zero live definitions):** Starts zero UDF processes, pool threads, timers, mappings, or runtime reservations from `Database::open` through `Database::drop` (including after a failed first `CREATE FUNCTION` or after dropping the last function, which shuts down and joins the worker pool before returning).
- **Memory accounting & statistics:** Worker function memory, both shared rings (`MAPPING_BYTES`), page-rounded code, and host staging/output buffers are reserved from `ExecutionConfig::memory_limit_bytes` (`MemoryManager`). Numbers that a function returns for a whole batch without `NULL` need no conversion. Their size is only compared with the free memory and not reserved, so several threads close to the limit can exceed it together by one such batch each. Monitor activity through `DatabaseStats::udf` (`UdfStats`: `calls`, `rows`, `starts`, `crashes`, and `wait_time`).

---

## `CdcConfig` (Internal Persisted CDC Configuration)

Defined in [`cdc/mod.rs`](../src/cdc/mod.rs) and re-exported as `fdb::CdcConfig` along with `CdcCaptureMode`, `CdcRecordingScope`, `CdcRetentionOverride`, `CdcEffectiveRetention`, and its default constants ([`lib.rs`](../src/lib.rs)). Persisted inside WAL-backed `CatalogData` (`PageId(1)`) and mutated live via `Database::set_cdc_config`, `Database::update_cdc_config`, `Database::set_table_cdc_retention`, `Database::set_view_cdc_retention`, or SQL DDL (`ALTER DATABASE SET CDC`, `ALTER TABLE ... ENABLE/DISABLE CDC`, `ALTER TABLE/MATERIALIZED VIEW ... SET/RESET CDC RETENTION`). See [`CDC.md`](CDC.md) for consumer slots, selective recording, 4-tier retention, and degradation recovery.

Base-table recording is selective by default (`CdcCaptureMode::Auto`): only tables explicitly included by `capture`, referenced by an active durable base-table slot, or transitively consumed by a non-constant materialized view record deltas and DDL. Dropping the last view or slot consuming a table disables CDC for that table automatically. Per-table and per-view retention overrides let individual objects expire independently by age (`max_retention_secs`) and bytes (`max_retention_bytes`) or hold history for a minimum window (`min_retention_secs`).

| Field | Type | Default (Constant) | Exact Validation (`CdcConfig::validate`) & Limits | Scope |
| --- | --- | --- | --- | --- |
| `capture` | `CdcCaptureMode` | `CdcCaptureMode::Auto` | `Tables(ids)` must be non-empty without duplicate IDs; live catalog validation rejects unknown `TableId`s. | **Persisted in `CatalogData`** |
| `segment_size_bytes` | `usize` | `67_108_864` (`DEFAULT_CDC_SEGMENT_SIZE_BYTES`, 64 MiB) | Must be `>= 512`. | **Persisted in `CatalogData`** |
| `min_retention_secs` | `u64` | `0` | Must be `<= max_retention_secs` when `max_retention_secs > 0`. | **Persisted in `CatalogData`** |
| `max_retention_secs` | `u64` | `0` | Must be `>= min_retention_secs` when `> 0` (`0` = no age limit). | **Persisted in `CatalogData`** |
| `max_retention_bytes` | `usize` | `4_294_967_296` (`DEFAULT_CDC_MAX_RETENTION_BYTES`, 4 GiB) | Must be `>= segment_size_bytes`. | **Persisted in `CatalogData`** |
| `view_min_retention_secs` | `u64` | `0` | Must be `<= view_max_retention_secs` when `view_max_retention_secs > 0`. | **Persisted in `CatalogData`** |
| `view_max_retention_secs` | `u64` | `0` | Must be `>= view_min_retention_secs` when `> 0` (`0` = no age limit). | **Persisted in `CatalogData`** |
| `view_max_retention_bytes` | `usize` | `4_294_967_296` (4 GiB) | Must be `> 0`. | **Persisted in `CatalogData`** |
| `table_retention` | `BTreeMap<TableId, CdcRetentionOverride>` | empty | Every entry must reference a live `TableId`, set at least one field, keep `max_retention_bytes > 0`, and satisfy effective `min <= max`. Cleaned on `DROP TABLE`. | **Persisted in `CatalogData`** |
| `view_retention` | `BTreeMap<ViewId, CdcRetentionOverride>` | empty | Every entry must reference a live `ViewId`, set at least one field, keep `max_retention_bytes > 0`, and satisfy effective `min <= max`. Cleaned atomically on `DROP MATERIALIZED VIEW`. | **Persisted in `CatalogData`** |
| `wal_chunk_rows` | `usize` | `4096` (`DEFAULT_CDC_WAL_CHUNK_ROWS`) | Must be `> 0`. | **Persisted in `CatalogData`** |
| `wal_chunk_bytes` | `usize` | `8_388_608` (`DEFAULT_CDC_WAL_CHUNK_BYTES`, 8 MiB) | Must be in `65_536..=268_435_456` (`MIN_CDC_WAL_CHUNK_BYTES..=MAX_FRAME_PAYLOAD_LEN`). | **Persisted in `CatalogData`** |
| `max_txn_frame_bytes` | `usize` | `268_435_456` (`MAX_FRAME_PAYLOAD_LEN`, 256 MiB) | Must be in `1..=268_435_456`. Enforced pre-commit; WAL crash projection uses hard `MAX_FRAME_PAYLOAD_LEN`. | **Persisted in `CatalogData`** |
| `max_txn_delta_rows` | `usize` | `8_388_608` (`DEFAULT_CDC_MAX_TXN_DELTA_ROWS`, 8 Mi rows) | `0` disables the row-count limit (unlimited). | **Persisted in `CatalogData`** |
| `max_txn_delta_bytes` | `usize` | `1_073_741_824` (`DEFAULT_CDC_MAX_TXN_DELTA_BYTES`, 1 GiB) | `0` disables the byte-footprint limit (unlimited). | **Persisted in `CatalogData`** |
| `sync_on_append` | `bool` | `false` | Any `bool`. | **Persisted in `CatalogData`** |

### Behavioral Details and Tuning

- **Selective recording (`capture` + consumers):**
  - By default (`CdcCaptureMode::Auto`), unwatched tables skip buffering `pending_deltas`, skip reading old overflow chains on `DELETE`, and emit zero WAL `LogicalDeltaChunk` or `.clog` frames.
  - Transactions latch `Arc<RecordingPolicy>` at `begin()`. Enabling CDC on a table mid-transaction fails only transactions that already dropped deltas for that specific table (`Error::CdcConsumerRaced`); transactions touching unrelated unwatched tables commit normally.
  - Dropping the last materialized view or base slot referencing a table automatically disables CDC for that table (persist-before-stop via `manifest.current`) and reclaims sealed segments belonging solely to newly disabled tables immediately.
- **Granular 4-tier retention (`min_retention_secs`, `max_retention_secs`, `max_retention_bytes`):**
  - Hard byte caps (`max_retention_bytes`) have top priority, followed by `max_retention_secs`, active consumer pins, and `min_retention_secs` (enabled objects only).
  - Mixed sealed `.clog` segments whose dead/expired table bytes dominate are compacted off commit locks to shrink disk usage while preserving live tables' frames byte-for-byte.
  - Per-view overrides govern 6C `views/v_<id>/cdc/e_<epoch>/` output logs independently per view, durably expiring overtaken slots before unlinking segments.
- **`max_txn_frame_bytes` vs. crash projection:**
  - `max_txn_frame_bytes` is enforced pre-commit before Stage 1 writes to `wal.log`. WAL crash projection on `Database::open` bounds recovered frames by the hard segment limit `MAX_FRAME_PAYLOAD_LEN` (256 MiB), so lowering `max_txn_frame_bytes` after committing a large transaction never breaks crash projection.

---

## Session Settings (`SET` / `SHOW` / `RESET`)

Defined in [`crates/fdb-query/src/sql/settings.rs`](../crates/fdb-query/src/sql/settings.rs) (`SessionSettings`, `SettingKey`, `SettingValue`). Each `SqlSession` maintains its own in-memory, non-persistent session settings initialized from `Database::config().exec`. Settings may be read and modified via SQL (`SET [SESSION | LOCAL] name {= | TO} val`, `SET name = DEFAULT`, `RESET name`, `RESET ALL`, `SHOW name`, `SHOW ALL`) or the Rust API (`SqlSession::set_setting`, `SqlSession::setting`, `SqlSession::settings`).

| Setting | Rust Type | Default | Valid Range | Execution Effect |
| --- | --- | --- | --- | --- |
| `max_recursion_rounds` | `Int64` | `10_000` (`DEFAULT_MAX_RECURSION_ROUNDS`) | `>= 1` | Maximum non-empty rounds per recursive CTE evaluation before raising `Error::RecursionLimitExceeded`. |
| `max_recursion_rows` | `Int64` | `0` (unlimited) | `>= 0` (`0` = unlimited) | Cumulative step rows before deduplication or change detection. Exceeding it raises `Error::RecursionLimitExceeded`. |
| `multiway_join` | `MultiwayJoinMode` | `auto` | `auto`, `on`, `off` | Choose by cost, force eligible cyclic inner joins, or keep binary joins. Materialized views use binary joins. |
| `recursive_lazy_build_threshold` | `Float64` | `0.05` (`exec.recursive_lazy_build_threshold`) | `[0.0, 1.0]` | ENG-4 adaptive frontier expansion. A recursive step joined to an indexed base table probes the index while the rows its probes are expected to fetch (cumulative frontier times the table's rows per key value) stay at most θ times the table's estimated rows. It then builds the hoisted hash table once and hashes for the rest of the query. `0.0` always hashes and `1.0` always probes. |
| `random_seed` | `Float64` / `NULL` | `NULL` (unseeded) | Finite value in `[-1.0, 1.0]`, or `NULL` | Per-session seed stored for reproducible statement randomness (`-0.0` canonicalized to `0.0`). |
| `statement_memory_limit_bytes` | `Int64` | `exec.memory_limit_bytes` | `[min(65536, exec.memory_limit_bytes), exec.memory_limit_bytes]` | Per-statement memory cap enforced via a parent-backed child `MemoryManager` (`MemoryManager::child`) that enforces both the statement cap/spill trigger and the shared database-wide `memory_limit_bytes`. |
| `worker_threads` | `Int64` | `exec.worker_threads` | `1..=exec.worker_threads` | Upper bound on parallel pipeline worker threads for statements in this session. |

- **Transaction scope:** `SET` and `SET SESSION` persist for the lifetime of the `SqlSession` (even across `BEGIN`/`COMMIT`/`ROLLBACK`). `SET LOCAL` inside an explicit transaction overrides the setting until that transaction finishes (`COMMIT` or `ROLLBACK`); outside an explicit transaction it validates the value and acts as a no-op.
- **Prepared statements:** Execution-time settings (`worker_threads`, `statement_memory_limit_bytes`, `max_recursion_rounds`, `max_recursion_rows`, `random_seed`, `recursive_lazy_build_threshold`) are read dynamically at `execute_prepared` time without invalidating the plan. Changing `multiway_join` advances the plan settings stamp and invalidates prepared statements.

---

## Lower-Level Configuration Structs

### `PaxScanConfig` ([`exec/mod.rs`](../crates/fdb-query/src/exec/mod.rs))

Re-exported as `fdb::PaxScanConfig`. Used when constructing a low-level [`PaxRangeCursor`](../src/exec/cursor.rs) directly, or derived automatically via `ExecutionConfig::pax_scan_config()`.

| Field | Type | Default | Clamping |
| --- | --- | --- | --- |
| `cursor_chunk_leaves` | `usize` | `64` (`DEFAULT_CURSOR_CHUNK_LEAVES`) | Clamped to `.max(1)` in `ExecutionConfig::pax_scan_config()` and `PaxRangeCursor::new`. |
| `target_batch_size` | `usize` | `4096` (`DEFAULT_TARGET_BATCH_SIZE`) | Clamped to `.max(1)` in `ExecutionConfig::pax_scan_config()` and `ExecBatchCoalescer::new`. |

### `OptimizeConfig` ([`sql/opt/mod.rs`](../crates/fdb-query/src/sql/opt/mod.rs))

Public inside `fdb::sql::opt::OptimizeConfig` (not re-exported at the crate root; primarily for engine contributors and optimizer testing via `optimize_with_config`). `SqlSession::prepare` always uses `OptimizeConfig::default()`.

| Field | Type | Default | Purpose |
| --- | --- | --- | --- |
| `max_rewrite_rounds` | `usize` | `16` | Maximum fixed-point iterations of Phase 2 logical rewrites (`simplify_exprs`, `pushdown_predicates`, `prune_columns`, `eliminate_redundant`). |
| `enable_join_reorder` | `bool` | `true` | Enables Phase 3 cost-based DPccp/greedy join ordering and build-side orientation. |
| `enable_access_paths` | `bool` | `true` | Enables Phase 4: `_row_id` ranges, secondary indexes for filters, joins, `ORDER BY … LIMIT`, `MIN`, `MAX` and `DISTINCT`, and the rules that prepare for them. Off for circuits of views. |
| `validate_each_pass` | `bool` | `true` with the feature `test-hooks`, otherwise `false` | Runs structural/type IR verification (`sql::ir::validate`) after every optimizer pass. Without it, only before the first and after the last one. |

---

## CLI Configuration (`fdb-sql`)

The [`fdb-sql`](../src/bin/fdb-sql.rs) binary exposes one storage configuration flag:

```bash
fdb-sql <db_dir> [--page-size <8192|16384|32768|65536>] [--user <name>] [-c "<sql>"]
```

- `--page-size <bytes>` sets `DbConfig::page_size` (default `32768`). All other `DbConfig` fields use `DbConfig::default()`.
- Invalid non-integer values exit with status `2`; invalid page sizes (such as `--page-size 12000`) fail inside `Database::open` with `Error::InvalidConfig` and exit with status `1`.
- When opening an existing database directory, `--page-size` is still validated against `8192..=65536` powers of two, then overridden by the stored on-disk page size.

---

## Complete Rust Example: Custom Non-Default `DbConfig`

The following standalone program constructs a customized `DbConfig` across every nested config struct, opens a database, inspects both `db.config()` and effective subsystem limits, and demonstrates catching `Error::InvalidConfig`:

```rust
use std::path::PathBuf;
use std::sync::Arc;

use fdb::{
    CdcCaptureMode, CdcConfig, Database, DbConfig, Error, ExecutionConfig, GroupCommitConfig,
    HintSweeperConfig,
};

fn build_custom_config(spill_root: PathBuf) -> DbConfig {
    DbConfig {
        page_size: 16_384,            // 16 KiB pages (persisted at creation)
        buffer_pool_pages: 2_048,     // ~32 MiB buffer pool
        avg_varlen_budget: 64,        // Reserve 64 B/slot per varlen column for new tables
        sync_on_commit: true,         // Durable fdatasync on commit
        group_commit: GroupCommitConfig {
            enabled: true,
            max_delay_us: 250,        // Linger up to 250 us when concurrent writers are present
            max_batch_size: 32,
            auto_flush_bytes: 2 * 1024 * 1024, // 2 MiB write-only WAL spill threshold
        },
        hint_sweeper: HintSweeperConfig {
            enabled: true,
            quiet_read_stamping: true,
            sweep_interval_ms: 50,
            max_queue_len: 2_048,
            batch_pages_per_tick: 64,
        },
        exec: ExecutionConfig {
            memory_limit_bytes: 256 * 1024 * 1024, // 256 MiB shared OLAP memory cap
            spill_trigger_ratio: 0.80,             // Spill pressure above 80% (~204.8 MiB)
            max_spill_bytes: Some(8 * 1024 * 1024 * 1024), // 8 GiB live spill cap
            spill_dir: Some(spill_root),           // Dedicated scratch mount
            worker_threads: 4,
            target_batch_size: 2_048,
            cursor_chunk_leaves: 32,
            spine_mem_budget_bytes: 16 * 1024 * 1024,
            view_checkpoint_delta_bytes: 64 * 1024 * 1024,
            in_memory_view_budget_bytes: 128 * 1024 * 1024, // On top of memory_limit_bytes
            in_memory_view_user_budget_bytes: 32 * 1024 * 1024, // Per-user live memory cap
            in_memory_view_default_limit_bytes: 32 * 1024 * 1024,
            in_memory_view_default_limit_step_ms: 20,
            in_memory_view_user_limit_step_ms: 30, // All views of a user in one commit
            user_views_in_memory_only: true,
        },
        max_database_bytes: Some(64 * 1024 * 1024 * 1024), // All files together
        ..DbConfig::default()
    }
}

fn main() -> fdb::Result<()> {
    let base = std::env::args_os()
        .nth(1)
        .map(PathBuf::from)
        .expect("pass a scratch directory path");
    let db_dir = base.join("db");
    let spill_root = base.join("spill");

    let cfg = build_custom_config(spill_root);
    let db = Arc::new(Database::open(&db_dir, cfg)?);
    // Persisted internal CDC configuration (stored in CatalogData, not DbConfig).
    db.set_cdc_config(CdcConfig {
        capture: CdcCaptureMode::AllTables,
        segment_size_bytes: 16 * 1024 * 1024,   // 16 MiB .clog segments
        max_retention_secs: 86_400,             // 24h TTL
        max_retention_bytes: 512 * 1024 * 1024, // 512 MiB backstop retention
        wal_chunk_rows: 2_048,
        wal_chunk_bytes: 4 * 1024 * 1024,       // 4 MiB WAL LogicalDeltaChunk ceiling
        max_txn_frame_bytes: 64 * 1024 * 1024,  // 64 MiB per-txn CDC frame ceiling
        max_txn_delta_rows: 1_000_000,
        max_txn_delta_bytes: 256 * 1024 * 1024,
        sync_on_append: false,
        ..CdcConfig::default()
    })?;

    let stats = db.stats();
    assert_eq!(db.config().page_size, 16_384);
    assert_eq!(stats.buffer_pool.capacity_pages, 2_048);
    assert_eq!(db.memory_manager().limit_bytes(), 256 * 1024 * 1024);
    assert!(db.spill_manager().dir().starts_with(base.join("spill")));

    // Invalid configuration fails fast before acquiring fdb.lock or creating files.
    let bad = DbConfig {
        page_size: 12_000,
        ..DbConfig::default()
    };
    let err = Database::open(base.join("invalid_db"), bad).err().unwrap();
    assert!(matches!(err, Error::InvalidConfig(_)));
    println!("Validated error: {err}");
    Ok(())
}
```

---

## Workload Tuning Recipes

| Workload Profile | Recommended Adjustments (relative to `DbConfig::default()`) | Why |
| --- | --- | --- |
| **High-concurrency OLTP** | `page_size: 16_384`, larger `buffer_pool_pages`, `group_commit.max_delay_us: 100..500`, `exec.worker_threads: 2..4`, `exec.cursor_chunk_leaves: 32` | Smaller pages shrink CoW copies; modest linger batches concurrent `fdatasync`s; capped workers and smaller scan chunks protect tail latency. |
| **HTAP (OLTP + OLAP scans / joins)** | Default `page_size: 32_768`, large `buffer_pool_pages`, `hint_sweeper.sweep_interval_ms: 25..50`, `exec.spill_dir: Some(fast_nvme)`, `exec.memory_limit_bytes` sized for concurrent queries | Faster hint warming keeps Arrow scans on the `O(N/64)` visibility fast path; dedicated spill mount isolates OLAP spills from WAL/data I/O. |
| **Bulk initial load (no CDC consumers)** | Default `CdcCaptureMode::Auto` (zero unwatched overhead), `sync_on_commit: false` (for load only, then `checkpoint()` and reopen with `true`), `group_commit.auto_flush_bytes: 8 * 1024 * 1024`, `hint_sweeper.enabled: false` | Selective capture skips delta buffering, WAL logical chunks, and overflow reads on `DELETE` for unwatched tables; checkpointing and reopening with durable settings restores full crash safety afterward. |
| **Memory-constrained embedded app** | `page_size: 8_192` or `16_384`, `buffer_pool_pages: 64..256`, `exec.memory_limit_bytes: 32..64 MiB`, `exec.spill_trigger_ratio: 0.70`, `exec.target_batch_size: 1024`, plus `ALTER DATABASE SET CDC (segment_size_bytes = 4194304, max_retention_bytes = 33554432)` | Bounds frame cache, query scratch RAM, and CDC disk footprint predictably. |
| **External CDC consumer with long downtime tolerance** | Per-table or DB retention via `ALTER TABLE ... SET CDC RETENTION (max_retention_secs = ..., max_retention_bytes = ...)` and `segment_size_bytes = 64 MiB` | Prevents `Error::CdcSlotExpired` while keeping high-churn tables on shorter TTLs and segment rotation overhead low. Always use a durable slot (`create_cdc_slot_with_snapshot`), since ad-hoc `CdcReader`s do not pin segments. |

## Recursive and temporal limits

`ExecutionConfig::max_recursion_rounds` defaults to 10,000 nonempty frontiers, including the anchor, for SQL queries and incremental fixed points. `ExecutionConfig::max_recursion_rows` defaults to zero (unlimited) and caps SQL step output, excluding the anchor. Both fit a nonnegative SQL BIGINT and the round limit must be positive. `ExecutionConfig::recursive_lazy_build_threshold` (default `0.05`, in `[0.0, 1.0]`) is the default of the session setting of the same name, which chooses between index probes and a hash table for recursive steps joined to indexed tables. `SET` and `SET LOCAL` override query limits at execution, including prepared queries. `RESET` restores database defaults. Each recursive group (a CTE or a set of mutually recursive CTEs) has its own round counter, shared by its members, and each member counts its own step rows against the row limit. Iteration and temporal probes share execution memory and spill configuration. [Event-time floors](OPERATIONS.md#event-time-floors) are disabled by default and persist by view ID independently of CDC retention settings.
