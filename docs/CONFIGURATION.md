# Configuration Reference

This guide documents every configuration structure accepted by `Database::open` and related subsystems in `fdb`: field types, defaults, validation and silent clamping rules, persistence vs. per-open scope, and workload tuning guidance.

For error handling when validation fails, see the [error reference](ERRORS.md). For runtime telemetry and maintenance commands, see the [operations guide](OPERATIONS.md). For on-disk header layouts, see the [storage format reference](STORAGE_FORMAT.md).

---

## Configuration Hierarchy and Open-Time Lifecycle

Embedded callers pass a [`DbConfig`](../src/db/mod.rs) to `Database::open(dir, config)`. `DbConfig` embeds four subsystem structs:

- [`GroupCommitConfig`](../src/wal/manager.rs) (`DbConfig::group_commit`) — WAL sync coalescing and write-only auto-spill thresholds.
- [`HintSweeperConfig`](../src/mvcc/hint_sweeper.rs) (`DbConfig::hint_sweeper`) — quiet-read and background MVCC visibility hint stamping.
- [`ExecutionConfig`](../src/exec/mod.rs) (`DbConfig::exec`) — execution RAM budget, spill policy, parallel workers, batch sizing, and scan chunking.
- [`CdcConfig`](../src/cdc/mod.rs) (`DbConfig::cdc`) — logical Z-set CDC log recording, rotation, retention, WAL chunking, and per-transaction delta limits.

Two additional lower-level config structs exist for direct API and contributor use: [`PaxScanConfig`](../src/exec/mod.rs) (derived from `ExecutionConfig` or passed to direct PAX cursors) and [`OptimizeConfig`](../src/sql/opt/mod.rs) (passed to `sql::opt::optimize_with_config`).

### Validation, Persistence Override, and Clamping Order

When `Database::open` executes in [`db.rs`](../src/db/mod.rs), settings are validated, overridden from disk (if reopening), and clamped by individual subsystems in a strict order:

```mermaid
flowchart TD
    START["Database::open(dir, config)"] --> V1["validate_page_size(config.page_size)\nError::InvalidConfig if not power of 2 in 8192..=65536"]
    V1 --> V2["config.exec.validate()\nError::InvalidConfig on zero/out-of-range fields"]
    V2 --> V3["config.cdc.validate()\nError::InvalidConfig on segment/retention/chunk/frame bounds"]
    V3 --> LOCK["Acquire exclusive fdb.lock\n(retries WouldBlock up to 50 x 10 ms)"]
    LOCK --> EXEC["MemoryManager::from_config(&config.exec)\nSpillManager::open_for_database(&dir, spill_dir)"]
    EXEC --> EXIST{"Existing non-empty\ndata.pax?"}
    EXIST -- "Yes (reopen)" --> OVERRIDE["config.page_size = stored_page_size(data.pax, wal.log)\nReplaces caller's valid page_size"]
    EXIST -- "No (create)" --> KEEP["Keep caller's config.page_size\nWrite MetaPage and CatalogPage"]
    OVERRIDE --> SUBSYS
    KEEP --> SUBSYS
    SUBSYS["Open subsystems:\n- CdcLog::open (re-runs config.cdc.validate())\n- WalManager (clamps max_batch_size >= 1, auto_flush_bytes >= 4096)\n- BufferPool::new (clamps capacity >= 16)\n- HintSweeper::start (clamps interval >= 1, queue >= 16, batch in 1..=min(cap, 4096))"]
    SUBSYS --> READY["Return Database handle"]
```

> [!IMPORTANT]
> **Unclamped vs. effective values:** `Database::config()` returns the `DbConfig` stored on `Database`. On reopen, `db.config().page_size` reflects the persisted on-disk page size, but fields clamped inside subsystems (`buffer_pool_pages`, `group_commit.max_batch_size`, `group_commit.auto_flush_bytes`, and `hint_sweeper.*`) keep the caller's original values in `db.config()`. Read effective runtime values from subsystem accessors instead:
> - Effective buffer pool frames: `db.stats().buffer_pool.capacity_pages` ([`buffer_pool.rs`](../src/storage/buffer_pool.rs))
> - Effective execution memory cap and spill trigger: `db.memory_manager().limit_bytes()` and `db.memory_manager().spill_trigger_bytes()` ([`memory.rs`](../src/exec/spill/memory.rs))
> - Effective spill directory path: `db.spill_manager().dir()` ([`manager.rs`](../src/exec/spill/manager.rs))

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
| `cdc` | `CdcConfig` | `CdcConfig::default()` | Validated via `CdcConfig::validate()`. See [`CdcConfig`](#cdcconfig-logical-z-set-cdc-log). | **Per-open** (interacts with persisted slots in `cdc/manifest.current`; see below). |

### Tuning Notes for `DbConfig`

- **`page_size`**: Must be chosen at database creation; there is no in-place page-size conversion. Smaller pages (`8192` or `16384`) reduce copy-on-write clone amplification during concurrent Arrow scans and pack more frames into a fixed RAM cache. Larger pages (`32768` or `65536`) increase rows per PAX leaf, raise maximum catalog size (`page_size - 36` bytes in `CatalogData::write_to` in [`meta.rs`](../src/page/meta.rs)), raise maximum secondary index key length, and reduce B+ tree depth. See [`ARCHITECTURE.md`](ARCHITECTURE.md) for benchmark comparisons.
- **`buffer_pool_pages`**: Total frame memory is approximately `buffer_pool_pages * page_size` (allocated upfront as 64-byte aligned Arrow `PageBuf` frames in `BufferPool::new`). The bulk-scan reuse ring (`FetchHint::BulkScan`) reserves `(cap / 8).max(2)` frames so full table scans do not evict hot OLTP pages. Size this to hold active internal B+ tree pages plus the hot leaf working set; if all frames are pinned simultaneously, fetches fail with `Error::BufferPoolFull`.
- **`avg_varlen_budget`**: `VarChar` and `VarBytes` values up to 12 bytes (`INLINE_MAX_LEN`) live inline inside the 16-byte Arrow `ByteView` slot and use zero local heap. Values longer than 12 bytes (up to the per-page overflow threshold) live in the leaf's local heap. `PaxLayout::compute` ([`pax_leaf.rs`](../src/page/pax_leaf.rs)) reserves `varlen_col_count * avg_varlen_budget` bytes per slot (with a floor of `overflow_threshold(page_size) + 64`). Set this higher (e.g., `64`–`256`) for tables with long strings/blobs to avoid early heap exhaustion and extra leaf compactions; set it lower (e.g., `0`–`16`) if variable-length columns are mostly short (<= 12 bytes) or `NULL` to maximize slots per leaf.
- **`sync_on_commit`**: When `true`, `TxnState::commit` calls `WalManager::flush_up_to`, which executes `fdatasync` (via group commit when enabled) before Stage 3 publishes the transaction. When `false`, commits only flush WAL bytes to the OS page cache (`flush_write_only`), sacrificing power-loss durability for lower single-thread commit latency. Note that **WAL-before-data** page eviction (`WalManager::sync_up_to`), `Database::checkpoint()`, DDL catalog syncs, and failed-commit `TxnAbort` cancellations always call durable `fdatasync` regardless of `sync_on_commit`.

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
  - When the in-memory WAL append buffer (`AppendState::pending`) reaches `auto_flush_bytes.max(4096)`, `WalManager` triggers a write-only spill (`write_all` to the OS page cache without `fdatasync`). On the commit path (`execute_commit_stages`), this write happens *after* `commit_assign_lock` is dropped so Stage 1 stays in the nanosecond range. Raising it (e.g., 4–16 MiB) reduces `write(2)` syscalls during large bulk writes at the expense of higher transient RAM per WAL buffer; lowering it bounds pending WAL memory.

---

## `HintSweeperConfig` (MVCC Hint-Bit Sweeping)

Defined in [`mvcc/hint_sweeper.rs`](../src/mvcc/hint_sweeper.rs) and re-exported as `fdb::HintSweeperConfig` ([`lib.rs`](../src/lib.rs)). Controls stamping `xmin_committed_hint` and `max_commit_ts` onto resident delete-free PAX leaf pages so `TxnManager::build_visibility` hits its `O(N/64)` all-visible fast path.

| Field | Type | Default | Valid Range & Validation / Clamping | Scope |
| --- | --- | --- | --- | --- |
| `enabled` | `bool` | `true` | Any `bool`. No validation error. When `true`, spawns a background thread named `"fdb-hint-sweeper"`; thread-spawn failure returns `Error::Io`. | Per-open |
| `quiet_read_stamping` | `bool` | `true` | Any `bool`. No validation error. | Per-open |
| `sweep_interval_ms` | `u64` | `100` | Silently clamped to `sweep_interval_ms.max(1)` in `HintSweeper::start_with_spawner`. No validation error. | Per-open |
| `max_queue_len` | `usize` | `4096` | Silently clamped to `max_queue_len.max(16)` in `HintSweeper::start_with_spawner`. Initial queue allocation is capped at `max_queue_len.min(1024)`. No validation error. | Per-open |
| `batch_pages_per_tick` | `usize` | `32` | Silently clamped to `batch_pages_per_tick.clamp(1, bp.stats().capacity_pages.min(4096))` at startup. No validation error. | Per-open |

### Behavioral Details and Tuning

- **Zero-CoW safety**: Both quiet-read stamping and background sweeping use `BufferPool::with_quiet_leaf_for_hint`, which skips any leaf that is pinned, latched, shared with an Arrow snapshot, or contains active deletes (`active_delete_count() != 0`), and takes `checkpoint_gate.try_read()` so it never blocks checkpoints or DDL.
- **`enabled = false`**: Disables the background `"fdb-hint-sweeper"` thread and makes `enqueue_page` / `enqueue_pages` no-ops (point reads will not enqueue unhinted leaves). Quiet-read stamping on scans (`quiet_read_stamping = true`), `VACUUM`, and explicit `Database::sweep_hints` / `Database::sweep_all_hints` still stamp hints.
- **`quiet_read_stamping`**: When `true`, Arrow scans attempt a non-blocking inline stamp immediately after dropping their `PageBuf` snapshot if `build_visibility` saw unhinted committed slots on a delete-free leaf; if the leaf is busy, it falls back to enqueuing the page for the background sweeper. Point reads never stamp inline—they only enqueue candidates when `enabled = true`.
- **Tuning**: Monitor `DatabaseStats::visibility_fast_path_hits`, `visibility_slow_path_scans`, and `HintSweeperStats` (`bg_pages_hinted`, `quiet_read_pages_hinted`, `skipped_busy_pages`). On write-heavy HTAP workloads where scans frequently miss the visibility fast path, lower `sweep_interval_ms` (e.g., `20`–`50`) and raise `batch_pages_per_tick` (e.g., `64`–`128`). For deterministic unit tests or single-threaded embedded tools that want no extra OS thread, set `enabled: false`.

---

## `ExecutionConfig` (Vectorized Execution and Spilling)

Defined in [`exec/mod.rs`](../src/exec/mod.rs) and re-exported as `fdb::ExecutionConfig` along with its default constants ([`lib.rs`](../src/lib.rs)). Governs the morsel-driven vectorized pipeline scheduler, PAX range scans, bounded-memory reservations, and out-of-core spill files. See [`EXECUTION.md`](EXECUTION.md) for pipeline and spill mechanics.

| Field | Type | Default (Constant) | Exact Validation (`ExecutionConfig::validate`) & Clamping | Scope |
| --- | --- | --- | --- | --- |
| `memory_limit_bytes` | `usize` | `536_870_912` (`DEFAULT_MEMORY_LIMIT_BYTES`, 512 MiB) | Must be `> 0`. Otherwise `Error::InvalidConfig("exec.memory_limit_bytes must be > 0")`. (`MemoryManager::new` also clamps `.max(1)` for direct callers.) | Per-open |
| `spill_trigger_ratio` | `f64` | `0.75` (`DEFAULT_SPILL_TRIGGER_RATIO`) | Must be finite and in `(0.0, 1.0]`. Otherwise `Error::InvalidConfig("exec.spill_trigger_ratio must be finite in (0.0, 1.0], got <v>")`. | Per-open |
| `spill_dir` | `Option<PathBuf>` | `None` (uses `<db_dir>/tmp_spill`) | Not checked in `validate()`; validated lazily/at open in `SpillManager::open_for_database` ([`manager.rs`](../src/exec/spill/manager.rs)). If the path exists and is not a directory, returns `Error::Io` (`NotADirectory`); if locked by another handle, returns `Error::Io` (`WouldBlock`). | Per-open |
| `worker_threads` | `usize` | `available_parallelism().unwrap_or(1).clamp(1, 256)` | Must be in `1..=256` (`MAX_WORKER_THREADS`). `0` returns `Error::InvalidConfig("exec.worker_threads must be > 0")`; `> 256` returns `Error::InvalidConfig("exec.worker_threads must be <= 256, got <n>")`. | Per-open |
| `target_batch_size` | `usize` | `4096` (`DEFAULT_TARGET_BATCH_SIZE`) | Must be `> 0`. Otherwise `Error::InvalidConfig("exec.target_batch_size must be > 0")`. | Per-open |
| `cursor_chunk_leaves` | `usize` | `64` (`DEFAULT_CURSOR_CHUNK_LEAVES`) | Must be `> 0`. Otherwise `Error::InvalidConfig("exec.cursor_chunk_leaves must be > 0")`. | Per-open |
| `spine_mem_budget_bytes` | `usize` | `33_554_432` (`DEFAULT_SPINE_MEM_BUDGET_BYTES`, 32 MiB) | Must be `> 0`. Otherwise `Error::InvalidConfig("exec.spine_mem_budget_bytes must be > 0")`. In-RAM run budget of each DBSP `ColumnarSpine`; runs past it, or past the global spill trigger, are compacted into `.spine` files. | Per-open |
| `view_checkpoint_delta_bytes` | `u64` | `67_108_864` (64 MiB) | Any value. `0` disables the trigger. Growth of the CDC log after which a background thread checkpoints all materialized views. Smaller values shorten the replay at open and the history the log keeps, and rewrite changed view state more often. See [view checkpoints](DBSP_ZSETS.md#keep-views-across-restarts). | Per-open |

### Behavioral Details and Tuning

- **`memory_limit_bytes` and `spill_trigger_ratio`**:
  - Shared **database-wide** across all concurrent queries through a single `MemoryManager` ([`memory.rs`](../src/exec/spill/memory.rs)).
  - `spill_trigger_bytes = ((memory_limit_bytes as f64) * ratio).floor().clamp(1.0, memory_limit_bytes as f64) as usize`.
  - Global reservation pressure starts when tracked bytes exceed `spill_trigger_bytes`. Operators can also spill when the remaining capacity under `memory_limit_bytes` cannot accommodate their working set. If a reservation cannot fit even after spilling, execution fails with `Error::MemoryLimitExceeded { requested, limit }`.
  - Deeply nested statements continue on temporary stack segments, which count against `memory_limit_bytes` while they are mapped, beyond a free 4 MiB per thread. In release builds one statement maps at most about 33 MiB for parsing and binding. Ordinary statements map none on threads with the usual 2 MiB stack.
  - Several spill structures are sized from `memory_limit_bytes`. None of them is a separate knob:
    - Each run writer keeps its sparse block index resident up to `memory_limit_bytes / 64` (clamped to 4 KiB–1 MiB) and pages it to a temporary `x_<seq>.idx` file beyond that. The same size threshold pages the location directory, which then caches 32 records. If other work holds the memory needed for the move, the index stays resident and charged, and the writer tries again at the next block. Its in-memory seek anchors are capped at `memory_limit_bytes / 256` (clamped to 2–16 KiB).
    - Sequential spills (spools, window partitions, stage queue overflow, nested-loop join builds) write blocks of `memory_limit_bytes / 32` (clamped to 1–64 KiB, or one row when a row is wider). They protect that much write scratch, plus per-column and fixed charges, before retaining data.
    - Sort and top-k protect `3 × widest row + 8 × widest sort key` of flush scratch per sink, plus schema and per-column overhead.
    - DISTINCT workers protect a progress credit of `memory_limit_bytes / 64` (2–16 KiB). Aggregate DISTINCT raises it to `4 × widest row + 1 KiB`. SELECT DISTINCT and EXCEPT use `7 × widest row` plus gather metadata and 2 KiB.
    - Grace hash join reserves a radix write before retaining build rows or routing probe rows. Merge fan-in uses a workspace admitted for loaded heads, the largest refill, output gather, and the writer for intermediate passes.
    - DBSP transition and wide-weight conversion reserves space for the builder alongside its input. Wide conversion targets at most `memory_limit_bytes / 8` or the configured batch byte target, with a separately sized singleton.
    - Protected bytes count toward `used_bytes` like any other reservation. A query that cannot fund them before retaining data fails with `Error::MemoryLimitExceeded`, reporting the hard limit.
  - Workers in one query can request that siblings spill their local state after a mandatory admission is refused. The request ends when a sibling releases bytes or the workers acknowledge that nothing more can be freed. Cancellation wakes waiting workers. The synchronous query path uses no timed memory retry.
  - `MemoryManager::admission_trace()` returns the last 256 admission events (refusals with their cause, workspace loans, optional refusals and relief fallbacks), tagged with operator, phase, worker and partition. Read it after a `MemoryLimitExceeded` to see which allocation was refused and why.
  - **Remember total process RAM** also includes the buffer pool (`buffer_pool_pages * page_size`), WAL buffers, in-memory DBSP views, and uncommitted transaction delta buffers (`cdc.max_txn_delta_bytes`). Size `memory_limit_bytes` for the OLAP operator headroom, not 100% of host RAM.
- **`spill_dir`**:
  - When `None`, temporary spill runs (`q_<query_id>_<seq>.run`) live directly under `<db_dir>/tmp_spill`.
  - When `Some(root)`, `SpillManager::open_for_database` canonicalizes `db_dir` and creates a database-private child directory `<root>/fdb-spill-<fnv1a_64_hex>` with `0o700` permissions on Unix and an advisory lock file `.fdb-spill.lock`. This lets multiple databases safely share a fast scratch mount (such as a local NVMe SSD or `/var/tmp`) without colliding.
  - The directory is created lazily on the first actual spill (if it already exists at open, `open_for_database` locks it immediately and sweeps any orphaned `q_<query_id>_<seq>.run`, `x_<seq>.idx` and `l_<pid>_<seq>.loc` files left by a prior crash).
  - Spill files are never `fsync`ed and unlink automatically when their `Arc<SpillFile>` drops.
- **`worker_threads`**:
  - Upper bound on threads used per parallel pipeline stage (the coordinator thread itself participates as one worker, so `worker_threads = 1` runs completely inline with no worker thread spawns).
  - Setting `worker_threads` lower than core count (e.g., `2`–`4`) is recommended in multi-tenant or high-concurrency OLTP services to prevent one analytical query from saturating CPU cores needed by latency-sensitive point transactions.
- **`target_batch_size` and `cursor_chunk_leaves`**:
  - `target_batch_size` controls the row count target for coalesced `ExecBatch` outputs across scans, joins, sorts, windows, and merge cursors. Larger batches (`4096`–`16384`) amortize per-batch dispatch overhead on analytical scans; smaller batches (`256`–`1024`) reduce peak per-operator buffering and improve time-to-first-batch for streaming queries and `LIMIT` queries.
  - `cursor_chunk_leaves` bounds how many PAX leaf `PageId`s `PaxRangeCursor` snapshots under a single `smo_lock.read()` acquisition. Lower values (`16`–`32`) reduce worst-case writer wait time during concurrent B+ tree splits; higher values (`64`–`256`) reduce lock acquisitions during sequential scans.

---

## `CdcConfig` (Logical Z-Set CDC Log)

Defined in [`cdc/mod.rs`](../src/cdc/mod.rs) and re-exported as `fdb::CdcConfig` along with its constants ([`lib.rs`](../src/lib.rs)). Controls `<db_dir>/cdc/` `.clog` segments, retention GC, WAL logical delta chunking, and per-transaction buffering caps. See [`CDC.md`](CDC.md) for consumer slots, bootstrap alignment, and degradation recovery.

Durable base subscriptions force recording even for predicates that never match. Scopes are persisted per generation. All slots share the same full log, rotation policy and hard cap. Selectivity reduces output bytes. It does not reduce logging or the history pinned by a lagging slot. Filtering and retained Arrow aliases use the database execution memory budget. With relaxed commit sync the durable reader flushes WAL before exporting a sampled prefix.

| Field | Type | Default (Constant) | Exact Validation (`CdcConfig::validate`) & Limits | Scope |
| --- | --- | --- | --- | --- |
| `enabled` | `bool` | `false` | Any `bool`. No validation error. | Per-open (persisted durable slots and materialized views still enable recording; see below) |
| `segment_size_bytes` | `usize` | `67_108_864` (`DEFAULT_CDC_SEGMENT_SIZE_BYTES`, 64 MiB) | Must be `>= 512`. Otherwise `Error::InvalidConfig("cdc.segment_size_bytes must be >= 512")`. | Per-open |
| `max_retention_bytes` | `usize` | `4_294_967_296` (`DEFAULT_CDC_MAX_RETENTION_BYTES`, 4 GiB) | Must be `>= segment_size_bytes`. Otherwise `Error::InvalidConfig("cdc.max_retention_bytes must be >= cdc.segment_size_bytes")`. | Per-open |
| `view_max_retention_bytes` | `usize` | `4_294_967_296` (4 GiB) | Must be `> 0`. Otherwise `Error::InvalidConfig("cdc.view_max_retention_bytes must be positive")`. | Per-open |
| `wal_chunk_rows` | `usize` | `4096` (`DEFAULT_CDC_WAL_CHUNK_ROWS`) | Must be `> 0`. Otherwise `Error::InvalidConfig("cdc.wal_chunk_rows must be > 0")`. | Per-open |
| `wal_chunk_bytes` | `usize` | `8_388_608` (`DEFAULT_CDC_WAL_CHUNK_BYTES`, 8 MiB) | Must be in `65_536..=268_435_456` (`MIN_CDC_WAL_CHUNK_BYTES..=MAX_FRAME_PAYLOAD_LEN`, 64 KiB..=256 MiB). Below min returns `Error::InvalidConfig("cdc.wal_chunk_bytes must be >= 65536")`; above max returns `Error::InvalidConfig("cdc.wal_chunk_bytes must be <= 268435456")`. | Per-open |
| `max_txn_frame_bytes` | `usize` | `268_435_456` (`MAX_FRAME_PAYLOAD_LEN`, 256 MiB) | Must be in `1..=268_435_456` (`1..=MAX_FRAME_PAYLOAD_LEN`). `0` returns `Error::InvalidConfig("cdc.max_txn_frame_bytes must be > 0")`; above max returns `Error::InvalidConfig("cdc.max_txn_frame_bytes must be <= 268435456")`. | Per-open |
| `max_txn_delta_rows` | `usize` | `8_388_608` (`DEFAULT_CDC_MAX_TXN_DELTA_ROWS`, 8 Mi rows) | Any `usize`. `0` disables the row-count limit (unlimited). No validation error. | Per-open |
| `max_txn_delta_bytes` | `usize` | `1_073_741_824` (`DEFAULT_CDC_MAX_TXN_DELTA_BYTES`, 1 GiB) | Any `usize`. `0` disables the byte-footprint limit (unlimited). No validation error. | Per-open |
| `sync_on_append` | `bool` | `false` | Any `bool`. No validation error. | Per-open |

### Behavioral Details and Tuning

- **`enabled` vs. durable slots and materialized views**:
  - `CdcLog::should_record()` ([`cdc/log.rs`](../src/cdc/log.rs)) returns `true` when `cdc.enabled` is `true` **or** when any durable slot (persisted in `cdc/manifest.current`) or materialized view exists.
  - By default, `cdc.enabled = false`; with no slots or materialized views, `Database::delta_recording_armed` starts `false`, so transactions skip buffering `pending_deltas` entirely—eliminating the per-mutation copy during bulk loads.
  - Arming `delta_recording_armed` is monotonic for the lifetime of the `Database` handle: creating a durable slot or registering a materialized view arms it permanently until reopen, and any in-flight transaction that had already dropped its deltas fails closed at commit with `Error::CdcConsumerRaced`.
  - Even with `cdc.enabled = true`, sealed `.clog` segments with no pinning slot or view are reclaimed immediately on flush/GC, so steady-state disk usage stays near one active segment (`segment_size_bytes`), not `max_retention_bytes`.
- **`segment_size_bytes` and `max_retention_bytes`**:
  - A segment rotates and seals when appending the next frame would push the active segment past `segment_size_bytes`. Smaller segments (e.g., 4–16 MiB) make retention GC more granular; larger segments (64–256 MiB) reduce rotation and manifest-write frequency under high throughput.
  - `max_retention_bytes` is the hard eviction backstop when a durable slot lags behind: oldest sealed segments are evicted even if pinned, causing the lagging consumer to fail with `Error::CdcSlotExpired` on its next read. Set `max_retention_bytes` large enough to absorb your worst-case consumer outage window.
- **`view_max_retention_bytes`**:
  - Limits the output log of each view with a [durable subscription](CDC.md#durable-view-subscriptions), separately per view and from `max_retention_bytes`. To stay below it, the slots furthest behind expire. A single commit whose output is larger than the limit expires every slot that needs it. Committing itself never fails because of it.
  - Output is kept in segments of `segment_size_bytes`, but at most 1/8 and at least 1/65536 of the limit, and deleted by whole segments.
  - Opening the database reads and checks all retained output once. Keep the limit at what your disk reads in an acceptable time.
- **`wal_chunk_rows` and `wal_chunk_bytes`**:
  - Both limits are enforced simultaneously when encoding `WalRecord::LogicalDeltaChunk` frames during commit; whichever binds first determines the slice size. Wide rows (`VarChar`/`VarBytes`) cause the chunker to halve the row slice until the encoded chunk fits `wal_chunk_bytes` (a single row larger than `wal_chunk_bytes` is emitted alone and checked against `max_txn_frame_bytes`).
- **`max_txn_frame_bytes`, `max_txn_delta_rows`, and `max_txn_delta_bytes`**:
  - `max_txn_delta_rows` and `max_txn_delta_bytes` bound uncommitted in-memory delta buffering *during* each mutation (`INSERT` = 1 row, `DELETE` = 1 row, `UPDATE` = 2 rows). Exceeding either marks the transaction `abort_only` and fails the mutation immediately with `Error::Unsupported`.
  - `max_txn_frame_bytes` bounds the final consolidated `.clog` frame payload *before* Stage 1 writes to `wal.log` (and is also enforced when `Database::open` projects the WAL logical tail). Exceeding it fails pre-commit with `Error::Unsupported`. **Warning:** Do not lower `max_txn_frame_bytes` on reopen below a frame size already committed in an unprojected `wal.log` tail, or recovery projection will skip that frame and mark CDC permanently degraded.
- **`sync_on_append`**:
  - Defaults to `false` because `wal.log` already guarantees crash durability (reopen projects `(cdc_last_ts, wal_latest_ts]` from `wal.log`, and `Database::checkpoint()` calls `cdc.flush_and_sync()` before truncating the WAL). Leave `false` unless you specifically require `.clog` files themselves to be `fdatasync`ed on every single commit.

---

## Lower-Level Configuration Structs

### `PaxScanConfig` ([`exec/mod.rs`](../src/exec/mod.rs))

Re-exported as `fdb::PaxScanConfig`. Used when constructing a low-level [`PaxRangeCursor`](../src/exec/mod.rs) directly, or derived automatically via `ExecutionConfig::pax_scan_config()`.

| Field | Type | Default | Clamping |
| --- | --- | --- | --- |
| `cursor_chunk_leaves` | `usize` | `64` (`DEFAULT_CURSOR_CHUNK_LEAVES`) | Clamped to `.max(1)` in `ExecutionConfig::pax_scan_config()` and `PaxRangeCursor::new`. |
| `target_batch_size` | `usize` | `4096` (`DEFAULT_TARGET_BATCH_SIZE`) | Clamped to `.max(1)` in `ExecutionConfig::pax_scan_config()` and `ExecBatchCoalescer::new`. |

### `OptimizeConfig` ([`sql/opt/mod.rs`](../src/sql/opt/mod.rs))

Public inside `fdb::sql::opt::OptimizeConfig` (not re-exported at the crate root; primarily for engine contributors and optimizer testing via `optimize_with_config`). `SqlSession::prepare` always uses `OptimizeConfig::default()`.

| Field | Type | Default | Purpose |
| --- | --- | --- | --- |
| `max_rewrite_rounds` | `usize` | `16` | Maximum fixed-point iterations of Phase 2 logical rewrites (`simplify_exprs`, `pushdown_predicates`, `prune_columns`, `eliminate_redundant`). |
| `enable_join_reorder` | `bool` | `true` | Enables Phase 3 cost-based DPccp/greedy join ordering and build-side orientation. |
| `enable_access_paths` | `bool` | `true` | Enables Phase 4 `_row_id` range and secondary-index access-path extraction. |
| `validate_each_pass` | `bool` | `true` | Runs structural/type IR verification (`sql::ir::validate`) after every optimizer pass. |

---

## CLI Configuration (`fdb-sql`)

The [`fdb-sql`](../src/bin/fdb-sql.rs) binary exposes one storage configuration flag:

```bash
fdb-sql <db_dir> [--page-size <8192|16384|32768|65536>] [-c "<sql>"]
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
    CdcConfig, Database, DbConfig, Error, ExecutionConfig, GroupCommitConfig, HintSweeperConfig,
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
            spill_dir: Some(spill_root),           // Dedicated scratch mount
            worker_threads: 4,
            target_batch_size: 2_048,
            cursor_chunk_leaves: 32,
            spine_mem_budget_bytes: 16 * 1024 * 1024,
        },
        cdc: CdcConfig {
            enabled: true,
            segment_size_bytes: 16 * 1024 * 1024,   // 16 MiB .clog segments
            max_retention_bytes: 512 * 1024 * 1024, // 512 MiB backstop retention
            wal_chunk_rows: 2_048,
            wal_chunk_bytes: 4 * 1024 * 1024,       // 4 MiB WAL LogicalDeltaChunk ceiling
            max_txn_frame_bytes: 64 * 1024 * 1024,  // 64 MiB per-txn CDC frame ceiling
            max_txn_delta_rows: 1_000_000,
            max_txn_delta_bytes: 256 * 1024 * 1024,
            sync_on_append: false,
        },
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
| **Bulk initial load (no CDC consumers)** | `cdc.enabled: false`, `sync_on_commit: false` (for load only, then `checkpoint()` and reopen with `true`), `group_commit.auto_flush_bytes: 8 * 1024 * 1024`, `hint_sweeper.enabled: false` | Disarming delta recording avoids doubling row memory and WAL logical chunk I/O; checkpointing and reopening with durable settings restores full crash safety afterward. |
| **Memory-constrained embedded app** | `page_size: 8_192` or `16_384`, `buffer_pool_pages: 64..256`, `exec.memory_limit_bytes: 32..64 MiB`, `exec.spill_trigger_ratio: 0.70`, `exec.target_batch_size: 1024`, `cdc.segment_size_bytes: 4 MiB`, `cdc.max_retention_bytes: 32 MiB` | Bounds frame cache, query scratch RAM, and CDC disk footprint predictably. |
| **External CDC consumer with long downtime tolerance** | `cdc.enabled: true`, `cdc.max_retention_bytes` sized for peak write rate × max outage window, `cdc.segment_size_bytes: 64 MiB` | Prevents `Error::CdcSlotExpired` while keeping segment rotation overhead low. Always use a durable slot (`create_cdc_slot_with_snapshot`), since ad-hoc `CdcReader`s do not pin segments. |
