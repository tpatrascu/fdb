# Operating an `fdb` database

This guide covers day-to-day operation of an `fdb` database: monitoring runtime telemetry, running
maintenance (`CHECKPOINT`, `VACUUM`, hint sweeps), planning disk space, performing safe backups and
restores, inspecting on-disk files with `pax-inspect`, diagnosing errors and metric anomalies, and
tuning configuration for your workload.

For related topics, see:
- [Configuration reference](CONFIGURATION.md) — full field-by-field `DbConfig` reference.
- [Error reference](ERRORS.md) — complete `Error` enum semantics and recovery contracts.
- [Transactions and MVCC](TRANSACTIONS.md) — Snapshot Isolation, visibility fast paths, and GC horizons.
- [Change data capture](CDC.md) — durable slots, gap-free bootstrap, and segment retention.
- [On-disk storage format](STORAGE_FORMAT.md) — byte-level page, WAL, CDC, and spill specifications.
- [System architecture](ARCHITECTURE.md) — internal layering, group commit, and `pax-bench` findings.

---

## Configure a database

The SQL CLI (`fdb-sql`) accepts `--page-size <8192|16384|32768|65536>` when creating a database
([`fdb-sql.rs`](../src/bin/fdb-sql.rs)). Embedded Rust applications configure
[`DbConfig`](../src/db/mod.rs) before calling `Database::open`.

| Setting | Default | Validation / Constraint | What it controls |
| --- | --- | --- | --- |
| `page_size` | `32768` (32 KiB) | Power of 2 in `8192..=65536` (`validate_page_size` in [`page/mod.rs`](../src/page/mod.rs)) | Fixed on-disk property chosen at creation. Reopening an existing database reads and uses the stored size from `MetaPage` (or checkpoint WAL backup) and ignores `config.page_size`. |
| `buffer_pool_pages` | `512` | Clamped to `>= 16` (`BufferPool::new` in [`buffer_pool.rs`](../src/storage/buffer_pool.rs)) | Count of 64-byte aligned Arrow buffer frames (~16 MiB of page data at 32 KiB). Also sets the scan-resistance bulk ring capacity to `max(cap / 8, 2)`. |
| `avg_varlen_budget` | `32` bytes | Stored per table in `TableCatalogEntry` | Initial in-page heap bytes reserved per variable-length column per slot when sizing new PAX leaves. Compaction adapts `slot_capacity` later to observed string sizes. |
| `sync_on_commit` | `true` | Boolean | Calls `fdatasync` on `wal.log` before publishing a commit. Setting `false` writes to the OS page cache only and weakens crash durability. [Replicated commits](RUST_API.md#following-the-source-ingestfollowrs) never wait for a sync. |
| `group_commit` | Enabled, `max_delay_us = 0`, `max_batch_size = 64`, `auto_flush_bytes = 1 MiB` | [`GroupCommitConfig`](../src/wal/manager.rs) | Shares one `fdatasync` epoch among concurrent durable commits. `max_delay_us = 0` adds zero wait for a single writer while still batching concurrent arrivals during an active sync. |
| `hint_sweeper` | Background + quiet-read enabled, `sweep_interval_ms = 100`, `max_queue_len = 4096`, `batch_pages_per_tick = 32` | [`HintSweeperConfig`](../src/mvcc/hint_sweeper.rs) | Stamps `xmin_committed_hint` and `max_commit_ts` onto resident PAX leaves with zero WAL writes and zero CoW clones. |
| `exec` | `memory_limit_bytes = 512 MiB`, `spill_trigger_ratio = 0.75`, `spill_dir = None`, `worker_threads = available_parallelism` (1..=256), `target_batch_size = 4096`, `cursor_chunk_leaves = 64`, `spine_mem_budget_bytes = 32 MiB`, `in_memory_view_budget_bytes = 256 MiB`, `in_memory_view_user_budget_bytes = 0`, `in_memory_view_default_limit_bytes = 64 MiB`, `in_memory_view_default_limit_step_ms = 0`, `in_memory_view_user_limit_step_ms = 0`, `user_views_in_memory_only = false` | Validated by `ExecutionConfig::validate` in [`exec/mod.rs`](../crates/fdb-query/src/exec/mod.rs) | Tracked execution memory budget, spill location (`<db_dir>/tmp_spill` by default), morsel parallelism, and batch sizing. |
| `max_database_bytes` | None | At least 512 pages | Size of all files together, see [A full database](#a-full-database). |

Persisted logical CDC settings live inside `CatalogData` (`CdcConfig`, default `CdcCaptureMode::Auto`) rather than `DbConfig` — inspect via `SHOW CDC CONFIG` / `SHOW CDC OBJECTS` or `Database::cdc_config()` and tune live via `ALTER DATABASE SET CDC` / `ALTER TABLE ... SET CDC RETENTION` / `ALTER MATERIALIZED VIEW ... SET CDC RETENTION` (see [CDC configuration](CDC.md)).

---

## Monitor runtime metrics

### Reading stats from `fdb-sql` and Rust

In `fdb-sql`, `.stats` prints a compact snapshot of database and buffer-pool counters
([`fdb-sql.rs`](../src/bin/fdb-sql.rs)):

```text
page_size: 8192 B | pages_allocated: 5 | tables: 1 | commit_ts: 3 | lsn: 30
buffer_pool: resident=1/512 hits=0 misses=1 inplace_mutations=0 cow_clones=0 evictions=0
```

Embedded Rust applications inspect the full telemetry surface through [`Database`](../src/db/mod.rs),
[`SqlSession`](../src/sql/mod.rs), and [`SpillManager`](../crates/fdb-query/src/exec/spill/manager.rs):

| Entry point | Return type | Scope |
| --- | --- | --- |
| `Database::stats()` | [`DatabaseStats`](../src/db/mod.rs) | Database high-water marks, `BufferPoolStats`, MVCC visibility fast/slow counts, `HintSweeperStats`, `WalStats`, `CdcStats`, `ViewRecoveryStats` (what this open did for the views), `ViewCheckpointStats`, `ViewTtlStats` (views deleted because nobody used them), `StatisticsStats` (what the planner is told about tables), and `InMemoryViewStats`. |
| `Database::view_memory_stats(name)` | [`ViewMemoryStats`](../src/dbsp/view.rs) | Limit, current and peak memory of one in-memory view, and the commit at which it was evicted. |
| `Database::wal_stats()` | [`WalStats`](../src/wal/manager.rs) | WAL append volume, write flushes, group-commit sync epochs, piggybacking, and sync errors. |
| `Database::cdc_stats()` | [`CdcStats`](../src/cdc/mod.rs) | Retained `.clog` segments/bytes, watermark floors, GC deletions/unlink failures, and degradation flags. |
| `Database::view_cdc_stats(name)` | `Option<ViewCdcStats>` ([`view_log/mod.rs`](../src/cdc/view_log/mod.rs)) | Lag, retained output, repairs and failures of one durably subscribed view. |
| `Database::cdc_degradation()` | `Option<CdcDegradation>` ([`cdc/mod.rs`](../src/cdc/mod.rs)) | First degradation reason, `at_commit_ts`, and whether it is `retryable`. |
| `Database::hint_sweeper_stats()` | [`HintSweeperStats`](../src/mvcc/hint_sweeper.rs) | Pages inspected/hinted by source (quiet read, vacuum, background, explicit) and skipped busy pages. |
| `Database::last_recovery()` | `Option<&RecoveryResult>` ([`recovery.rs`](../src/wal/recovery.rs)) | Crash-recovery summary from `Database::open` (`replayed_records`, `undone_txns`, `truncated_corrupt_tail`, recovered watermarks). `None` for a newly created database. |
| `Database::spill_manager()` | `&Arc<SpillManager>` ([`manager.rs`](../crates/fdb-query/src/exec/spill/manager.rs)) | Process-lifetime spill telemetry: `active_file_count()`, `total_files_created()`, `total_bytes_spilled()`, and `dir()`. |
| `SqlSession::last_exec_stats()` | `ExecutionStats` ([`exec/mod.rs`](../crates/fdb-query/src/exec/mod.rs)) | Per-query `rows_scanned`, `batches_processed`, `pipelines_executed`, `peak_memory_bytes`, `bytes_spilled`, `spill_files_created`, and the recursion counters (`recursive_rounds`, `recursive_frontier_rows`, `recursive_max_frontier_rows`, `recursive_invariant_builds`, `recursive_inlj_rounds`, `recursive_hash_rounds`). `EXPLAIN ANALYZE` prints them with per-pipeline rows, time, spill and peak memory. |
| `SqlBatchStream::progress()`, `CancelToken::progress()` | `Option<RecursionProgress>` ([`exec/telemetry.rs`](../crates/fdb-query/src/exec/telemetry.rs)) | The running recursion's CTE name, completed rounds, current frontier rows and cumulative rows, updated after every round. |

### Interpreting key operational signals

| Subsystem | Signal(s) | How to read it |
| --- | --- | --- |
| **Buffer pool** (`BufferPoolStats`) | `resident_pages` / `capacity_pages`, `hits`, `misses`, `evictions` | Compare deltas across fixed intervals. Rising `misses` and `evictions` while `resident_pages == capacity_pages` indicates working-set thrashing. Sequential OLAP scans use the `BulkScan` reuse ring (`max(capacity_pages / 8, 2)` frames) to avoid evicting hot OLTP pages. |
| **Writes to `data.pax`** (`DatabaseStats`) | `data_bytes_written` | Counts a page each time it is written. If it grows far faster than `size.data_bytes`, the same pages are evicted and written again and again, as when many rows with random keys are inserted one by one into a table whose index is larger than the buffer pool. A larger `buffer_pool_pages` helps. `CREATE INDEX` sorts its entries, so it writes only a few times the size of the index. |
| **Buffer pool CoW** (`BufferPoolStats`) | `inplace_mutations`, `cow_clones`, `arrow_snapshots` | `inplace_mutations` are zero-copy writes on uniquely held frames; `cow_clones` occur when a writer mutates a frame currently pinned by an active Arrow scan snapshot. Compare the ratio `cow_clones / (inplace_mutations + cow_clones)` during HTAP overlap. |
| **MVCC visibility** (`DatabaseStats`) | `visibility_fast_path_hits`, `visibility_slow_path_scans` | Fast-path hits take the $O(N/64)$ bitmap shortcut when all occupied slots have `xmin_committed_hint` set, `active_delete_cnt == 0`, and `max_commit_ts <= snapshot.read_ts`. Persistently high slow-path scans mean pages either have unhinted writes or unvacuumed `active_delete_cnt > 0`. |
| **Hint sweeper** (`HintSweeperStats`) | `pages_hinted`, `slots_hinted`, `bg_pages_hinted`, `quiet_read_pages_hinted`, `vacuum_pages_hinted`, `skipped_busy_pages` | Rising `skipped_busy_pages` means pages are under active write contention or shared with Arrow snapshots (the sweeper skips them rather than forcing a CoW clone). |
| **Statistics for the planner** (`StatisticsStats`) | `samples_by_statements`, `samples_by_thread`, `editions`, `failures`, `last_error` | Statements only take the first sample of a table. The thread `fdb-statistics` takes the others, apart from those of `refresh_statistics`, which are in `samples_by_refresh`. If `samples_by_statements` keeps rising, tables are joined or grouped so rarely that their samples are removed in between. With each new edition of a table, the planner may choose another plan. A failed check costs nothing but older estimates |
| **WAL & group commit** (`WalStats`) | `records_appended`, `bytes_written`, `sync_epochs`, `synced_commits`, `max_commits_per_sync`, `piggybacked_waiters`, `fast_path_syncs`, `sync_epoch_errors` | `synced_commits / sync_epochs` measures group-commit batching efficiency. Any increment in `sync_epoch_errors` indicates disk/filesystem durability failures during `write_all` or `fdatasync`. |
| **CDC log** (`CdcStats`) | `segments`, `bytes_retained`, `min_available_commit_ts`, `min_pinned_commit_ts`, `segments_gc_unlink_failures`, `degraded`, `degraded_retryable` | `min_pinned_commit_ts == None` means nothing pins history (sealed segments are GC-eligible immediately after flush). `segments_gc_unlink_failures > 0` means files were dropped from the manifest but could not be unlinked on disk. `degraded_retryable == true` keeps `wal.log` un-truncated across checkpoints until reopen heals the stream. |
| **View replication** (`ViewCdcStats`) | `applied_commit_ts - durable_commit_ts`, `durable_commit_ts - min_acked_commit_ts`, `retained_bytes`, `last_error`, `queue_overflows`, `expired_slots` | The first difference is the lag of the writer, the second that of the slowest consumer. `last_error` records the last failed writer step until a step succeeds. Checkpoints can fail while output is stalled. Rising `queue_overflows` can indicate slow writes, large deltas or contention for the shared queue budget. |
| **Query execution** (`ExecutionStats`) | `peak_memory_bytes`, `bytes_spilled`, `spill_files_created` | Non-zero `bytes_spilled` means a sort, hash aggregation, hash join, or window operator crossed `memory_limit_bytes * spill_trigger_ratio` and wrote temporary `.run` files. Inspect the physical plan with `EXPLAIN`. |

---

## Run maintenance: checkpoint, vacuum, and hint sweeps

### Checkpoint (`CHECKPOINT;` / `Database::checkpoint()`)

`fdb` does **not** run automatic background checkpoints, and dropping `Database` does **not**
trigger a checkpoint ([`db.rs`](../src/db/mod.rs)). Operators and embedded applications must schedule
checkpoints explicitly via:
- SQL: `CHECKPOINT;` (must run outside an explicit `BEGIN ... COMMIT` transaction)
- REPL: `.checkpoint`
- Rust: `Database::checkpoint()` (returns the `Checkpoint` record's `Lsn`) or `Database::checkpoint_with_outcome()` (returns `CheckpointOutcome { lsn, wal_truncated }`)

`Database::checkpoint()` works in two parts. First it syncs `wal.log` and the CDC log, and writes the
changed pages, while commits go on. It repeats this, at most three times, as long as more than 64
pages have changed meanwhile. Then it acquires `checkpoint_gate.write()`, which drains active
mutations and pauses new transactions, DDL, vacuums, and hint sweeps. Only what has changed since is
left to write. The last write of the meta page happens after commits go on again:

```mermaid
flowchart TD
    START["Database::checkpoint()"] --> PRE["Sync wal.log and the active .clog,\nup to 3 times bp.flush_all()\n(commits go on)"]
    PRE --> GATE["Acquire checkpoint_gate.write()\nCheck no incomplete_drop / broken tree"]
    GATE --> CDC["cdc.flush_and_sync()\n(fdatasync active .clog + atomic manifest.current)"]
    CDC --> CAT["persist_catalog() + wal.flush_sync()"]
    CAT --> FLUSH["bp.flush_all()\n(write & fsync all dirty pages to data.pax)"]
    FLUSH --> CHECK{"no_active_txns AND\n!cdc_retryably_degraded?"}
    CHECK -- "Yes" --> RESET["wal.reset_with_checkpoint()\nwrite temp checkpoint WAL with\nCheckpoint + PageImage(META), fsync, atomic rename"]
    CHECK -- "No" --> APPEND["Append Checkpoint + PageImage(META)\nto existing wal.log and wal.flush_sync()\n(WAL is NOT truncated)"]
    RESET --> META["Release checkpoint_gate, then\nwrite PageId(0) MetaPage to data.pax\nand disk.sync()"]
    APPEND --> META
```

Key operational properties verified in [`Database::checkpoint`](../src/db/mod.rs) and
[`WalManager::reset_with_checkpoint`](../src/wal/manager.rs):
- **CDC is synced before WAL truncation.** `cdc.flush_and_sync()` completes before `wal.log` can be
  replaced, and the resulting `cdc_flushed_commit_ts` is stamped into both the `Checkpoint` WAL
  record and `MetaPage`.
- **When WAL truncation is skipped.** If any transaction snapshot is active
  (`oldest_active_read_ts() < next_commit_ts`) or CDC is retryably degraded
  (`cdc.requires_wal_repair()`), checkpoint still flushes dirty pages and
  records a durable `Checkpoint` + `PageImage(META)` in `wal.log`, **without** replacing or
  shrinking `wal.log`.
- **Backup meta page inside WAL.** Even a truncated checkpoint WAL retains two frames:
  `Checkpoint` followed by a full checksummed `PageImage` for `PageId(0)` (`MetaPage`), so recovery
  can restore a torn meta page write.
- **What a new log costs.** The first change of a byte in a leaf since the log began also logs its
  [old value](TRANSACTIONS.md#a-partly-written-leaf). So the log grows faster after a checkpoint than
  later on, mostly with indexes. For each leaf that is at most a little more than the leaf itself.

### Vacuum (`VACUUM;` / `Database::vacuum(table_id)`)

Run `VACUUM <table>;` (one table), `VACUUM;` (all tables), or `Database::vacuum(table_id)` (returns
[`VacuumStats`](../src/btree/mod.rs)).

```text
$ fdb-sql "$db_dir" -c "VACUUM items; CHECKPOINT;"
VACUUM (pages=1, reclaimed=1, compacted=1)
CHECKPOINT (lsn=34)
```

What `Database::vacuum` actually does ([`db.rs`](../src/db/mod.rs), [`btree/mod.rs`](../src/btree/mod.rs)):
1. Works in batches of at most 16 leaves or about 1 ms. After each it releases all locks, so commits,
   DDL and checkpoints get in between. `DROP TABLE` ends a vacuum of that table.
2. Looks up for each leaf which timestamps are being read. A long-lived read transaction or unconsumed
   `SqlBatchStream` keeps the version of each row that it sees. Versions that were created and replaced
   after it began [are removed](TRANSACTIONS.md#which-versions-are-dead), like those from before.
3. Visits every `PaxLeaf` under `table.smo_lock.write()`. A leaf is compacted and logged as a single
   `WalRecord::LeafCompaction` if **any** of the following holds:
   - At least one dead slot is reclaimable (`reclaimed > 0`),
   - At least one aborted `xmax` can be cleared (`aborted_xmax_cleared > 0`),
   - Reclaimable varlen heap bytes reach `page_size / 8` (`heap_dead_bytes >= page_size / 8`), or
   - The leaf has an older schema (`leaf.num_columns() < schema.columns.len()` after `ALTER TABLE ADD COLUMN`) and its rows fit in one page with the added columns,
     and no added column has a default that needs overflow pages.
4. Compaction frees abandoned overflow chains (enumerating every page of each chain in the
   `LeafCompaction` WAL record and pushing them onto the `data.pax` free list), adaptively resizes
   `slot_capacity` (`N`) to observed average varlen size, and stamps exact `xmin_committed_hint`
   bits and `max_commit_ts`. Leaves that do not need compaction still receive in-place hint stamps.
5. Takes empty leaves out of the tree and puts them on the free list, where every table can use them
   (`pages_freed`). One `WalRecord::TreeUnlink` describes this for all adjacent leaves with the same
   parent. The leaf for new rows always stays. The first leaf below an internal page stays too, unless
   it is the only one. Then the internal page is freed with it, which may take a second `VACUUM`.
6. For each secondary index on the table, vacuum reads up to 256 entries at a time without holding an
   exclusive lock, then re-verifies and prunes the dead ones under
   `table.index_maintenance_lock.write()`, and lets indexed OLTP writers in before it goes on.
   It frees empty leaves too, up to 16 adjacent ones with one `WalRecord::IndexTreeUnlink`, together
   with internal pages that lead nowhere else. The leaf after them takes over their keys. So the last
   leaf below an internal page stays, unless all of them are empty.
7. **What `VACUUM` does not do:**
   - It does **not** merge leaves that have a few rows or index entries left, or shrink
     `data.pax` on disk. The internal table that stores the positions of ingest streams is an exception. The engine
     vacuums it on first use and after every 100,000 changes, and frees all pages but one if the
     remaining rows fit in it. They do for a few hundred streams with short names. The table of users
     and rights is vacuumed when the database opens.
   - It does **not** compact dead bytes inside `IndexLeaf` pages immediately (pruned index keys add
     to `IndexLeaf::dead_bytes`, which is reclaimed when that index leaf next compacts or splits).
   - It is **completely decoupled from CDC retention**: lagging CDC slots never block `VACUUM`, and
     `VACUUM` never truncates `<db_dir>/cdc/`.

**In steps.** `Database::vacuum_step(table_id, max_pages)` cleans at most `max_pages` leaves, or a few
groups of index entries, and remembers where it stopped. The next call goes on from there, until
`VacuumStep::done`. So an application can vacuum while it is idle and stop at any time. The position
is kept in memory only. After a reopen, the next step starts from the beginning.

**How long commits wait.** Checkpoints and vacuums sync `wal.log`, and a commit that wants to write to
it can have to wait for that. So the longest wait depends on the disk. With 1,000,000 changed rows, it
was often below 10 ms for a checkpoint and mostly 7 to 50 ms for a vacuum on the test computer. If the
disk stalls, commits wait for as long as it does.

**While an index is built.** `CREATE INDEX` lets commits go on. `wal.log` holds the new pages of the
index: 87 to 263 MiB for 3,000,000 to 4,000,000 rows and one `BIGINT` column on the test computer, or
30 to 70 bytes per row. Longer keys need more, and so do the commits that go on meanwhile. A checkpoint
starts a new log also during a build, so make some if the log must stay small.

The build sorts its entries in portions and uses up to 64 MiB of memory for them, in addition to the
buffer pool. A larger index needs more portions, and each goes through the whole index. With random
keys, 10,000,000 rows and the default buffer pool, 1.2 GiB were written to `data.pax` in about 36 s.

Commits that wait for `wal.log` compete with these writes. On the test computer, the longest of the 50
commits per second waited for 0.3 to 0.5 s during this build, and 5 to 9 of 1,700 for more than
0.1 s. The first checkpoint after it syncs `data.pax` in one go. That took 0.8 to 0.9 s, and one commit
waited for 0.6 s. With 1,000,000 rows, no commit waited for more than 60 ms. A slower or busier disk
makes all of this longer, so create large indexes while the application is idle if it cannot wait.

**If a build is cancelled,** it ends within a few milliseconds. The pages of a large index are then
still in use until the next `CHECKPOINT` or `CREATE INDEX` gives them back.

### Explicit hint sweeping

The background hint sweeper (`HintSweeper` in [`hint_sweeper.rs`](../src/mvcc/hint_sweeper.rs)) and
quiet-read stamping warm `xmin_committed_hint` automatically. After a large bulk load (or if the
background sweeper is disabled), you can synchronously warm hints across one table or all tables
with `Database::sweep_hints(table_id)` or `Database::sweep_all_hints()` without writing WAL records.

---

## Plan disk space

An `fdb` database directory contains five storage areas with distinct growth and reclamation rules.

| Path | Durable? | Growth driver | Reclamation / Shrink behavior |
| --- | --- | --- | --- |
| `data.pax` | Yes | Allocated pages (`MetaPage`, `CatalogPage`, `PaxLeaf`, `BTreeInternal`, `IndexLeaf`, `IndexInternal`, `Overflow`). File size is `next_page_id * page_size`. | **Never shrinks on disk.** [`DiskManager`](../src/storage/disk.rs) never truncates `data.pax`. Freed pages (`DROP TABLE`, `DROP INDEX`, empty leaves freed by `VACUUM`, and abandoned `Overflow` chains freed by `LeafCompaction` / `VACUUM`) are linked onto `free_list_head` (`PageType::Free`) and reused by future `allocate_page()` calls. |
| `wal.log` | Yes | Every write mutation, full `PageImage` on splits/compactions/catalog updates, `LogicalDeltaChunk`s when CDC recording is armed, and `TxnCommit`/`TxnAbort`/`Checkpoint` frames. | Replaced (shrunk to 2 frames: `Checkpoint` + `PageImage(META)`) **only** when `Database::checkpoint()` runs with no active transactions and `!cdc_retryably_degraded`. While replacing, `wal.checkpoint.<pid>.<id>` briefly exists alongside `wal.log` before atomic rename. Opening a database also replaces it, by a copy, so for a moment it needs the space twice. Without that space, the log is written in place. |
| `cdc/` (`seg_*.clog`, `manifest.current`) | Yes | Committed logical Z-set deltas + selective DDL events only for tables enabled by persisted `CatalogData::cdc_config`, active durable base slots, or non-constant materialized views (default `CdcCaptureMode::Auto` records nothing when unused). Segments rotate at `segment_size_bytes` (default 64 MiB). | 4-tier per-table retention (`max_retention_bytes` > `max_retention_secs` > active consumer pins > `min_retention_secs` for enabled tables). Newly disabled tables (such as after `DROP MATERIALIZED VIEW`) reclaim sealed segments immediately via O(1) whole-segment unlink or off-lock mixed-segment compaction. |
| `views/` | Yes | One checkpoint per materialized view: its output and all operator state, about the size of that state after compaction. | The files of the previous checkpoint are deleted once a new one is current, so both exist for a moment. `DROP MATERIALIZED VIEW` deletes the directory and automatically disables unshared base-table CDC. Files still being read go when the reader closes. With [durable view subscriptions](CDC.md#durable-view-subscriptions) also `v_<id>/cdc/`, governed independently per view by `min_retention_secs`, `max_retention_secs`, and `max_retention_bytes` (default 4 GiB). |
| `tmp_spill/` (or `<exec.spill_dir>/fdb-spill-<hash>/`) | No | Queries whose sort, hash join, hash aggregate, or window operator exceeds `memory_limit_bytes * spill_trigger_ratio`. Files named `q_<query_id>_<seq>.run`. | Created lazily on first spill (Unix mode `0700` dir, `0600` files, locked via `.fdb-spill.lock`). Unlinked immediately when the last `Arc<SpillFile>` drops (including on early `LIMIT`, cancel, error, or panic). After a cancellation, a short-lived thread, `fdb-spill-close`, closes the file, because that can take seconds on a busy disk. Its space then becomes free a little later. Crash orphans are swept on next `Database::open`. Never `fsync`ed. |
| `fdb.lock` | No | 0-byte advisory exclusive lock file. | Remains on disk (0 bytes) after clean close. Never delete it while a process may hold it. |

**File modes.** On Unix, `fdb` creates files with mode `0600` and directories with `0700`, whatever the umask is, including missing directories above the database. Existing files and directories keep their modes. If you share a database with a group, the files that a checkpoint or a new manifest replaces (`wal.log`, `manifest.current`, `generation.floor`) take over the mode of the old file, but **new files, such as the next segment of the log, are private again**.

### A full database

`DbConfig::max_database_bytes` limits the size of all files of a database together: `data.pax`,
`wal.log`, `cdc/`, `views/` and temporary files, also those in `exec.spill_dir`. It is off by default.
`DatabaseStats::size` always has the size of each of them, how much of `data.pax` is free, and
`writable_bytes` (`limit_bytes` minus the reserve, the normal write admission ceiling). For that,
`Database::stats()` looks at the files, so call it from time to time and not for every statement.

A part of the limit is the **reserve**: a tenth, but at least 128 pages. It keeps the database usable
once it is full:

| Used | What still works |
| --- | --- |
| Up to the limit less the reserve | Everything |
| Up to half of the reserve more | Only `wal.log` grows. Writes work if they find room in free pages, and are not recorded for a slot or a view |
| The rest, except for the last 16 pages | `DELETE`, `DROP`, `TRUNCATE`, `VACUUM`, `CHECKPOINT`, `ROLLBACK`, and changes of users and rights |
| The last 16 pages | `CHECKPOINT` |

Everything else fails with `Error::DatabaseFull`. Reading always works, unless a query needs temporary
files. `UPDATE` is a write like `INSERT`, because it adds a row version. A transaction that was refused
can only be rolled back. One that wrote all its rows can commit: it has set aside the room for that.
Only a `REFRESH SYNC` view that has to write temporary files can still make the commit fail.

**The way out.** Do this until there is enough room:

1. **Delete rows**, or drop or truncate tables. The log has to hold what a `DELETE` does. If one is
   refused, delete fewer rows at a time, and run `CHECKPOINT` in between.
2. **Run `VACUUM`.** It turns deleted rows into free pages. `data.pax` never shrinks, so the database is
   as large as before, but `size.free_data_bytes` grows. End old transactions first, because they still
   see the deleted rows.
3. **Run `CHECKPOINT`.** It empties `wal.log`, but only if no transaction is active and no index is
   being built.

Not everything goes away like this:

| What is large | What helps |
| --- | --- |
| `size.cdc_bytes`, because of a slot | Read and acknowledge its changes, or drop the slot. Then run `CHECKPOINT`. A deleted row is a change too: with a slot, `DELETE` works only up to half of the reserve |
| `size.cdc_bytes`, because of a view | Run `CHECKPOINT`, which saves the view. This writes its whole contents once more before the old files go |
| `size.view_bytes`, because of a slot of a view | As for other slots |
| `size.view_bytes` and `size.temporary_bytes`, because of a view | Delete rows that it reads. If it has no room to follow, use `DROP MATERIALIZED VIEW`, and create it again later. There is always room for that |
| `size.temporary_bytes`, otherwise | End queries, and sessions with temporary tables |

- **`CHECKPOINT` succeeds even if a view cannot be saved** for lack of room. The view keeps its last
  checkpoint, and `cdc/` what came after it. `DatabaseStats::view_checkpoints` has the error.
- **A `REFRESH ASYNC` view waits** and goes on by itself when there is room. The same holds for the
  output of a view for its slots, and for [subscriptions](RUST_API.md#copying-tables-of-another-database-ingestsubscriberrs) to other databases.
- **Opening is never refused.** A limit below the current size is allowed. If only the reserve is left,
  or not even that, open the database with a higher limit, make room, and lower it again.
- **Choose the limit so that the disk has at least that much.** It does not reserve disk space. Past
  transactions take no room: a checkpoint [forgets](TRANSACTIONS.md#how-transactions-are-forgotten) them.
- **It is one limit for all users.** One user can use up the room of the others. To them the error only
  says that the database is full, not how full.

### Sizing notes to watch

- **Variable-length overflow threshold:** Any `VarChar`/`VarBytes` value longer than `page_size / 8`
  (1024 B on 8 KiB pages, 4096 B on 32 KiB pages, 8192 B on 64 KiB pages) is stored in chained
  `Overflow` pages (`page_size - 40` payload bytes per page; [`varlen.rs`](../src/page/varlen.rs)).
  The values of a row together keep at most a quarter of a page in the leaf, and less if the table
  has very many columns. If they have more, the longest of them go to `Overflow` pages too.
  Values `<= 12` bytes live inline inside the 16-byte Arrow `ByteView` slot (`VarSlot`) with zero
  heap usage.
- **Unbounded WAL growth without checkpoints:** Because there is no background checkpointer, a
  write-heavy workload that never calls `checkpoint()` — or always holds an open read snapshot /
  unconsumed `SqlBatchStream` during checkpoints — will grow `wal.log` without bound and lengthen
  crash recovery time.
- **CDC unlink failures:** If `CdcStats::segments_gc_unlink_failures > 0`, GC removed segments from
  `manifest.current` but `remove_file` failed (e.g., filesystem permissions or read-only remount).
  Those `.clog` files remain on disk until cleaned up or reopened.
- **Relocating a database with custom `exec.spill_dir`:** When `exec.spill_dir` is set, the child
  namespace name `fdb-spill-<16-hex-fnv1a>` is derived from the **canonical path** of `<db_dir>`
  ([`manager.rs`](../crates/fdb-query/src/exec/spill/manager.rs)). Moving `<db_dir>` creates a new namespace under
  `exec.spill_dir` on the next spill and leaves the old `fdb-spill-<hash>` directory behind.

---

## Backup, copy, and restore safely

`fdb` does **not** provide a built-in online hot-backup API. Only the procedures below are
guaranteed safe by the current implementation in [`db.rs`](../src/db/mod.rs),
[`disk.rs`](../src/storage/disk.rs), [`wal/manager.rs`](../src/wal/manager.rs), and
[`cdc/log.rs`](../src/cdc/log.rs).

### Safe backup procedure (quiescent cold copy)

```mermaid
flowchart LR
    A["1. Drain active txns\nand SQL streams"] --> B["2. Run CHECKPOINT;\nverify !cdc.degraded_retryable"]
    B --> C["3. Drop all Database handles\n(close process / sessions)"]
    C --> D["4. Copy data.pax, wal.log,\nand cdc/ to backup target"]
    D --> E["5. Run pax-inspect verify\non the backup copy"]
```

1. Finish all active transactions, `OwnedTransaction`s, and `SqlBatchStream`s so `checkpoint()` can
   replace `wal.log` cleanly.
2. Run `CHECKPOINT;` (or `Database::checkpoint()`). Confirm `cdc_stats().degraded_retryable` is
   `false`.
3. Close the database completely: exit `fdb-sql`, or drop every `Arc<Database>` (including all
   `SqlSession`s and `OwnedTransaction`s). Dropping the last `Database` stops the `HintSweeper`
   and statistics threads, signals `CdcLog::close()`, and releases the advisory lock on `fdb.lock`.
4. Copy `data.pax`, `wal.log`, and `cdc/` (if present) into the backup destination. Exclude
   `tmp_spill/` (ephemeral) and `fdb.lock` (optional; copying a 0-byte `fdb.lock` is harmless once
   the source process is closed).
5. Verify the backup copy with `pax-inspect <backup_dir> verify`.

### Atomic filesystem snapshots (crash-consistent backup)

If your storage layer supports **atomic, single-instant snapshots** across the entire `<db_dir>`
volume (for example, ZFS/Btrfs/LVM snapshots) and `sync_on_commit = true`:
- A snapshot captures a crash-consistent point in time equivalent to sudden power loss.
- **Before serving or inspecting** a restored snapshot, open it once with `Database::open` (or
  `fdb-sql`) so WAL recovery replays committed frames, rolls back in-flight transactions, drops
  any torn WAL or `.clog` tail, and projects any unprojected WAL logical tail into `cdc/`.
- Then run `CHECKPOINT;`, close the handle, and run `pax-inspect <restored_dir> verify`.
- Note: if `sync_on_commit = false`, commits still sitting only in the OS page cache at snapshot
  time may be missing.

### What is NOT safe

| Unsafe action | Why it fails or corrupts |
| --- | --- |
| Running `cp`, `rsync`, or `tar` on `<db_dir>` while a writable `Database` handle is open | Multi-file copy is non-atomic: pages in `data.pax`, frames in `wal.log`, and segments/manifest in `cdc/` can be read at mismatched instants, or a page write in `data.pax` can be torn mid-page. |
| Backing up `data.pax` without `wal.log` (unless cleanly checkpointed and closed) | Dirty pages in the buffer pool and recent commits may exist only in `wal.log`. Even after a crash during a checkpoint write, the backup `MetaPage` image lives in `wal.log`. |
| Backing up `data.pax` + `wal.log` without `cdc/` when durable CDC slots exist | Slot watermarks (`acked_commit_ts`) and retained `.clog` segments live in `cdc/manifest.current` and `cdc/seg_*.clog`. Omitting `cdc/` loses all slot definitions and historical deltas prior to the WAL tail. |
| Deleting `fdb.lock` while a process has the database open | Removing the file unlinks the locked inode; a second `Database::open` creates a brand-new `fdb.lock`, acquires its own lock on the new inode, and opens the same `data.pax`/`wal.log` concurrently, causing corruption. |
| Editing or copying `tmp_spill/` as durable state | Spill files are never `fsync`ed, are unlinked on drop, and are swept by `Database::open`. |

---

## Inspect on-disk files with `pax-inspect`

`pax-inspect` ([`src/bin/pax-inspect.rs`](../src/bin/pax-inspect.rs)) is a strictly **read-only**
on-disk inspection and integrity verification CLI.

Important operational notes:
- `pax-inspect` opens `data.pax`, `wal.log`, and `cdc/` read-only and **does not acquire
  `fdb.lock`**. Always inspect a quiescent, checkpointed directory when checking steady-state
  integrity; inspecting an open writable database may observe unflushed buffer-pool state or
  in-progress writes.
- Exit status is `0` on success and non-zero (`1` on usage/CLI/returned `fdb::Error`, or panic exit
  status on structural invariant assertions in `verify`).
- Usage:
  ```text
  pax-inspect <db_dir> summary
  pax-inspect <db_dir> verify
  pax-inspect <db_dir> tree <table_or_index_name>
  pax-inspect <db_dir> page <page_id>
  pax-inspect <db_dir> wal
  ```

All sample outputs below were captured against a real 8 KiB-page scratch database populated with:

```sql
CREATE TABLE items (
    id INT NOT NULL PRIMARY KEY,
    category VARCHAR NOT NULL,
    price INT,
    note VARCHAR
);
CREATE INDEX idx_cat_price ON items (category, price);
INSERT INTO items VALUES
    (1, 'book', 10, 'short'),
    (2, 'book', 20, 'hardcover-edition-2026'),
    (3, 'game', 45, NULL),
    (4, 'tool', 30, 'precision-screwdriver-set');
UPDATE items SET price = 25 WHERE id = 2;
CHECKPOINT;
```

### `pax-inspect <db_dir> summary`

Reads `MetaPage` (`PageId(0)`) and `CatalogPage` (`PageId(1)`), then walks every table and
secondary index B+ tree to report format version, database ID, page size, allocation/free-list
state, checkpoint and CDC watermarks, subscriptions to other databases with the owners of their
tables, users and their rights as of the last checkpoint, creators of tables and views, schemas, tree heights, and leaf fill factors.

```text
=== fdb Database Summary: /path/to/demo_db ===
Format Version   : 1
Database ID      : 4f0cdd32fdd4872e82fa0a54ee54776c
Page Size        : 8192 bytes
Pages on Disk    : 5 (next_page_id=5)
Free List Head   : 0
Free Pages       : 0
Checkpoint LSN   : 30
Next TxnId       : 3
Next Commit TS   : 4
Next View Id     : 1
CDC Flushed TS   : 3
Tables           : 1
Indexes          : 2
Views            : 0
Ordinary views   : 0
View triggers    : 0
Subscriptions    : 0
CDC Config       : capture=AllTables ...

  Table 'items' (id=1, schema_v=1, root=Page 2, height=1)
    Nodes: 0 internal, 1 PAX leaves | Occupied slots: 5/62 (8.1% fill)
    col[0]: id INT32 NOT NULL
    col[1]: category VARCHAR NOT NULL
    col[2]: price INT32 NULL
    col[3]: note VARCHAR NULL
    index 'items_pkey' (PRIMARY KEY, id=1, cols=(id), root=Page 3, height=1, internal=0, leaves=1, entries=4)
    index 'idx_cat_price' (INDEX, id=2, cols=(category, price), root=Page 4, height=1, internal=0, leaves=1, entries=5)
```

Notice how the unvacuumed `UPDATE` on `id = 2` produces `5` occupied PAX slots (4 live + 1
superseded version) and `5` entries in `idx_cat_price` (old price `20` + new price `25`), while
`items_pkey` stays at `4` entries because `id` did not change.

### `pax-inspect <db_dir> tree <name>`

Accepts **either a table name or a secondary index name** (tables are searched first, then indexes;
an unknown name returns `Error::TableNotFound`). Recursively prints every internal and leaf node
with its page ID, occupancy, heap/free/dead bytes, fence keys / `high_key`, and sibling links.

Clustered table tree (`pax-inspect <db_dir> tree items`):

```text
=== B+ Tree for table 'items' (root=Page 2) ===
[PaxLeaf Page 2 | slots=5/62 | heap_used=69B free=3931B dead=0B | fence=[0, 18446744073709551615) | prev=0 next=0]
```

Secondary index tree (`pax-inspect <db_dir> tree idx_cat_price`):

```text
=== Secondary Index B+ Tree for 'idx_cat_price' (root=Page 4) ===
[IndexLeaf Page 4 | index_id=2 | entries=5 | free=8008B dead=0B | prev=0 next=0 | high_key=+inf]
```

### `pax-inspect <db_dir> page <page_id>`

Reads raw page bytes (`DiskManager::read_page_raw`), checks CRC32C without aborting on mismatch
(printing `OK` or `INVALID CRC32C`), prints the common `PageHeader`, and decodes type-specific
details. If `<page_id>` is omitted or non-numeric, it defaults to `0` (`PageId::META`).

| `PageType` | Output printed by `page <page_id>` |
| --- | --- |
| `Meta`, `Catalog` | Common header + CRC status only (`LSN`, `table_id`, `schema_version`, `flags`). |
| `PaxLeaf` | Full box summary (slot capacity `N`, occupied count, column count, fences, sibling links, heap lower/upper/free/used/dead, overflow refs, MVCC `active_deletes`, `max_commit_ts`, `xmin_hinted`), 16-byte aligned Column Directory, Arrow `ByteView` tier breakdown (`inline`, `heap(buf0)`, `overflow`), and up to 10 sample occupied slots. |
| `BTreeInternal` | `level`, `keys`, `leftmost`, `fence`, and up to 16 `(key -> child)` entries. |
| `IndexInternal` | `index_id`, `level`, `keys`, `leftmost`, `free`, `high_key`, and up to 16 `(key_len -> child)` entries. |
| `IndexLeaf` | `index_id`, `entries`, `prev`, `next`, `free`, `dead`, `high_key`, and up to 16 `(key_len, row_id)` entries. |
| `Overflow` | `next_page` and `data_len`. |
| `Free` | `next_free` page pointer. |

Sample output for `Meta` (`page 0`):

```text
=== Page 0 (Meta) | CRC32C: OK ===
LSN=30 | table_id=0 | schema_version=1 | flags=0x0000
```

Sample output for `PaxLeaf` (`page 2`, before `VACUUM`):

```text
=== Page 2 (PaxLeaf) | CRC32C: OK ===
LSN=24 | table_id=1 | schema_version=1 | flags=0x0000
┌──────────────────────────────────────────────────────────┐
│ PAX Leaf: N=62    occupied=5     cols=4                    │
│ Fence: [0, 18446744073709551615) | prev=0 next=0  │
│ Heap: lower=4192 upper=8123 free=3931B used=69B dead=0B ovf_refs=0 │
│ MVCC: active_deletes=1 max_commit_ts=0 xmin_hinted=0/5 │
├──────────────────────────────────────────────────────────┤
│ Column Directory (16-byte Arrow aligned):                │
│   [0] id (INT32)               val_off=1696   valid_bm_off=0      │
│   [1] category (VARCHAR)       val_off=1952   valid_bm_off=0      │
│   [2] price (INT32)            val_off=2944   valid_bm_off=176    │
│   [3] note (VARCHAR)           val_off=3200   valid_bm_off=192    │
└──────────────────────────────────────────────────────────┘
Arrow ByteView Breakdown: inline(<=12B)=6, heap(buf0)=3, overflow=0
Sample occupied slots (up to 10):
  slot[0]: row_id=1 xmin=1 xmax=0 => [Int32(1), VarChar("book"), Int32(10), VarChar("short")]
  slot[1]: row_id=2 xmin=1 xmax=2 => [Int32(2), VarChar("book"), Int32(20), VarChar("hardcover-edition-2026")]
  slot[2]: row_id=3 xmin=1 xmax=0 => [Int32(3), VarChar("game"), Int32(45), Null]
  slot[3]: row_id=4 xmin=1 xmax=0 => [Int32(4), VarChar("tool"), Int32(30), VarChar("precision-screwdriver-set")]
  slot[4]: row_id=2 xmin=2 xmax=0 => [Int32(2), VarChar("book"), Int32(25), VarChar("hardcover-edition-2026")]
```

After running `VACUUM items; CHECKPOINT;`, inspecting the same `page 2` shows adaptive capacity
resizing (`N=62` -> `N=107`), dead slot reclamation (`occupied=4`, `active_deletes=0`), and exact
hint stamping (`max_commit_ts=3`, `xmin_hinted=4/4`):

```text
=== Page 2 (PaxLeaf) | CRC32C: OK ===
LSN=31 | table_id=1 | schema_version=1 | flags=0x0000
┌──────────────────────────────────────────────────────────┐
│ PAX Leaf: N=107   occupied=4     cols=4                    │
│ Fence: [0, 18446744073709551615) | prev=0 next=0  │
│ Heap: lower=7088 upper=8145 free=1057B used=47B dead=0B ovf_refs=0 │
│ MVCC: active_deletes=0 max_commit_ts=3 xmin_hinted=4/4 │
├──────────────────────────────────────────────────────────┤
│ Column Directory (16-byte Arrow aligned):                │
│   [0] id (INT32)               val_off=2800   valid_bm_off=0      │
│   [1] category (VARCHAR)       val_off=3232   valid_bm_off=0      │
│   [2] price (INT32)            val_off=4944   valid_bm_off=176    │
│   [3] note (VARCHAR)           val_off=5376   valid_bm_off=192    │
└──────────────────────────────────────────────────────────┘
Arrow ByteView Breakdown: inline(<=12B)=5, heap(buf0)=2, overflow=0
Sample occupied slots (up to 10):
  slot[0]: row_id=1 xmin=1 xmax=0 => [Int32(1), VarChar("book"), Int32(10), VarChar("short")]
  slot[1]: row_id=3 xmin=1 xmax=0 => [Int32(3), VarChar("game"), Int32(45), Null]
  slot[2]: row_id=4 xmin=1 xmax=0 => [Int32(4), VarChar("tool"), Int32(30), VarChar("precision-screwdriver-set")]
  slot[3]: row_id=2 xmin=2 xmax=0 => [Int32(2), VarChar("book"), Int32(25), VarChar("hardcover-edition-2026")]
```

Sample output for `IndexLeaf` (`page 4`, before `VACUUM`):

```text
=== Page 4 (IndexLeaf) | CRC32C: OK ===
LSN=25 | table_id=1 | schema_version=0 | flags=0x0000
IndexLeaf: index_id=2 entries=5 prev=0 next=0 free=8008B dead=0B high_key=+inf
  entry[0]: key_len=20B row_id=1
  entry[1]: key_len=20B row_id=2
  entry[2]: key_len=20B row_id=2
  entry[3]: key_len=20B row_id=3
  entry[4]: key_len=20B row_id=4
```

### `pax-inspect <db_dir> wal`

Decodes `wal.log` sequentially via `WalManager::inspect_file` without modifying it, printing each
valid frame's `LSN`, `txn`, and `type`, plus `[TAIL WARNING] offset <off>: <msg>` if a torn or
corrupt tail exists.

Before `CHECKPOINT;`:

```text
=== WAL Dump: /path/to/demo_db/wal.log (27 valid frames) ===
  LSN=1      txn=0     type=PageImage
  LSN=2      txn=0     type=IndexBuildBegin
  LSN=3      txn=0     type=PageImage
  LSN=4      txn=0     type=LogicalDdl
  LSN=5      txn=0     type=PageImage
  LSN=6      txn=0     type=IndexBuildBegin
  LSN=7      txn=0     type=PageImage
  LSN=8      txn=0     type=PageImage
  LSN=9      txn=1     type=InsertSlot
  LSN=10     txn=0     type=IndexInsert
  LSN=11     txn=0     type=IndexInsert
  LSN=12     txn=1     type=InsertSlot
  LSN=13     txn=0     type=IndexInsert
  LSN=14     txn=0     type=IndexInsert
  LSN=15     txn=1     type=InsertSlot
  LSN=16     txn=0     type=IndexInsert
  LSN=17     txn=0     type=IndexInsert
  LSN=18     txn=1     type=InsertSlot
  LSN=19     txn=0     type=IndexInsert
  LSN=20     txn=0     type=IndexInsert
  LSN=21     txn=1     type=LogicalDeltaChunk
  LSN=22     txn=1     type=TxnCommit
  LSN=23     txn=2     type=MarkDeleted
  LSN=24     txn=2     type=InsertSlot
  LSN=25     txn=0     type=IndexInsert
  LSN=26     txn=2     type=LogicalDeltaChunk
  LSN=27     txn=2     type=TxnCommit
```

After `CHECKPOINT;` (with no active transactions, WAL is atomically replaced by 2 frames):

```text
=== WAL Dump: /path/to/demo_db/wal.log (2 valid frames) ===
  LSN=29     txn=0     type=Checkpoint
  LSN=30     txn=0     type=PageImage
```

### `pax-inspect <db_dir> verify`

Runs six read-only verification passes across `data.pax`, `wal.log`, and `cdc/`. Legitimate
post-crash states that `Database::open` can heal are reported as `[WARN]`; structural defects and
checksum failures fail with a non-zero exit code.

| Pass | What is checked | `[WARN]` vs Hard Failure |
| --- | --- | --- |
| 1. Page CRC32C | Reads every page `0..num_pages` in `data.pax` via `DiskManager::read_page` (verifies magic `0x50`, `page_id`, and CRC32C). | Any mismatch fails immediately (`Error::CorruptPage`). |
| 2. Clustered B+ trees | For every cataloged table: sorted `BTreeInternal` separators, `PaxLeaf` fences `[min_key, max_key)`, all occupied `row_id`s inside fence, and doubly-linked `prev_leaf`/`next_leaf` chain continuity up to `u64::MAX`. | Any violation fails. |
| 2b. Secondary index B+ trees | For every cataloged index: cycle detection (`visited` set), `table_id` and `index_id` ownership, disjoint page ownership across indexes, sorted keys/separators, exact `high_key` match against parent bounds, and leaf sibling chain. | Any violation fails. |
| 3. Free list | Follows `meta.free_list_head` to `0`, checking for cycles (`free_count <= num_pages`) and verifying every linked page has `PageType::Free`. Without newer WAL frames, their number must be `meta.free_pages`. | Any violation fails (`Error::CorruptPage`). |
| 4. WAL frames | Calls `WalManager::inspect_file` on `wal.log` if present; verifies magic, payload bounds, CRC32C, and counts unreplayed frames (`frame.lsn > meta.lsn`). | Corrupt/torn WAL tail prints `[WARN]` (recoverable on open); I/O failure fails. |
| 5. Orphan index pages | Scans every page in `data.pax` whose `index_page_owner` is `Some((table_id, index_id))` and ensures it belongs to a cataloged index. | `[WARN]` if `unreplayed_frames > 0` (catalog may not yet be flushed after crash); **hard error** (`Error::CorruptPage`) if `unreplayed_frames == 0`. |
| 6. Logical CDC log | Strictly read-only check of `cdc/manifest.current` (CRC32C, segment `seg_id` & `commit_ts` ordering, `min_available_commit_ts`), every `.clog` segment header, every frame CRC32C & strict `commit_ts` monotonicity, sealed segment exact `byte_len` & footer CRC32C, and cross-check against directory entries. | `[WARN]` for crash-recoverable states: missing `manifest.current` with `.clog` files on disk, `flushed_commit_ts > newest_ts`, expired slots, missing referenced segment, bytes past active `data_end_offset`, or unreferenced `.clog` files. **Hard failure** for bad CRC32C, truncated active segment below `data_end_offset`, wrong sealed `byte_len`, or ordering/count mismatch. |

Sample output (`pax-inspect <db_dir> verify`):

```text
Verifying 5 pages in /path/to/demo_db...
  [OK] All 5 pages passed CRC32C verification.
  [OK] Table 'items' B+ tree verified (1 leaves, fence keys & sibling links intact).
  [OK] Index 'items_pkey' B+ tree verified (1 leaves, key bounds & sibling links intact).
  [OK] Index 'idx_cat_price' B+ tree verified (1 leaves, key bounds & sibling links intact).
  [OK] Free list verified (0 free pages).
  [OK] WAL verified (2 frames, all CRC32C valid).
  [OK] Index page ownership verified (2 pages across 2 indexes, no orphans).
  [OK] CDC log verified (1/1 manifest segment(s) read, 3 frames, all CRC32C valid, 0 slot(s)).
Verification PASSED.
```

---

## Recover after an unclean shutdown

After a process crash or power loss, let `Database::open` run recovery first — do not manually
edit or delete `wal.log` or `cdc/manifest.current`.

```mermaid
flowchart TD
    OPEN["Database::open(dir, config)"] --> LOCK["Acquire fdb.lock\nOpen & sweep tmp_spill/"]
    LOCK --> PSIZE["Read stored page_size from MetaPage\n(fallback: checkpoint backup in wal.log)"]
    PSIZE --> CDCOPEN["CdcLog::open(cdc/)\nAdopt manifest.*.tmp or rebuild from .clog;\ntruncate torn active .clog tail"]
    CDCOPEN --> RECOV["wal::recovery::recover()\nReject foreign magic/version before touching WAL;\ntruncate torn WAL tail; Analysis -> Redo -> Undo"]
    RECOV --> PROJ["Project committed WAL logical tail\n(commit_ts > cdc.last_commit_ts) into cdc/\nand cdc.flush_and_sync()"]
    PROJ --> VIEWS["Restore materialized views from views/\nand replay the CDC frames after their checkpoints"]
    VIEWS --> READY["Database online\n(inspect Database::last_recovery() & cdc_degradation())"]
```

Recommended operator workflow after a crash:
1. Open the database with `fdb-sql` (or your application calling `Database::open`).
2. Check application-level consistency and, in Rust, inspect `db.last_recovery()` and
   `db.cdc_degradation()`. If `truncated_corrupt_tail` is `true`, a partial tail frame was cleanly
   discarded.
3. Run `CHECKPOINT;` to flush recovered pages and replace `wal.log`.
4. Close the handle / exit `fdb-sql`.
5. Run `pax-inspect <db_dir> verify` and confirm `Verification PASSED.` with no `[WARN]` lines.

### Restore or rebuild a materialized view

`Database::open` restores views by itself. How long that takes depends on the changes since the last
view checkpoint, not on the size of the base tables. `Sync` views replay them commit by commit, so
many tiny commits take longer than a few large ones with the same rows. To keep it short, run `CHECKPOINT;` before a
planned shutdown, or lower `exec.view_checkpoint_delta_bytes`.

`db.stats().view_recovery` shows what the open did. A nonzero `base_scans` means views were computed
from their tables again, and the `reseeded_*` counters say why. `reseeded_other_layout` is normal at the
first open after an update of fdb that computes views differently. If `reseeded_missing_history` keeps
growing, checkpoints are too rare for `cdc.max_retention_bytes`.

`db.stats().view_checkpoints` shows `failures` and `last_background_error`. While checkpoints fail,
the CDC log cannot release history, up to `cdc.max_retention_bytes`.

If open fails with `Error::ViewCheckpointCorrupt`, the error names the view and the file, and
nothing was changed or deleted. With every process that uses the database stopped:

1. Copy `<db_dir>` and check the disk. The base tables are not affected.
2. Restore the named file from a copy of the same checkpoint, if there is one.
3. Otherwise move `views/v_<id>/manifest.current` of that view out of the directory. The next open
   computes the view from its base tables. Sync views that read from it may be computed again too.

---

### Size in-memory views

An [in-memory view](SQL.md#in-memory-views) that reaches its `limit_bytes` is evicted, so leave room.
Merging the state of a view needs the old and the new copy at the same time. A reasonable limit is
about 2.5 times the live state plus the largest change one commit makes. As a first guess, a
`SUM` with `GROUP BY` takes about 300 bytes of state per group, so the default of 64 MiB is enough for
about 100,000 groups. `state_bytes` of
`db.view_memory_stats(name)` shows the live state, `peak_bytes` the most the view ever used. Create
the view with a generous limit first, run a normal load, then read both.

A reader that holds an old snapshot of the view keeps that memory charged to the view. Finish long
scans of in-memory views soon.

**Many small views of users.** All in-memory views charge `exec.in_memory_view_budget_bytes` lazily
for their live reserved bytes, not upfront by summing `limit_bytes`. With
[`exec.in_memory_view_user_budget_bytes`](CONFIGURATION.md#memory-for-the-views-of-a-user), the views
that a user creates share one per-user cap under the global budget. 100 views with
200 rows each and a reader each use about 15 MiB of a pool of 64 MiB. For these views,
`db.view_memory_stats(name)` also shows the `user_pool`. `db.stats().in_memory_views` shows live
`claimed_bytes`, how many pools there are, and how full the fullest one is.

**Views without contents.** One with [`contents = none`](SQL.md#views-without-contents) has zero
`state_bytes` and `runs`, however large its tables are. `used_bytes` is what its readers have
reserved or not read yet. Its limit has to be enough for the changes of the largest commit, for
example an import. Otherwise it is evicted like any other view.

To find a good [`limit_step_ms`](SQL.md#limit-the-time-of-a-view), create the view with a generous one
and run a normal load. `db.view_memory_stats(name)` then shows `last_step` and `slowest_step`, the
computing time of the view in one commit. They are `None` for a view without a time limit, which is not
measured. The largest commits count, so include imports, or override the per-view and per-user limits
for those with `Transaction::set_view_step_limits`.

`db.stats().in_memory_views` counts evicted views, in `evicted_out_of_memory` if they ran out of
memory, in `evicted_failed` if their query failed or panicked, and in `evicted_too_slow` if they exceeded their
time limit or that of their user. To bring one back:

1. Read `cause` and `reason` in the `Error::ViewEvicted` error. The view named by `cause` needs the
   larger limit or another query, not always the one you read.
2. Drop the evicted views, those that read others first.
3. If the `limit` in the reason is the size of the pool that the views of a user share, the view need
   not be large. Drop views of this user that nobody needs, or raise
   `exec.in_memory_view_user_budget_bytes`.
4. Create them again. If `claimed_bytes` is close to `budget_bytes`, raise
   `exec.in_memory_view_budget_bytes` and reopen the database.

### Find out why a materialized view is gone

A view with a [TTL](SQL.md#delete-unused-views) is deleted when nobody uses it.
`db.stats().view_ttl` shows `expired`, `last_expired`, `failures` and `last_error` since the
database was opened. In-memory views are also gone after every restart.

### Run the SQL of several apps

See [Users and Rights](SQL.md#users-and-rights) and [A host with two users](RUST_API.md#a-host-with-two-users).

- **Create your own tables before you grant `CREATE TABLE` or `CREATE VIEW`.** Relations of all users share one namespace. Otherwise an app can take a name first, and your `CREATE TABLE IF NOT EXISTS` then finds its table.
- **Pass on only the statements that an app needs,** with [`SqlSession::set_allowed`](RUST_API.md#allow-only-some-statements). Without `Transaction`, an app cannot end a transaction that you have begun.
- **Limit the length of the SQL text,** for example to 100 KB. Parsing takes [up to 80 ms per 100 KB](RUST_API.md#cancel-a-statement) and cannot be cancelled.
- **Let apps with the same rights share a view.** Each app that [follows](RUST_API.md#follow-a-view-with-the-rights-of-a-user) it costs a queue instead of a view of its own that commits have to update. If the creator of the view is removed or its rights change, the view is dropped for all of them, so create it with a user that stays, and that has exactly the rights of the apps.
- **Let keys begin with what the condition checks,** such as `(space, id)`. Otherwise an app can find out by inserting which keys are taken.
- **`GRANT CREATE VIEW` lets an app take part in every commit** to what it reads. A durable `REFRESH SYNC` view whose expression fails makes the commits of everybody fail, and no time limit applies to it. An [in-memory view](SQL.md#in-memory-views) is evicted instead. Set [`exec.user_views_in_memory_only`](CONFIGURATION.md#executionconfig-vectorized-execution-and-spilling) so that apps can create only those. If commits suddenly fail with an error such as `division by zero`, look for the durable view with `SHOW TABLES` and drop it.
- **Give each app its own memory for in-memory views,** with [`exec.in_memory_view_user_budget_bytes`](CONFIGURATION.md#memory-for-the-views-of-a-user). An app that fills its pool then loses only its own views, and all users share `exec.in_memory_view_budget_bytes` lazily by actual live usage. If the global budget is exhausted during `CREATE`, the app receives `MemoryLimitExceeded { requested: 0, limit: 0, scope: GlobalViewPool }` without evicting existing views; during a commit, the largest consumer's largest view is evicted.
- **Readers of a shared view use the memory of its creator,** also those of other apps. One that falls behind is cut off before its queue fills the pool, but each open reader costs up to 1/512 of it. So limit how many readers an app can open.
- **Views of an app can slow down the commits of others.** Set `exec.in_memory_view_default_limit_step_ms`, which an app cannot exceed, for each view, and [`exec.in_memory_view_user_limit_step_ms`](CONFIGURATION.md#time-for-the-views-of-a-user) for all views of an app together. Without the second one, many views that each stay below their limit add up. Creating a view can take long, but others wait only at its end, and no longer than these limits. It can also be [cancelled](RUST_API.md#cancel-a-statement).
- **There are no limits for time or memory per user,** except for in-memory views. Set `statement_memory_limit_bytes` and `worker_threads` for each session, and stop statements that take too long with [`SqlSession::set_cancel_token`](RUST_API.md#cancel-a-statement).
- **A failed call of an app** is explained by `SqlSession::last_original_error` (cleared automatically at the start of every subsequent user call or stream pull). Keep it out of the reach of the app.
- **Check `SHOW GRANTS` after renaming or repairing something.** A right with a `problem` grants nothing.
- **A change of rights ends the prepared statements and open streams of this user,** and of all who use a view that it created. Those of others go on. Use one `change_rights` for all rights of an app.
- **What rights cost.** With 100 users and 2,000 rights, opening the database takes about 20 ms longer and a `GRANT` takes about 2 ms ([measured](../plans/user_permissions_results.md) on a virtual disk). Reading by primary key becomes about 3 µs slower with a condition, and writing a row 2 to 10 µs. Measure your case with [`rights-bench`](CONTRIBUTING.md#benchmarks).

### Native scalar functions and blocked views

- **Worker deployment:** Build `fdb-udf-worker` from the exact same revision (`cargo build --locked --release --bin fdb-udf-worker`) and place it beside the host executable in a trusted directory (or supply a custom `DbConfig::udf.launcher`). Native functions require Linux x86-64 and are disabled unless opened with `DbConfig::udf.enabled = true`.
- **Disabled reopen (`enabled -> disabled -> enabled`):** Opening a database containing stored native functions with `udf.enabled = false` starts zero worker processes, threads, timers, mappings, or memory reservations. `SHOW FUNCTIONS`, `Database::list_functions`, and `pax-inspect <db_dir> summary` remain available (metadata only; ELF bytes are never printed). Stored materialized views referencing native functions are marked blocked only for that open (no durable block marker is written); healthy views and unrelated tables continue working, while affected views and base-table writes return `Error::ViewBlocked`. Reopening with `udf.enabled = true` lets the views resume catching up from their checkpoints and CDC history.
- **Diagnosing & clearing durably blocked views:** If a native function is missing, fails confinement/launch, crashes, times out, or errors during view replay or reseed on open, `Database::open` isolates the failing view and its descendants, persists their blocked status in the catalog's reserved per-view status bytes, preserves their checkpoint directories and CDC pins, and opens the database with all healthy views and unrelated tables live. To recover writes on affected base tables:
  1. Inspect the host error (`Error::ViewBlocked { view, reason }` or `SqlSession::last_original_error()`).
  2. Drop any durable view CDC slots attached to the blocked view(s) via `Database::drop_cdc_slot`.
  3. Run host `DROP MATERIALIZED VIEW` in dependency order (dependent views first, then the blocked root view). Writes to the affected base tables resume immediately once the last blocker is dropped.
  4. Fix or replace the native function if needed and recreate the views.
- **Unrelated corruption:** Corrupt view checkpoints (`ViewCheckpointCorrupt`), catalog pages (`CorruptPage`), WAL frames (`CorruptWal`), or CDC files (`CdcCorrupt`) still fail `Database::open` cleanly rather than blocking a view.
- **Monitoring & benchmarking:** Watch `DatabaseStats::udf` (`calls`, `rows`, `starts`, `crashes`, `wait_time`). Benchmark latency, batch throughput, view commits, CPU usage, and idle behavior on a local disk with `TMPDIR=/var/tmp cargo run --locked --release --bin udf-bench`.

### Replicate a materialized view

Watch `db.view_cdc_stats(name)` and `db.list_cdc_slots()` for each view with durable slots.

- **A consumer is gone for good.** Drop its slot. Otherwise the output is kept up to `cdc.view_max_retention_bytes`, and the view cannot be dropped.
- **A slot has expired** (`expired_at` is set). Its destination misses changes. Drop the slot, create it again and replace the destination's contents with the new snapshot. For retention expiry, raise `cdc.view_max_retention_bytes` or acknowledge more often. Live repair also expires slots for a damaged checkpoint or a base frame too large for `exec.memory_limit_bytes`. Check the checkpoint files and transaction sizes before resubscribing.
- **`last_error` is set.** The writer repeats its work by itself once the cause is gone, usually a full disk. Commits continue meanwhile. If it cannot catch up before `cdc.max_retention_bytes` evicts the base changes it needs, the slots expire.
- **`Error::CdcCorrupt` for a file below `views/`** while opening. Preserve a copy of the database directory and check the storage. If the error reports view output beyond the committed head, restore the whole database from a consistent backup. For damage confined to one output file, restore that file from a matching copy. There is no way to repair the log in place.
- **Acknowledge in groups.** Each `ack` rewrites and syncs the slot directory, and commits wait for that. Acknowledging every few hundred commits is enough.

### Maintain copies of another database

See [Copying tables of another database](RUST_API.md#copying-tables-of-another-database-ingestsubscriberrs).
`pax-inspect <db_dir> summary` lists the subscriptions with their state and slot. While the database is
open, `SHOW SUBSCRIPTIONS` shows the position and the last error.

- **`Retrying`.** The last attempt failed for a reason that usually passes, and it is repeated at least every 5 seconds. `last_error` has the reason. If it says that transactions are active, a table was dropped on the source and a query here is in the way. All later commits wait for it, so end long queries. On a copy that never has a moment without a query, pause them briefly. If a memory limit stays the reason although little else runs, the commit itself is too large: open the copy with a larger `exec.memory_limit_bytes`.
- **`Halted`.** Read `last_error`, and `failed_commit_ts` for the commit of the source. Remove the cause, then attach the source again. If one of the two databases has lost commits, was restored from an old backup, or if the slot is gone, drop the subscription and create it again.
- **Halted because something "was made with other rights".** The right of the [user](RUST_API.md#copies-with-the-rights-of-a-user-rightsscopers) that the source has was changed, or a copied relation was dropped there. The copies keep their rows and get no new ones. Drop the subscription, with `OnDrop::Drop` if the user must not keep them, and create it again.
- **The lag grows** (`source_commit_ts` minus `position`). Check that the activity is `Running`. Updated and deleted rows are found by the primary key or by a local index. Without either, every commit scans the table, so create an index.
- **Many changes of the same keys.** Run `VACUUM` on the copies as on the source. Replication does not do it.
- **Halted by a change of the schema.** A view that reads a copy keeps it from being dropped or renamed. A table or view with the name of a new copy is in the way too. Drop or rename it, then attach the source again. `PageFull` means that the catalog page has no space for another table.
- **Hundreds of long queries on a copy** can each keep another version of a row that changes often. If these no longer fit in a page, the subscription is `Retrying` with the message `cannot split single row <n> MVCC version chain`. End some of the queries. It then continues by itself. A few long queries do not cause this.
- **The process ended during the initial copy** (`Bootstrapping`). The tables cannot be read. Attach the source, which starts the copy again, or drop the subscription with `OnDrop::Drop`.
- **The process ended while the tables were dropped** (`Dropping`). Call `drop_subscription` with `OnDrop::Drop` again.
- **The source is lost, promote a copy.** Compare `position` with `source_commit_ts` in `SHOW SUBSCRIPTIONS`, if the database was not restarted since. Commits after `position` are lost. If the copy lost power together with the source, so is up to about the last second before that. Then call `drop_subscription` with `OnDrop::Keep`, which makes the copies ordinary writable tables with the same rows and indexes. Create the unique indexes, views and CDC settings that only the source had. Other copies of the lost source have to be created again as copies of the promoted database, because it has another database ID and other commit timestamps. **Do not write to the old source again** if it comes back. Its changes would not reach the promoted database.
- **The source was restored from a backup.** Drop every subscription to it with `OnDrop::Drop` and create it again, also if no error is shown. The restored source reuses the timestamps of the commits it lost. A copy whose `position` is above its latest commit halts when it is attached, but **once the source has moved past that position, the difference goes unnoticed**.
- **A copy was restored from a backup.** Attach the source. If it halts because commits are missing, drop the subscription and create it again.
- **`drop_subscription` returned an `AbandonedSlot`.** Drop this slot on the source with `drop_cdc_slot`. Until then the source keeps its CDC history up to the retention limits. Its name is `fdb_<database ID>_<subscription ID>`, with the ID of the database that has the copy. If the database with the copy is gone for good, find the slot by this name with `list_cdc_slots` on the source.
- **A database restored from a cold copy** has the ID and the subscriptions of the original. Never run both with the same source, since they would share one slot.

---

## Troubleshooting playbook

### Opening and lock errors

| Symptom / Error | Root cause (verified in the code) | Resolution |
| --- | --- | --- |
| `Error::Io` (`WouldBlock`) on `Database::open` | Another process or an un-dropped `Arc<Database>` (including a `SqlSession`, `OwnedTransaction`, or `SqlBatchStream`) holds `fdb.lock`, or another `SpillManager`/`SpillFile` holds `.fdb-spill.lock`. Note: `lock_exclusive` ([`db.rs`](../src/db/mod.rs)) already retries 50 × 10 ms (500 ms) to ride out unrelated `fork`/`exec` fd inheritance. | Identify and stop the holding process or release all `Arc<Database>` / `SpillFile` handles, then retry. Do **not** delete `fdb.lock` while a holder is alive. |
| `Error::Io` of a write, usually because the disk is full (`ENOSPC`) | The statement did not happen, and its transaction can only be rolled back. Earlier commits are not affected, and nothing of the statement appears later. | Make room and repeat it. `Database::open` can fail with it too, because it writes the pages that only the log has. If a change of a tree was interrupted, its table reports `Error::RecoveryRequired` until the database is opened again. |
| `Error::UnsupportedFileFormat { found, expected }` | `MetaPage` carries a legacy magic (e.g., `"PAXDB003"` instead of `"PAXDB004"`). Checked before `wal.log` is touched, so files remain untouched ([`recovery.rs`](../src/wal/recovery.rs)). | There is no in-place migration. Export data with a build supporting the legacy format and reload into a fresh directory. See [STORAGE_FORMAT.md](STORAGE_FORMAT.md). |
| `Error::UnsupportedFormatVersion { found, expected }` | `MetaPage::format_version`, `CatalogPage::schema_version`, `cdc/manifest.current` version, or `.clog` segment version differs from `1`. | Use a build matching the stored format version. Check `pax-inspect <db_dir> summary` to inspect the version. |
| `Error::InvalidConfig` on `Database::open` or `set_cdc_config` | Invalid `page_size`, `exec.*` (`memory_limit_bytes == 0`, `spill_trigger_ratio` outside `(0.0, 1.0]`, `worker_threads` outside `1..=256`, zero batch/chunk/spine sizes, `in_memory_view_user_budget_bytes` larger than `in_memory_view_budget_bytes`), or persisted `CdcConfig` bounds (`segment_size_bytes < 512`, `max_retention_bytes < segment_size_bytes`, `min_retention_secs > max_retention_secs`, invalid per-object override, `wal_chunk_bytes` or `max_txn_frame_bytes` out of range). | Fix the offending `DbConfig` or `CdcConfig` field per the validation message and retry. |

### Durability, WAL, and CDC errors

| Symptom / Error | Root cause (verified in the code) | Resolution |
| --- | --- | --- |
| `Error::RecoveryRequired(RecoveryCause::SyncFailed { .. })` or `Error::RecoveryRequired(RecoveryCause::PriorSyncFailure)` | The disk could not take what was written, for example because of a defect or a thin volume without space. Linux reports that once, and a later sync succeeds without writing it, so the database can only be read from then on ([Transactions](TRANSACTIONS.md#after-a-failed-sync)) and `db.needs_recovery()` becomes `true`. | Check the disk and `dmesg` first. Then drop all handles and reopen. Recovery writes the log and the pages again, and `Database::open` fails if that fails too; the next attempt starts over and loses nothing. Do not restart the machine before: until then, some commits whose sync failed may only be in memory. Commits that were reported as saved are on disk. |
| `Error::CommitOutcomeUnknown { txn_id, commit_error, abort_error }` and/or rising `wal.sync_epoch_errors` | A sync of the WAL failed, or both the write of a commit and that of its `TxnAbort`, so whether the commit reached disk is unknown ([`db.rs`](../src/db/mod.rs)). | Check disk space and OS I/O logs (`dmesg`). Drop the `Database` handle, reopen to run WAL recovery, and verify application state before deciding whether to retry (use an application-level idempotency key). |
| `Error::CommittedWithDegradedCdc { txn_id, commit_ts, source }` | The transaction **is durably committed** in `wal.log` and published at `commit_ts`, but Stage 3 failed to append its frame to `cdc/seg_*.clog` (e.g., `ENOSPC` or poisoned `SegmentWriter`). The CDC log marks itself degraded and refuses further live frames to prevent silent mid-stream gaps ([`db.rs`](../src/db/mod.rs), [`cdc/log.rs`](../src/cdc/log.rs)). | **Do NOT retry the transaction.** Fix the underlying disk/filesystem issue, then close and reopen the database: `Database::open` re-projects the unprojected WAL tail into `cdc/` and clears a retryable degradation. |
| `wal.log` keeps growing even after `CHECKPOINT;` | Either (a) an active write transaction keeps the WAL pinned, or (b) `cdc_stats().degraded_retryable == true`, both of which force `Database::checkpoint()` onto the non-truncating branch ([`checkpoint.rs`](../src/db/checkpoint.rs)). Active read-only transactions and `SqlBatchStream`s do **not** prevent WAL truncation. | Check `db.cdc_degradation()`. If retryably degraded, resolve the I/O issue and reopen to heal CDC projection. Otherwise commit/abort long-lived write transactions, then rerun `CHECKPOINT;`. |
| `Error::CdcConsumerRaced { txn }` | A durable CDC slot, materialized view, or explicit `CdcConfig` update enabled one of the tables `txn` had already mutated while unwatched ([`db/txn.rs`](../src/db/txn.rs)). | Nothing was committed or made durable. Abort and retry the transaction; the retry latches the updated `RecordingPolicy` and records deltas for that table. |
| `Error::CdcSlotExpired { slot, requested_ts, min_available_ts }` | Required history was evicted, interrupted or lost. | Inspect `list_cdc_slots()`, drop the affected generation and bootstrap again. Persist receipts keyed by slot, generation and commit. Call `reader.ack(ts)` after durable application, including verified progress. |
| `Error::CdcBootstrapPending` | Snapshot installation has not been confirmed. | Complete after durable destination installation. After an interrupted scan drop the pending generation and restart with a fresh snapshot. |
| `Error::CdcRepairRequired` | A base append failed after commit or a view writer stalled. | Fix the underlying cause. Reopen for base log recovery from `wal.log`. View writers retry automatically. |
| `Error::ViewBlocked { view, reason }` | A stored materialized view (or an upstream view) uses native functions while `udf.enabled = false`, or its native function failed/was missing during recovery. | Reopen with `udf.enabled = true` if disabled; otherwise drop attached view CDC slots and run host `DROP MATERIALIZED VIEW` in dependency order (dependents before roots) to resume writes immediately. See [Native scalar functions and blocked views](#native-scalar-functions-and-blocked-views). |
| `Error::UdfUnavailable { reason }` / `Error::UdfFailed { function, reason }` / `Error::InvalidFunction { function, reason }` | Native functions are disabled, platform is not Linux x86-64, `fdb-udf-worker` is missing or failed confinement, the submitted ELF failed validation, or a confined call failed/crashed/timed out. | Verify `DbConfig::udf.enabled = true`, install the matching `fdb-udf-worker` beside the host binary, check Linux x86-64 kernel support, and inspect `DatabaseStats::udf` and the function binary/limits. |
| `Error::ViewCheckpointCorrupt { view, path, reason }` on `Database::open` | The current checkpoint of a materialized view is damaged, incomplete or belongs to another definition. | See [Restore or rebuild a materialized view](#restore-or-rebuild-a-materialized-view). |
| `Error::InvalidSchema("cannot reload materialized view ...")` on `Database::open` | The definition in the catalog cannot be planned by this build, or the catalog is inconsistent. | Open the database with the build that created the view, drop it there, and create it again. |
| A base slot is missing and `cdc_degradation()` says `wal.log recovered only through` an earlier commit | WAL bytes that were already synced were lost, and the slot's destination had applied commits that the database no longer has. | Investigate the storage. Rebuild the destination from a new snapshot. |
| `Database::open` returns `Error::CdcCorrupt` with `inconsistent cuts` and an output range ending above the committed head | Durable output for a view slot extends beyond the recovered WAL. Recovery preserves the slot and output files, so repeated opens fail. | Preserve the directory, investigate storage loss and restore a consistent database backup. Check downstream destinations for commits missing from the restored database. |
| `cdc.segments_gc_unlink_failures > 0` | GC removed obsolete segments from `manifest.current`, but `std::fs::remove_file` failed ([`cdc/log.rs`](../src/cdc/log.rs)). Disk space is leaking. | Check filesystem mount status and permissions on `<db_dir>/cdc/`. Once writable, reopen the database (or manually remove unreferenced `.clog` files reported by `pax-inspect verify` while the DB is closed). |
| `Error::Unsupported` during bulk write or commit mentioning CDC frame / delta limits | A single transaction exceeded `cdc.max_txn_delta_rows` (default 8 Mi), `cdc.max_txn_delta_bytes` (default 1 GiB), or `cdc.max_txn_frame_bytes` (default 256 MiB, hard max `MAX_FRAME_PAYLOAD_LEN`). | Split the bulk write into smaller committed batches. Raising `max_txn_delta_*` helps only if consolidation cancels rows below `max_txn_frame_bytes`. |

### Page, buffer pool, and transaction errors

| Symptom / Error | Root cause (verified in the code) | Resolution |
| --- | --- | --- |
| `Error::DatabaseFull { used, limit }` | The files have reached `DbConfig::max_database_bytes`, less the reserve that is kept for making room. | Delete rows, `VACUUM`, `CHECKPOINT`, or a higher limit. See [A full database](#a-full-database). |
| `Error::BufferPoolFull` | Every frame in the buffer pool is currently pinned and cannot be evicted ([`buffer_pool.rs`](../src/storage/buffer_pool.rs)). | Increase `DbConfig::buffer_pool_pages` (default 512, min 16) and reduce concurrent pinned operations. |
| High `buffer_pool.misses` & `evictions` while `resident_pages == capacity_pages` | Hot working set exceeds `buffer_pool_pages * page_size`. | Increase `buffer_pool_pages` (or choose a smaller `page_size` on a new DB if point lookups dominate and rows are narrow). |
| High `buffer_pool.cow_clones` relative to `inplace_mutations` | Heavy OLTP writes hitting the exact same leaf pages held by long-running Arrow scans. | Drain streaming Arrow scans (`PaxRangeCursor`, `SqlBatchStream`) promptly so shared `arrow_buffer::Buffer` refcounts drop back to 1. Consider smaller `exec.cursor_chunk_leaves` if scans hold too many leaf snapshots at once. |
| `Error::PagePinned(page_id)` on `DROP TABLE` / `DROP INDEX` | A page being retired is still pinned by a concurrent reader or operation ([`buffer_pool.rs`](../src/storage/buffer_pool.rs)). | Drain active scans/transactions on that table or index and retry the drop. |
| `Error::RecoveryRequired(RecoveryCause::Table(table_id))` | An earlier structural modification (split/drop) left an in-memory tree or drop state requiring recovery ([`db.rs`](../src/db/mod.rs), [`btree/mod.rs`](../src/btree/mod.rs), [`index/mod.rs`](../src/index/mod.rs)); `db.needs_recovery()` is `true`. | Stop writing, close all `Arc<Database>` handles, and reopen the database so WAL recovery restores consistent structure. |
| `Error::PageVersionChainFull { page_id, row_id }` | All slots on a `PaxLeaf` belong to a single `row_id`'s MVCC version chain, so the leaf cannot split into two distinct `RowId` ranges ([`pax_leaf.rs`](../src/page/pax_leaf.rs)). Each of them is still seen by an open transaction or query, so this takes [hundreds that began at different times](TRANSACTIONS.md#version-co-location-and-errorpageversionchainfull), fewer if the row is long. | End some of the long-lived transactions and streams, then retry. The next change removes the versions that nobody sees any more. |
| `Error::IndexKeyTooLarge { len, max }` | Encoded secondary index entry `(col_0 || ... || row_id)` exceeded `(page_size - 128) / 4` (2016 B on 8 KiB pages, 8160 B on 32 KiB pages; [`index/key.rs`](../crates/fdb-query/src/index/key.rs)). | Shorten the indexed column value, avoid indexing very long `VarChar`/`VarBytes` columns, or recreate the database with a larger `page_size` (up to 64 KiB -> max key 16,352 B). |
| `Error::WriteConflict { row_id, holder }` / `Error::TxnNeedsAbort(txn)` | First-Updater-Wins MVCC conflict on `row_id`, or a previous failed write marked the transaction abort-only. | Issue `ROLLBACK` / `txn.abort()`, start a fresh snapshot, and retry if application logic permits. |
| `Error::ScanCursorFailed` | Caller polled a `PaxRangeCursor` or scan pipeline again after it already returned an error ([`exec/cursor.rs`](../src/exec/cursor.rs)). | Treat the cursor as terminated; drop it and open a new scan if needed. |

### Query execution, spill, and visibility signals

| Symptom / Error | Root cause (verified in the code) | Resolution |
| --- | --- | --- |
| `Error::MemoryLimitExceeded { requested, limit, scope }` | A query or view reservation exceeded its budget (`MemoryLimitScope`: `Global`, `Statement`, `View`, `UserViewPool`, or `GlobalViewPool`) even after spilling (e.g., single-row width or merge fan-in cannot fit under the budget), or a deeply nested statement needed more stack than the budget had left. | Check `scope`: raise the matching budget (`exec.memory_limit_bytes`, `statement_memory_limit_bytes`, or view budgets), reduce concurrent heavy queries, or lower `exec.worker_threads` / `exec.target_batch_size` to reduce per-worker buffering. |
| High `bytes_spilled` / `spill_files_created` in `SqlSession::last_exec_stats()` | Buffering operators (sort, hash join, hash aggregate, window) exceeded `memory_limit_bytes * spill_trigger_ratio`. | Inspect `EXPLAIN` for avoidable full sorts/hash builds (adding a matching index can replace a sort or full scan). Otherwise raise `exec.memory_limit_bytes` or point `exec.spill_dir` at fast local SSD storage. |
| High `visibility_slow_path_scans` vs `visibility_fast_path_hits` | Scans cannot take the all-visible bitmap fast path because pages have `active_delete_cnt > 0` or unstamped `xmin_committed_hint` bits. | Run `VACUUM` to clear dead deletes (`active_delete_cnt -> 0`), ensure `hint_sweeper.enabled` and `quiet_read_stamping` are `true`, or call `Database::sweep_all_hints()` after bulk loads. |
| `Error::CorruptPage` / `Error::CorruptWal` / `Error::CdcCorrupt` / `Error::SpillCorrupt` | Checksum (CRC32C) failure or structural violation on disk. | Preserve a copy of `<db_dir>` before taking action. Run `pax-inspect <db_dir> verify` and `pax-inspect <db_dir> page <id>` / `wal` to isolate the damaged file/page. For `SpillCorrupt`, check disk health on `tmp_spill/` / `exec.spill_dir` and retry the query. For durable files, restore from a verified backup. |

---

## Tune for your workload

### 1. Choose `page_size` at database creation

`page_size` is immutable once `data.pax` is created. Valid values are `8192`, `16384`, `32768`
(default), and `65536`. See [System architecture](ARCHITECTURE.md) for the `pax-bench` empirical
comparison across 16, 32, and 64 KiB pages.

| Workload profile | Suggested `page_size` | Why |
| --- | --- | --- |
| Point-lookup / high-update OLTP with narrow rows | `16384` (16 KiB) or `8192` (8 KiB) | Smaller `row_ids` scan per leaf, more buffer-pool frames for the same RAM, smaller CoW copies and faster WAL recovery. Note: smaller pages reduce `overflow_threshold` (`page_size / 8`) and `max_index_key_len` (`(page_size - 128) / 4`). |
| Balanced HTAP (concurrent OLTP + Arrow scans) | `32768` (32 KiB, default) | Strong Arrow scan throughput with low CoW clone rate and 4 KiB local varlen threshold. |
| Wide schemas, large indexed keys, or scan-heavy OLAP | `65536` (64 KiB) | Fits wider schemas (higher `slot_capacity` and 8 KiB local varlen threshold) and more rows per Arrow `RecordBatch`. |

### 2. Size the buffer pool and execution memory together

`DbConfig::buffer_pool_pages * page_size` and `ExecutionConfig::memory_limit_bytes` are **separate**
budgets:
- **Buffer pool RAM** ≈ `buffer_pool_pages * page_size` (plus temporary CoW clones during concurrent
  scans). Default: `512 * 32 KiB = 16 MiB`. Size this to hold your hot B+ tree internal nodes,
  active index leaves, and hot PAX leaves.
- **Execution RAM** = `exec.memory_limit_bytes` (default `512 MiB`), shared across concurrent OLAP
  queries via [`MemoryManager`](../crates/fdb-query/src/exec/spill/memory.rs). Spilling begins at
  `memory_limit_bytes * spill_trigger_ratio` (default `0.75`, i.e., `384 MiB`).
- **Spill storage:** If queries spill regularly, set `exec.spill_dir` to a fast local SSD directory
  on a trusted filesystem supporting advisory locks (`flock`).

### 3. Tune WAL group commit (`GroupCommitConfig`)

- **Default (`enabled = true`, `max_delay_us = 0`):** Zero extra latency for single-threaded
  writers; concurrent writers arriving while an `fdatasync` is in flight automatically piggyback on
  the next epoch (`WalStats::piggybacked_waiters`).
- **High-concurrency OLTP on high-latency storage (e.g., network-attached SSD):** Setting a small
  coalescing delay (such as `max_delay_us = 100..=500`, `max_batch_size = 64`) lets an epoch leader
  linger briefly when another waiter or newer append is already present, trading sub-millisecond
  per-commit latency for much higher commits per `fdatasync`.
- **Bulk load / ephemeral staging:** Setting `sync_on_commit = false` removes per-commit
  `fdatasync` overhead (durability is restored once you call `Database::checkpoint()`).
- **Large transactions:** `auto_flush_bytes` (default `1 MiB`) spills pending WAL bytes to the OS
  page cache outside the commit-assign lock so large transactions do not hold excessive RAM before
  `fdatasync`.

### 4. Tune `avg_varlen_budget` and `hint_sweeper`

- **`avg_varlen_budget` (default `32` B):** Controls how much in-page heap space `PaxLayout::compute`
  reserves per `VarChar`/`VarBytes` column per slot on newly formatted leaves.
  - If your variable-length strings are mostly `<= 12` bytes (inline in `VarSlot`), lowering
    `avg_varlen_budget` (e.g., to `0`–`8`) lets new leaves pack more slots right away without
    waiting for compaction.
  - If your strings average 100–500 bytes, raising `avg_varlen_budget` avoids early `PageFull`
    compactions on freshly split leaves.
- **`HintSweeperConfig`:** Keep both `enabled = true` and `quiet_read_stamping = true` for HTAP
  workloads. The background thread sleeps while the database is idle, as do the threads for
  view output, checkpoints and the age of the CDC log. After a commit it looks at all
  resident pages again, `batch_pages_per_tick` every `sweep_interval_ms`. If even that is
  undesirable, set `enabled = false` while keeping `quiet_read_stamping = true` (or call
  `sweep_all_hints()` after batch loads).

### 5. Tune CDC overhead (`CdcConfig`)

- **Selective capture (`CdcCaptureMode::Auto` default):** Unwatched tables skip buffering
  `pending_deltas`, skip reading old overflow chains on `DELETE`, write zero `LogicalDeltaChunk`
  WAL records, and write zero `.clog` frames. Dropping the last materialized view or base slot on a
  table automatically disables CDC for that table and reclaims its sealed segments immediately.
- **Granular per-object retention:** Assign shorter TTLs (`max_retention_secs`) or smaller byte
  caps (`max_retention_bytes`) to high-churn tables/views via `ALTER TABLE/MATERIALIZED VIEW ...
  SET CDC RETENTION (...)` while giving critical tables longer windows. Mixed sealed segments
  automatically compact when dead-table bytes dominate. Keep `sync_on_append = false` (default) —
  `wal.log` already guarantees crash durability.

## Event-time floors

Only advance a floor when **all writers** can guarantee that no future net change will touch an older source timestamp. `Database::advance_view_event_time(name, micros)` persists this constraint for direct non-null timestamp inputs. It applies to transactions already open, both signs of updates and deletes. Equality is allowed. The strictest live floor applies until its view is durably dropped. Recreating the name starts without the old constraint.

Use `Database::view_event_time` to compare the enforced floor and commit cut with the reclaimed floor. Async reclamation waits for catch-up. Retry the same floor after a resource failure. A catalog write or sync failure can leave enforcement active. Check status before retrying. `pax-inspect` reports the persisted bindings.

For trailing bands retain the matching right history and exceptional left times. ASOF retains one predecessor per key below the floor. Rolling traces retain preceding and following context. Unsafe bands, recursive sources and nonlocal windows cannot advance. Historical SQL results, retained checkpoints, reader leases and CDC can consume additional space.
