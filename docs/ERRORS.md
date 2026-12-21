# Error Reference

This guide documents every variant of [`Error`](../src/error.rs), its `Display` formatting and `std::error::Error` trait behavior, which modules raise it, whether it is retryable, whether an active transaction or `SqlSession` remains usable afterward, and how SQL errors surface through [`SqlSession`](../src/sql/mod.rs) and [`fdb-sql`](../src/bin/fdb-sql.rs).

For configuration invariants that trigger `Error::InvalidConfig`, see the [configuration reference](CONFIGURATION.md). For transaction lifecycle and MVCC isolation details, see [`TRANSACTIONS.md`](TRANSACTIONS.md). For CDC degradation and recovery workflows, see [`CDC.md`](CDC.md) and [`OPERATIONS.md`](OPERATIONS.md).

---

## The `Error` Type and Trait Implementations ([`error.rs`](../src/error.rs))

All fallible public APIs return `fdb::Result<T>` (`std::result::Result<T, fdb::Error>`). Both `Error` and `Result` are re-exported at the crate root in [`lib.rs`](../src/lib.rs).

`Error` has **no inherent helper methods** (such as `is_retryable()` or `kind()`); callers inspect failures by pattern-matching variants directly. It implements the following standard traits:

| Trait | Implementation in [`error.rs`](../src/error.rs) | Notes |
| --- | --- | --- |
| `Debug` | `#[derive(Debug)]` | Prints full enum structure and fields. |
| `Display` | Manual `fmt::Display` | Human-readable diagnostics listed in the tables below. `UnsupportedFileFormat` renders both lossy UTF-8 and `0x..` hex bytes via an internal `HexBytes` helper. `CommittedWithDegradedCdc` formats `"the schema change"` when `txn_id.is_none()` (DDL) or `"transaction <id>"` otherwise. |
| `std::error::Error` | Manual `source(&self)` | Returns `Some(e)` for `Io(e)`, `Arrow(e)`, `CommitOutcomeUnknown { abort_error, .. }` (returns **`abort_error`**, not `commit_error`), and `CommittedWithDegradedCdc { source, .. }`. Returns `None` for all other variants. |
| `From<std::io::Error>` | Wraps in `Error::Io` | Used via `?` across disk, WAL, CDC, spill, lock, and thread-spawn code. |
| `From<arrow_schema::ArrowError>` | Wraps in `Error::Arrow` | Used via `?` across Arrow batch, projection, and expression code. |

> [!NOTE]
> Because `Error::source()` on `CommitOutcomeUnknown` returns only `abort_error`, diagnostic loggers that need both the original commit failure and the cancellation failure should pattern-match `Error::CommitOutcomeUnknown { txn_id, commit_error, abort_error }` (or format `Display`, which includes both).

---

## Transaction and Session Usability After an Error

Whether a transaction remains usable after a failed call depends on **where** the error occurred and whether the caller uses the direct Rust transaction API (`Transaction` / `OwnedTransaction`) or an explicit SQL transaction (`BEGIN ... COMMIT` via `SqlSession`):

```mermaid
stateDiagram-v2
    [*] --> Active: begin_txn / begin_owned_txn / BEGIN
    Active --> Active: Read, pre-write, or clean 6-variant error (0 SQL rows mutated)
    Active --> AbortOnly: Non-clean write error, CDC delta cap, partial SQL DML, or CdcConsumerRaced
    Active --> Committed: commit() Ok(ts) or CommittedWithDegradedCdc
    Active --> Aborted: abort() / ROLLBACK / Drop / failed commit with durable TxnAbort
    Active --> UnknownOutcome: CommitOutcomeUnknown (commit + cancel WAL sync both failed)
    AbortOnly --> AbortOnly: Any operation except abort() / ROLLBACK returns TxnNeedsAbort
    AbortOnly --> Aborted: abort() / ROLLBACK / Drop
    Committed --> [*]
    Aborted --> [*]
    UnknownOutcome --> [*]
```

### Exact Rules Verified Against [`db.rs`](../src/db/mod.rs) and [`executor.rs`](../src/sql/executor.rs)

1. **Direct Rust API (`Transaction` / `OwnedTransaction`):**
   - **Read errors** (`get`, `scan_*`, `pax_cursor`, `index_scan_*`): Never set `abort_only`. The transaction remains active and usable (note: a `PaxRangeCursor` itself becomes permanently poisoned after an error and yields `ScanCursorFailed` on subsequent polls, but the parent transaction stays usable).
   - **Pre-mutation validation errors** (schema/type/NOT NULL checks, index key encoding, unique prefix lookup before calling `write_row`): Never set `abort_only`.
   - **Errors inside `TxnState::write_row`**: `abort_only` is set to `true` for **every** error **except** these six clean-rejection variants:
     - `WriteConflict`
     - `InvalidSchema`
     - `TypeMismatch`
     - `NotNullViolation`
     - `UniqueViolation`
     - `IndexKeyTooLarge`
   - **CDC delta buffer cap errors (`TxnState::push_delta`)**: Exceeding `cdc.max_txn_delta_rows` or `cdc.max_txn_delta_bytes` returns `Error::Unsupported` and sets `abort_only = true` (even mid-`UPDATE`, so a half-pushed retraction/insertion pair can never reach commit).
   - **Once `abort_only` is `true`**: Every subsequent operation except `abort()` (or `Drop`) fails with `Error::TxnNeedsAbort(txn_id)`.
   - **Commit failures**:
     - `CdcConsumerRaced` fails pre-commit and sets `abort_only = true` (`finished` remains `false`; `Drop` or explicit `abort()` undoes row versions).
     - Pre-commit errors (such as `max_txn_frame_bytes` exceeded in `prepare_commit_deltas`) fail before Stage 1; `commit()` consumes the handle and `Drop` runs `abort_internal` to undo row versions.
     - WAL durability failure in Stage 1/2 triggers durable `WalRecord::TxnAbort` cancellation (`CommitSlotGuard::finish_failed_commit`): if cancellation succeeds, the original error is returned and the transaction is marked aborted; if cancellation also fails, `finished` is set to `true` (preventing `Drop` from physically undoing versions) and `Error::CommitOutcomeUnknown` is returned.
     - Stage 3 CDC append failure returns `Error::CommittedWithDegradedCdc { txn_id, commit_ts, source }` — the transaction **is committed** and durable.

2. **SQL Explicit Transactions (`SqlSession` after `BEGIN`):**
   - **Parse / bind / plan errors** (`SqlParse`, `SqlPlan`, `TableNotFound` in `prepare()`): Run before touching the active transaction; the transaction stays in its prior state.
   - **Read queries** (`SELECT`, `EXPLAIN`, `SHOW`, `DESCRIBE`): Read errors leave the explicit transaction active and usable.
   - **Write DML (`INSERT`, `UPDATE`, `DELETE`)**: `execute_plan` wraps the statement in `OwnedTransaction::write_statement` ([`db.rs`](../src/db/mod.rs)). If the statement fails **before** mutating any row (`delta_rows` unchanged) with one of the clean errors above (or an expression error before the first write), the transaction stays **active and usable**. If the statement fails **after** mutating one or more rows (`delta_rows` changed), `write_statement` sets `abort_only = true` even for `UniqueViolation` or `WriteConflict`—because `fdb` does not support per-statement savepoints—and all subsequent statements except `ROLLBACK` return `Error::TxnNeedsAbort`.
   - **`COMMIT` / `ROLLBACK` execution**: In `execute_plan`, `ensure_active()` runs first for every statement except `ROLLBACK`, so `COMMIT` on an `abort_only` transaction returns `TxnNeedsAbort` **without** removing `active_txn` (the session stays in the transaction until `ROLLBACK`). When `COMMIT` or `ROLLBACK` actually runs on an active transaction, `active_txn.take()` removes it from the session regardless of whether `commit()`/`abort()` returns `Ok` or `Err`.
   - **Autocommit SQL statements**: Run inside a temporary `OwnedTransaction` (or `ReadOnlyGuard` for reads) that commits on `Ok` and aborts/releases on `Err`. The `SqlSession` always remains clean (`in_transaction() == false`).

### Caller Decision Flow

```mermaid
flowchart TD
    ERR["Operation returned Err(err)"] --> CAT{"Which error class?"}
    CAT -- "CommittedWithDegradedCdc" --> NO_RETRY["DO NOT RETRY write.\nRecord commit_ts; schedule reopen to\nre-project WAL tail into CDC."]
    CAT -- "CommitOutcomeUnknown" --> REOPEN["Release Database handle and reopen\nfor WAL recovery; inspect app state\nbefore deciding whether to retry."]
    CAT -- "RecoveryRequired" --> REOPEN_REC["Release Database handle and reopen\nto run crash recovery on table/index."]
    CAT -- "WriteConflict / CdcConsumerRaced" --> ABORT_RETRY["Abort txn (ROLLBACK) and retry\nfrom a fresh snapshot."]
    CAT -- "TxnNeedsAbort" --> ROLLBACK["Call abort() or SQL ROLLBACK;\nstart a new transaction."]
    CAT -- "UnsupportedFileFormat /\nUnsupportedFormatVersion" --> MIGRATE["Do not modify files.\nExport with matching build and reload."]
    CAT -- "CorruptPage / CorruptWal /\nCdcCorrupt / SpillCorrupt" --> INSPECT["Stop writes; run pax-inspect verify\nand restore/recover from backup or WAL."]
    CAT -- "Schema / SQL / Constraint /\nSlot / Config error" --> FIX["Fix caller input, schema, config,\nor re-prepare statement; txn may stay\nusable if 0 rows mutated."]
```

---

## Complete Variant Reference

All 41 variants of `Error` ([`error.rs`](../src/error.rs)) are grouped below into eight categories.

### 1. I/O, Arrow, and Configuration

| Variant | `Display` Format | Meaning & Modules Raising It | Retryable? | Txn / Session Usability | Recommended Caller Action |
| --- | --- | --- | --- | --- | --- |
| `Io(io::Error)` | `I/O error: <e>` | Underlying OS/filesystem failure (open, read, write, `fdatasync`, lock contention `WouldBlock`, `ENOSPC`, permissions, thread spawn). Raised via `?` across [`db.rs`](../src/db/mod.rs), [`disk.rs`](../src/storage/disk.rs), [`wal/manager.rs`](../src/wal/manager.rs), [`cdc/log.rs`](../src/cdc/log.rs), [`cdc/segment.rs`](../src/cdc/segment.rs), [`cdc/manifest.rs`](../src/cdc/manifest.rs), [`spill/manager.rs`](../src/exec/spill/manager.rs), [`spill/run_file.rs`](../src/exec/spill/run_file/mod.rs), [`hint_sweeper.rs`](../src/mvcc/hint_sweeper.rs). Also returned directly by `acquire_directory_lock` ([`db.rs`](../src/db/mod.rs)) as `WouldBlock` after 50 × 10 ms retries. | Depends on `io::ErrorKind` (e.g., `WouldBlock`, `Interrupted`, transient `ENOSPC` after freeing disk). | On read/open: session unchanged. On storage write: sets `abort_only`. On commit: WAL cancellation runs (`Io` returned only if cancel succeeded; otherwise `CommitOutcomeUnknown`). | Inspect `err.kind()`. For `WouldBlock` on open, close the other handle/process holding `fdb.lock`. For `ENOSPC`/disk errors, check filesystem health and free space. |
| `Arrow(ArrowError)` | `Arrow error: <e>` | Apache Arrow array/batch construction, kernel, or schema failure. Raised via `?` across [`exec/batch.rs`](../src/exec/batch.rs), [`exec/mod.rs`](../src/exec/mod.rs), [`exec/vec_expr.rs`](../src/exec/vec_expr/mod.rs), [`exec/pipeline/`](../src/exec/pipeline/), [`page/pax_leaf.rs`](../src/page/pax_leaf.rs), [`dbsp/zset.rs`](../src/dbsp/zset.rs), [`sql/executor.rs`](../src/sql/executor.rs). | No (usually a data/type/overflow or internal invariant issue). | Read/query failure leaves explicit txn usable. Write-path failure sets `abort_only`. | Inspect inner `ArrowError` via `Error::source()` or `Display`. Fix query/data or report a bug if triggered by valid SQL. |
| `InvalidConfig(String)` | `invalid configuration: <msg>` | Invalid open-time setting or invalid API precondition. Raised by `validate_page_size` ([`page/mod.rs`](../src/page/mod.rs)), `ExecutionConfig::validate` ([`exec/mod.rs`](../src/exec/mod.rs)), `CdcConfig::validate` ([`cdc/mod.rs`](../src/cdc/mod.rs)), and internal preconditions in `TxnManager::commit` ([`mvcc/txn.rs`](../src/mvcc/txn.rs)), `PaxLeafRef::to_arrow_record_batch` ([`page/pax_leaf.rs`](../src/page/pax_leaf.rs)), `WalManager::replace_with_checkpoint` ([`wal/manager.rs`](../src/wal/manager.rs)). | No (until configuration or arguments are corrected). | No database opened / no transaction mutated. | Fix the rejected field per [CONFIGURATION.md](CONFIGURATION.md). |

### 2. On-Disk Compatibility and Corruption

| Variant | `Display` Format | Meaning & Modules Raising It | Retryable? | Txn / Session Usability | Recommended Caller Action |
| --- | --- | --- | --- | --- | --- |
| `UnsupportedFileFormat { found, expected }` | `file magic "<found>" (hex 0x..) was written by an incompatible fdb on-disk format (expected "<expected>", hex 0x..); fdb has no in-place migration or downgrade -- export the data with a build that reads that format and reload it here` | `data.pax` page 0 carries an unrecognized 8-byte file magic (not `FDBPAX02`). Raised by `MetaPageData::read_from` ([`page/meta.rs`](../src/page/meta.rs)) and propagated during recovery ([`wal/recovery.rs`](../src/wal/recovery.rs)). | No. | `Database::open` fails before returning a handle. | Verify the directory is an `fdb` database; if created by an incompatible build, export with that build and reload. See [`STORAGE_FORMAT.md`](STORAGE_FORMAT.md). |
| `UnsupportedFormatVersion { found, expected }` | `on-disk format version <found> is not supported by this build (expected <expected>); fdb has no in-place migration or downgrade, and a checkpoint cannot convert between versions -- export the data with a build that reads version <found> and reload it here` | Stored format version in `MetaPage`, `CatalogPage`, `cdc/manifest.current`, or `.clog` segment header does not match this binary's expected version. Raised in [`page/meta.rs`](../src/page/meta.rs), [`wal/recovery.rs`](../src/wal/recovery.rs), [`cdc/manifest.rs`](../src/cdc/manifest.rs), [`cdc/segment.rs`](../src/cdc/segment.rs). | No. | `Database::open` fails before returning a handle. | Use a build matching format version `<found>` to export data, then load into a new database directory. |
| `CorruptPage { page_id, reason }` | `corrupt page <id>: <reason>` | Page magic, CRC32C checksum, `PageType`, header bounds, PAX column directory, overflow chain, B+ tree internal/leaf, or catalog/meta layout failed integrity validation. Raised across [`page/mod.rs`](../src/page/mod.rs), [`page/meta.rs`](../src/page/meta.rs), [`page/pax_leaf.rs`](../src/page/pax_leaf.rs), [`page/btree_internal.rs`](../src/page/btree_internal.rs), [`page/index_page.rs`](../src/page/index_page.rs), [`page/varlen.rs`](../src/page/varlen.rs), [`storage/disk.rs`](../src/storage/disk.rs), [`storage/buffer_pool.rs`](../src/storage/buffer_pool.rs), [`btree/mod.rs`](../src/btree/mod.rs), [`index/mod.rs`](../src/index/mod.rs), [`wal/recovery.rs`](../src/wal/recovery.rs), [`bin/pax-inspect.rs`](../src/bin/pax-inspect.rs). | No. | On open: fails. On read: txn technically stays active but storage is damaged. On write: sets `abort_only`. | Stop writes immediately, close the handle, run `pax-inspect verify`, and restore from backup (or inspect WAL recovery). |
| `CorruptWal { offset, reason }` | `corrupt WAL at offset <offset>: <reason>` | Invalid WAL record tag, truncated payload, bad frame checksum/header (non-tail corruption), or malformed record decoding. Raised by [`wal/record.rs`](../src/wal/record.rs) and [`wal/recovery.rs`](../src/wal/recovery.rs). | No. | `Database::open` fails during WAL replay. | Run `pax-inspect wal` and `pax-inspect verify` on a copy of the database directory; restore from backup. |
| `SpillCorrupt { path, reason }` | `corrupt spill file '<path>': <reason>` | Temporary `.run` spill file failed magic, checksum, framing, or EOF truncation checks when read back. Raised by [`exec/spill/mod.rs`](../src/exec/spill/mod.rs) (`spill_corrupt` / `map_spill_read_error`, called from [`exec/spill/run_file.rs`](../src/exec/spill/run_file/mod.rs)) and [`exec/spill/merge.rs`](../src/exec/spill/merge/mod.rs). | Query may be retried if caused by external interference in `spill_dir`, after diagnosing disk/filesystem. | Read query fails; explicit txn remains usable (spill files are ephemeral and unlinked on drop). | Check `exec.spill_dir` disk health and ensure no external process modifies or cleans `<db_dir>/tmp_spill` or the configured spill root. |
| `CdcCorrupt { path, offset, reason }` | `corrupt CDC file '<path>' at offset <offset>: <reason>` | Invalid magic, header/frame/footer CRC mismatch, segment ID mismatch, or unexpected truncation in `<db_dir>/cdc/manifest.current` or `seg_*.clog`. Raised by [`cdc/segment.rs`](../src/cdc/segment.rs), [`cdc/manifest.rs`](../src/cdc/manifest.rs), [`cdc/log.rs`](../src/cdc/log.rs), [`cdc/reader.rs`](../src/cdc/reader.rs). Note: at open, a corrupt `manifest.current` falls back to `.tmp` or segment scan (degraded), whereas a corrupt header on a present referenced `.clog` segment fails open to avoid destroying recoverable data. | No (without operator repair). | On open: fails. On `CdcReader` read: reader fails; database transactions unaffected. On Stage 3 append: wrapped in `CommittedWithDegradedCdc`. | Run `pax-inspect verify`; inspect the named `.clog` file at `<offset>` before removing or restoring from backup. |
| `ViewCheckpointCorrupt { view, path, reason }` | `corrupt checkpoint of materialized view '<view>' in '<path>': <reason>` | `manifest.current` or a run it names under `<db_dir>/views/` is damaged, missing, or does not match the view's definition. Raised by [`dbsp/checkpoint.rs`](../src/dbsp/checkpoint.rs) and [`db/view_recovery.rs`](../src/db/view_recovery.rs). | No. | `Database::open` fails and leaves all files in place. | Follow [Restore or rebuild a materialized view](OPERATIONS.md#restore-or-rebuild-a-materialized-view). |

### 3. Catalog and Schema

| Variant | `Display` Format | Meaning & Modules Raising It | Retryable? | Txn / Session Usability | Recommended Caller Action |
| --- | --- | --- | --- | --- | --- |
| `InvalidSchema(String)` | `invalid schema: <msg>` | Invalid table/column/index/view definition, duplicate/reserved column name, schema too wide for `page_size`, wrong value count, out-of-bounds column/projection index, or schema decode error. Raised across [`types.rs`](../src/types.rs), [`db.rs`](../src/db/mod.rs), [`page/pax_leaf.rs`](../src/page/pax_leaf.rs), [`page/meta.rs`](../src/page/meta.rs), [`btree/mod.rs`](../src/btree/mod.rs), [`index/key.rs`](../src/index/key.rs), [`cdc/codec.rs`](../src/cdc/codec.rs), [`exec/batch.rs`](../src/exec/batch.rs), [`exec/mod.rs`](../src/exec/mod.rs), [`exec/pipeline/`](../src/exec/pipeline/), [`exec/spill/`](../src/exec/spill/), [`dbsp/`](../src/dbsp/). | No. | Clean rejection: direct Rust txn stays usable; explicit SQL txn stays usable if 0 rows were mutated. | Fix the table schema, column projection, or row arity. |
| `TypeMismatch { column, expected, actual }` | `type mismatch for column '<column>': expected <expected>, got <actual>` | Supplied `Value` or Arrow array type does not match the column's `DataType`. Raised by [`types.rs`](../src/types.rs), [`page/pax_leaf.rs`](../src/page/pax_leaf.rs), [`exec/mod.rs`](../src/exec/mod.rs), [`dbsp/zset.rs`](../src/dbsp/zset.rs). | No. | Clean rejection: direct Rust txn stays usable; explicit SQL txn stays usable if 0 rows were mutated. | Convert or supply a `Value` matching `<expected>`. |
| `NotNullViolation { column }` | `NOT NULL constraint violated for column '<column>'` | `Value::Null` supplied for a `NOT NULL` column on insert, update, or `CREATE TABLE` default validation. Raised by [`types.rs`](../src/types.rs), [`page/pax_leaf.rs`](../src/page/pax_leaf.rs), [`sql/binder.rs`](../src/sql/binder/mod.rs). | No. | Clean rejection: direct Rust txn stays usable; explicit SQL txn stays usable if 0 rows were mutated (otherwise `abort_only`). | Provide a non-NULL value for `<column>` or alter the schema. |
| `TableNotFound(String)` | `table '<name>' not found` | Named table (or table/view for `DESCRIBE`) does not exist in the catalog. Raised by [`db.rs`](../src/db/mod.rs), [`sql/binder.rs`](../src/sql/binder/mod.rs), [`sql/executor.rs`](../src/sql/executor.rs), [`bin/pax-inspect.rs`](../src/bin/pax-inspect.rs). | No (unless waiting on DDL). | Txn and session remain usable. | Check table name / case folding or create the table first. |
| `TableIdNotFound(TableId)` | `table id <id> not found` | Numeric `TableId` is not present in the catalog (e.g., table was dropped or ID is invalid). Raised by `Database::get_table_handle` / `alter_table_add_column` ([`db.rs`](../src/db/mod.rs)). | No. | Txn and session remain usable. | Refresh `TableId` via `Database::table_id(name)`. |
| `TableAlreadyExists(String)` | `table '<name>' already exists` | `create_table` or `CREATE TABLE` (without `IF NOT EXISTS`) attempted to create a table whose name already exists. Raised by [`db.rs`](../src/db/mod.rs) and [`sql/executor.rs`](../src/sql/executor.rs). | No. | Session remains usable (DDL runs outside explicit transactions). | Use `CREATE TABLE IF NOT EXISTS` or choose another name. |
| `IndexNotFound(String)` | `index '<name>' not found` | Named index does not exist (`drop_index`, `DROP INDEX`, `SHOW INDEXES`). Raised by [`db.rs`](../src/db/mod.rs) and [`sql/executor.rs`](../src/sql/executor.rs). | No. | Session remains usable. | Use `DROP INDEX IF EXISTS` or verify the index name with `SHOW INDEXES`. |
| `IndexIdNotFound(IndexId)` | `index id <id> not found` | Numeric `IndexId` is not present in the catalog. Raised by `Database::get_index_handle` ([`db.rs`](../src/db/mod.rs)). | No. | Txn and session remain usable. | Refresh `IndexId` from the catalog. |
| `IndexAlreadyExists(String)` | `index '<name>' already exists` | `create_index` or `CREATE INDEX` (without `IF NOT EXISTS`) attempted to create an index whose name already exists. Raised by [`db.rs`](../src/db/mod.rs) and [`sql/executor.rs`](../src/sql/executor.rs). | No. | Session remains usable. | Use `CREATE INDEX IF NOT EXISTS` or choose another name. |
| `UniqueViolation { index, table }` | `duplicate key value violates unique constraint '<index>' on table '<table>'` | Insert, update, or `CREATE UNIQUE INDEX` backfill encountered an already-visible row with the same non-NULL key in a `PRIMARY KEY` or `UNIQUE` index. Raised by [`db.rs`](../src/db/mod.rs) (`create_index`, `TxnState::insert`, `TxnState::update`). | No (for the same key). | Clean rejection on direct Rust API (`insert`/`update` leaves txn usable). In explicit SQL `BEGIN..COMMIT`: txn stays usable if 0 rows were mutated by the statement, or becomes `abort_only` if >= 1 row was already mutated before the conflict. | Handle duplicate key in application logic or use SQL `INSERT ... ON CONFLICT DO NOTHING / DO UPDATE`. |
| `IndexKeyTooLarge { len, max }` | `index key length <len> bytes exceeds maximum <max> bytes` | Encoded secondary index key + 8-byte `RowId` suffix exceeds the per-page maximum for `page_size`. Raised by [`index/key.rs`](../src/index/key.rs) and [`index/mod.rs`](../src/index/mod.rs). | No (for the same value and page size). | Clean rejection: direct Rust txn stays usable; explicit SQL txn stays usable if 0 rows were mutated. | Shorten the indexed column value, avoid indexing large blobs, or recreate the database with a larger `page_size`. |

### 4. Transactions, Concurrency, and Commit Outcomes

| Variant | `Display` Format | Meaning & Modules Raising It | Retryable? | Txn / Session Usability | Recommended Caller Action |
| --- | --- | --- | --- | --- | --- |
| `WriteConflict { row_id, holder }` | `MVCC write-write conflict on row <row_id> (conflicting txn <holder>)` | First-committer-wins Snapshot Isolation conflict: another concurrent or newer committed transaction modified the same `row_id` or inserted a conflicting key in a `UNIQUE` index. Raised by [`mvcc/txn.rs`](../src/mvcc/txn.rs) (`check_write_conflict`) and [`db.rs`](../src/db/mod.rs) (`check_unique_prefix`). | **Yes** — from a fresh transaction/snapshot. | Direct Rust txn stays active (the single conflicting mutation was rejected cleanly), though retrying the same row in the same snapshot will continue to conflict. In explicit SQL, txn becomes `abort_only` if the statement already mutated an earlier row. | Abort the transaction (`abort()` / `ROLLBACK`) and retry the logical operation from a new transaction/snapshot with bounded backoff. |
| `TxnNotActive(TxnId)` | `transaction <id> is not active` | Operation attempted on a transaction that has already committed, aborted, or is not in `TxnStatus::Active`. Raised by `TxnState::ensure_active` ([`db.rs`](../src/db/mod.rs)) and `TxnManager` ([`mvcc/txn.rs`](../src/mvcc/txn.rs)). | No (for this handle). | Transaction is already finished. | Start a new transaction (`begin_txn()` / `begin_owned_txn()` / `BEGIN`). |
| `TxnNeedsAbort(TxnId)` | `transaction <id> must abort after a failed write` | Transaction was previously latched `abort_only` after a partial or non-clean write error (including multi-row SQL DML failure after >= 1 row mutated, CDC delta cap breach, or `CdcConsumerRaced`). Raised by `TxnState::ensure_active` ([`db.rs`](../src/db/mod.rs)). | No (for this txn); retry work in a new txn after aborting. | Transaction cannot perform any read, write, or commit. In `SqlSession`, `session.in_transaction()` stays `true` until `ROLLBACK`. | Call `txn.abort()` or execute `ROLLBACK;`, then open a new transaction if retrying. |
| `CommitOutcomeUnknown { txn_id, commit_error, abort_error }` | `transaction <id> outcome is unknown; reopen for recovery (commit: <commit_error>, abort: <abort_error>)` | Stage 1/2 WAL commit durability failed **and** the follow-up durable `WalRecord::TxnAbort` cancellation also failed. A commit record may or may not have reached disk. Raised by `CommitSlotGuard::finish_failed_commit` ([`db.rs`](../src/db/mod.rs)). | **Do NOT blindly retry.** | Transaction is marked `finished = true` so `Drop` will not physically undo its versions; its row versions stay invisible to live snapshots until recovery resolves them. In `SqlSession`, `active_txn` has been cleared. | Release all `Arc<Database>` handles (including sessions and owned transactions), reopen the database to run WAL recovery, and query application state (e.g., via an idempotency key) before deciding whether to retry. |
| `CommittedWithDegradedCdc { txn_id, commit_ts, source }` | `transaction <id> IS COMMITTED and durable at commit_ts <ts> -- do NOT retry it; ...` (or `the schema change IS COMMITTED and durable at commit_ts <ts> -- do NOT retry it; ...` when `txn_id.is_none()`) | The transaction (or DDL schema change) **committed durably and is visible**, but Stage 3 failed to append its frame to `<db_dir>/cdc/`. `CdcLog` is now marked degraded and refuses further appends to avoid silent stream gaps. Raised by `TxnState::commit` and `Database::append_ddl_cdc_frame` ([`db.rs`](../src/db/mod.rs)). | **NEVER retry the write** — it is already committed! | Transaction is finished and committed (`SqlSession` cleared `active_txn`). Later commits while CDC is retryably degraded will also return `CommittedWithDegradedCdc` until reopen. | Treat the write/DDL as succeeded, record `commit_ts`, inspect `db.cdc_degradation()`, fix the underlying cause (e.g., free disk space), and reopen the database so WAL-tail projection heals CDC. |
| `CdcConsumerRaced { txn }` | `transaction <id> is NOT committed: a CDC consumer (durable slot or materialized view) was registered after the transaction had already discarded its logical deltas, so it cannot emit a correct change frame -- abort and retry it; the retry records its deltas` | A durable CDC slot, materialized view, or explicit `CdcConfig` update enabled one of the tables this transaction had already mutated while unwatched (skipping `pending_deltas`). Raised by `TxnState::commit` ([`db/txn.rs`](../src/db/txn.rs)). Transactions touching only unrelated unwatched tables are unaffected. | **Yes** — immediately in a fresh transaction. | Transaction is **not** committed (`abort_only = true`; `commit()` consumes the handle and `Drop` undoes writes; in `SqlSession`, `active_txn` was taken by `COMMIT` and dropped/aborted). | Retry the transaction; the fresh transaction latches the updated `RecordingPolicy`, records deltas for the enabled table, and succeeds. |

### 5. Storage Engine, Buffer Pool, and Recovery State

| Variant | `Display` Format | Meaning & Modules Raising It | Retryable? | Txn / Session Usability | Recommended Caller Action |
| --- | --- | --- | --- | --- | --- |
| `PageFull { page_id }` | `page <id> is full` | Two cases: (1) **Escapes to callers** when `CatalogData::write_to` ([`page/meta.rs`](../src/page/meta.rs)) cannot fit all serialized table/index/view metadata into the single catalog page (`page_size - 36` bytes; the text of every materialized view counts, and the DDL statement has no effect), or if a B+ tree split retry loop in [`btree/mod.rs`](../src/btree/mod.rs) exhausts retries. (2) **Internal signal** in [`page/pax_leaf.rs`](../src/page/pax_leaf.rs), [`page/btree_internal.rs`](../src/page/btree_internal.rs), [`page/index_page.rs`](../src/page/index_page.rs), normally caught by [`btree/mod.rs`](../src/btree/mod.rs) and [`index/mod.rs`](../src/index/mod.rs) to trigger compaction or page splits. | No (for catalog full); possibly if caused by transient split exhaustion. | On DDL catalog full: DDL fails before commit; session usable. On row write: sets `abort_only`. | For `page_id == PageId::CATALOG` (`page 1`), drop unused tables/indexes/views or migrate to a database with a larger `page_size` (e.g., 64 KiB). |
| `PageVersionChainFull { page_id, row_id }` | `page <id> cannot split single row <row_id> MVCC version chain` | All live MVCC versions of a single `row_id` filled an entire PAX leaf page; because all versions of a `RowId` are co-located on one leaf, the leaf cannot split. Raised by `PaxLeafMut::split_into` ([`page/pax_leaf.rs`](../src/page/pax_leaf.rs)). | Yes, **after** ending long-lived snapshots and running `VACUUM`. | Sets `abort_only` on the writing transaction. | Abort the transaction, finish or drop long-lived read transactions/streams pinning `oldest_active_read_ts`, run `VACUUM <table>`, then retry. |
| `BufferPoolFull` | `buffer pool has no unpinned frames to evict` | Clock-sweep eviction could not find any unpinned frame to load a new page (all frames are concurrently pinned by active latches/operations). Raised by `BufferPool::evict_frame` ([`storage/buffer_pool.rs`](../src/storage/buffer_pool.rs)). Note: `replace_page` catches this and falls back to write-through. | Yes (transient under burst concurrency, or raise `buffer_pool_pages`). | On read: txn stays usable. On write: sets `abort_only`. | Reduce concurrent active operations, finish open cursors promptly, or increase `DbConfig::buffer_pool_pages` (default 512). |
| `PagePinned(PageId)` | `cannot free pinned page <id>` | `BufferPool::free_pages_with_wal` refused to reclaim a page whose `pin_count != 0` (typically during `DROP TABLE` / `DROP INDEX`). Raised by `BufferPool::ensure_unpinned` ([`storage/buffer_pool.rs`](../src/storage/buffer_pool.rs)). | Yes, once pins are released. | DDL fails; session usable. | Ensure no concurrent scans or background readers pin the target pages and retry the drop. |
| `ScanCursorFailed` | `scan cursor cannot resume after a failed read` | Caller polled a [`PaxRangeCursor`](../src/exec/mod.rs) (or pipeline `PaxScan` cursor) again after a previous poll had already returned `Err`. Raised by [`exec/mod.rs`](../src/exec/mod.rs) and [`exec/pipeline/scan.rs`](../src/exec/pipeline/scan.rs). | No (for that cursor instance). | Cursor is permanently terminated; the parent `Transaction` remains usable. | Drop the failed cursor and open a new scan cursor if appropriate. |
| `RecoveryRequired(TableId)` | `table <id> requires reopening the database for recovery` | A structural B+ tree or secondary index split failed mid-flight (`structure_failed = true`), or a `DROP TABLE` failed after mutating the in-memory catalog (`incomplete_drop = Some(table_id)`). Subsequent table/index operations, DDL, and `checkpoint()` refuse to run until WAL recovery repairs on-disk state. Raised by [`btree/mod.rs`](../src/btree/mod.rs), [`index/mod.rs`](../src/index/mod.rs), and [`db.rs`](../src/db/mod.rs). | Only **after reopening** the database. | Affected table/index, DDL, and `checkpoint()` are blocked; writes set `abort_only`. | Drop all `Arc<Database>` references and call `Database::open` to replay `wal.log` and restore structural consistency. |

### 6. Execution Resources, Cancellation, and Unsupported Operations

| Variant | `Display` Format | Meaning & Modules Raising It | Retryable? | Txn / Session Usability | Recommended Caller Action |
| --- | --- | --- | --- | --- | --- |
| `MemoryLimitExceeded { requested, limit }` | `execution memory limit exceeded (requested <requested> bytes, limit <limit> bytes)` | A pipeline operator's memory reservation exceeded `ExecutionConfig::memory_limit_bytes` even after attempting to spill (or a single unspillable allocation such as a single huge row/group/merge buffer exceeded the cap). Also raised for a deeply nested statement whose temporary stack segments do not fit the budget ([`stack.rs`](../src/stack.rs)). Raised by [`exec/spill/memory.rs`](../src/exec/spill/memory.rs), [`exec/spill/merge.rs`](../src/exec/spill/merge/mod.rs), [`exec/spill/run_file.rs`](../src/exec/spill/run_file/mod.rs), [`exec/pipeline/agg.rs`](../src/exec/pipeline/agg/mod.rs), [`exec/pipeline/sort.rs`](../src/exec/pipeline/sort/mod.rs), [`exec/pipeline/window.rs`](../src/exec/pipeline/window/mod.rs). | Yes, if caused by concurrent query load; otherwise increase budget or simplify query. | Read query fails; explicit txn stays usable. On SQL write (`INSERT .. SELECT`, `UPDATE`, `DELETE`): stays usable if 0 rows mutated, else `abort_only`. | Retry when concurrent OLAP load drops, lower `exec.spill_trigger_ratio`, raise `exec.memory_limit_bytes`, or narrow the query (`LIMIT`, fewer columns). |
| `Cancelled` | `query cancelled` | Cooperative cancellation via `CancelToken::cancel()` or `SqlBatchStream::cancel()` interrupted an eager breaker stage or pipeline operator. Raised across [`exec/pipeline/scheduler.rs`](../src/exec/pipeline/scheduler/mod.rs), [`exec/pipeline/plan.rs`](../src/exec/pipeline/plan.rs), [`exec/pipeline/agg.rs`](../src/exec/pipeline/agg/mod.rs), [`exec/pipeline/join.rs`](../src/exec/pipeline/join/mod.rs), [`exec/pipeline/sort.rs`](../src/exec/pipeline/sort/mod.rs), [`exec/pipeline/spool.rs`](../src/exec/pipeline/spool.rs), [`exec/pipeline/window.rs`](../src/exec/pipeline/window/mod.rs), [`exec/spill/merge.rs`](../src/exec/spill/merge/mod.rs). | Yes (with a fresh `CancelToken`). | Stream terminates and releases any owned `ReadOnlyGuard`; explicit txn stays usable. Note: calling `SqlBatchStream::next_batch()` *after* `stream.cancel()` returns `None`, whereas cancelling during eager breaker execution (`execute_stream_params_with_token`) or while a worker is inside an operator returns `Err(Error::Cancelled)`. | Treat as expected caller-initiated abort; issue a new query with a new `CancelToken` if needed. |
| `Unsupported(String)` | `unsupported: <msg>` | Operation exceeds an engine limit or hits an unsupported feature/type. Notable caller-visible causes: exceeding `cdc.max_txn_delta_rows`, `cdc.max_txn_delta_bytes`, or `cdc.max_txn_frame_bytes` ([`db.rs`](../src/db/mod.rs)); single WAL/CDC frame exceeding `u32::MAX` or `MAX_FRAME_PAYLOAD_LEN` ([`wal/manager.rs`](../src/wal/manager.rs), [`wal/record.rs`](../src/wal/record.rs), [`cdc/segment.rs`](../src/cdc/segment.rs), [`cdc/codec.rs`](../src/cdc/codec.rs)); unsupported Arrow/data type or operator mode ([`exec/`](../src/exec/), [`page/pax_leaf.rs`](../src/page/pax_leaf.rs), [`index/key.rs`](../src/index/key.rs), [`dbsp/zset.rs`](../src/dbsp/zset.rs), [`sql/types.rs`](../src/sql/types.rs)); reserving a system DDL `commit_ts` while user commit slots are not drained ([`mvcc/txn.rs`](../src/mvcc/txn.rs)). | No (unless splitting oversized transactions or raising CDC limits). | CDC delta-cap breaches in `push_delta` set `abort_only = true`. Pre-commit frame-size breaches fail before Stage 1 (handle consumed/aborted). Read/query `Unsupported` leaves explicit txn usable. | For CDC transaction limits, split bulk writes into smaller commits or adjust `CdcConfig` (see [CONFIGURATION.md](CONFIGURATION.md)). Otherwise adjust the unsupported query/type. |

### 7. CDC Consumer Slots

| Variant | `Display` Format | Meaning & Modules Raising It | Retryable? | Txn / Session Usability | Recommended Caller Action |
| --- | --- | --- | --- | --- | --- |
| `CdcSlotExpired { slot, requested_ts, min_available_ts }` | `CDC slot '<slot>' requested commit_ts <requested_ts>, which was evicted (min available: <min_available_ts>)` | Requested starting timestamp (from a lagging durable slot or an unpinned ad-hoc `CdcReader`) has already been evicted by `cdc.max_retention_bytes` retention GC. For a view slot, its output exceeded `cdc.view_max_retention_bytes` or can no longer be computed. Raised by [`cdc/log.rs`](../src/cdc/log.rs) and [`cdc/reader.rs`](../src/cdc/reader.rs). | No (history is permanently gone). | No database transaction affected. | Drop and recreate the slot using `Database::create_cdc_slot_with_snapshot` or `create_view_cdc_slot_with_snapshot`, perform a fresh snapshot bootstrap, and consider raising `cdc.max_retention_bytes`. See [`CDC.md`](CDC.md). |
| `CdcInvalidSubscription` | Invalid CDC subscription | Invalid scope, start or predicate. | No | Enrollment failed. | Check table IDs, Boolean SQL and coverage. |
| `CdcBootstrapPending` | Incomplete slot bootstrap | Snapshot has no confirmed installation. | No | Reader refused. | Complete the successful scan after durable installation or replace the generation. |
| `CdcStaleGeneration` | Stale generation | Handle belongs to a removed generation. | No | No bookmark change. | Inspect the live slot and destination identity. |
| `CdcRepairRequired { at_commit_ts, reason }` | `CDC log is incomplete from commit_ts <at_commit_ts>, reopen the database to repair it from the WAL: <reason>` | A base append needs recovery from `wal.log`, or a view output writer stalled. | Yes. | No bookmark change. The slot stays valid. | Fix the cause named by `reason`. Reopen for base log recovery. View writers retry automatically. |
| `CdcInvalidAck` | Invalid acknowledgement | Boundary regresses or differs from latest delivery. | No | No bookmark change. | Ack the latest delivered boundary after durable apply. |
| `CdcSlotNotFound(String)` | `CDC slot '<name>' not found` | `open_cdc_slot` or `drop_cdc_slot` referenced a slot name not present in `cdc/manifest.current`. Raised by [`cdc/log.rs`](../src/cdc/log.rs). | No. | No database transaction affected. | Check `Database::list_cdc_slots()` (note: a manifest rebuild from `.clog` segments after losing `manifest.current` drops all slot metadata). Recreate the slot if needed. |
| `CdcSlotAlreadyExists(String)` | `CDC slot '<name>' already exists` | `create_cdc_slot` or `create_cdc_slot_with_snapshot` attempted to create a slot whose name already exists. Raised by [`cdc/log.rs`](../src/cdc/log.rs). | No. | No database transaction affected. | Open the existing slot with `open_cdc_slot(name)`, or drop it first if re-bootstrapping. |

### 8. SQL Parse, Plan, and Execution

| Variant | `Display` Format | Meaning & Modules Raising It | Retryable? | Txn / Session Usability | Recommended Caller Action |
| --- | --- | --- | --- | --- | --- |
| `SqlParse(String)` | `SQL parse error: <msg>` | Syntax error from `sqlparser` (`PostgreSqlDialect`), empty statement, or multiple statements passed to a single-statement API (`execute` / `prepare`). Raised by [`sql/binder.rs`](../src/sql/binder/mod.rs). | No. | Explicit transaction and session remain untouched and usable. | Fix SQL syntax; use `SqlSession::execute_batch` for semicolon-separated multi-statement scripts. |
| `SqlPlan(String)` | `SQL plan error: <msg>` | Semantic binding, type inference, scope resolution, unsupported SQL construct (e.g. `DEFERRABLE` constraint, non-BTREE `USING` method, invalid view query), IR lowering/validation, decorrelation, or pipeline planning failure. Raised by [`sql/binder.rs`](../src/sql/binder/mod.rs), [`sql/ir/lower.rs`](../src/sql/ir/lower.rs), [`sql/ir/mod.rs`](../src/sql/ir/mod.rs), [`sql/ir/validate.rs`](../src/sql/ir/validate.rs), [`sql/opt/decorrelate.rs`](../src/sql/opt/decorrelate.rs), [`sql/planner.rs`](../src/sql/planner.rs), [`sql/views.rs`](../src/sql/views.rs), [`sql/types.rs`](../src/sql/types.rs), [`sql/executor.rs`](../src/sql/executor.rs), [`exec/pipeline/plan.rs`](../src/exec/pipeline/plan.rs), [`exec/vec_expr.rs`](../src/exec/vec_expr/mod.rs). | No. | Explicit transaction and session remain untouched and usable. | Fix the SQL query, column/table references, parameter types, or view definition. |
| `SqlExec(String)` | `SQL execution error: <msg>` | Runtime SQL, expression, prepared-statement invalidation, transaction-control, DDL-precondition, session-setting, and DBSP/Z-set overflow errors. Examples: division by zero, math domain errors (`SQRT(-1)`, `LN(0)`, invalid `LOG` base/argument, `POWER(0, -1)`, `MOD(x, 0)`), integer/aggregate/Z-set weight overflow, invalid parameter count/value, invalid or out-of-range session setting (`SET`), `max_recursion_rows` exceeded, deterministic multi-match error (`"UPDATE ... FROM matched a target row more than once"`), prepared statement invalidated after DDL (`ALTER TABLE`, `DROP TABLE`, `DROP INDEX`, `DROP MATERIALIZED VIEW`), `BEGIN` while already in a transaction, `COMMIT`/`ROLLBACK` with no active transaction, DDL/`TRUNCATE`/`VACUUM`/`CHECKPOINT` inside an explicit transaction block, `DROP TABLE`/`TRUNCATE`/`CREATE INDEX`/`DROP INDEX` while transactions are active or views depend on the table, or `execute_stream` called on a non-read statement. Raised across [`sql/executor.rs`](../src/sql/executor.rs), [`sql/expr.rs`](../src/sql/expr.rs), [`sql/settings.rs`](../src/sql/settings.rs), [`sql/mod.rs`](../src/sql/mod.rs), [`sql/types.rs`](../src/sql/types.rs), [`exec/vec_expr.rs`](../src/exec/vec_expr/mod.rs), [`exec/batch.rs`](../src/exec/batch.rs), [`exec/pipeline/`](../src/exec/pipeline/), [`exec/spill/merge.rs`](../src/exec/spill/merge/mod.rs), [`db.rs`](../src/db/mod.rs), [`cdc/mod.rs`](../src/cdc/mod.rs), [`dbsp/`](../src/dbsp/). | Depends on cause: **Yes** for `"prepared statement invalidated: ..."` (after re-preparing) or `"cannot drop/create ... while transactions are active"` (once active txns/streams finish); **No** for arithmetic/overflow/logic errors. | Read/DDL/pre-write errors leave an explicit txn usable. If raised mid-statement during explicit DML after >= 1 row was mutated, `write_statement` sets `abort_only`. | Re-prepare invalidated statements (`session.prepare(sql)`), finish active transactions/streams before DDL, or fix runtime data/expressions. |

---

## How SQL Errors Surface

### Through `SqlSession` ([`sql/mod.rs`](../src/sql/mod.rs), [`sql/executor.rs`](../src/sql/executor.rs))

`SqlSession` does **not** wrap storage or MVCC errors inside `Error::SqlExec`—they propagate with their original variants (for example, `UniqueViolation`, `WriteConflict`, `NotNullViolation`, `TxnNeedsAbort`, `MemoryLimitExceeded`, `Cancelled`, `CommittedWithDegradedCdc`, `CommitOutcomeUnknown`).

- **`prepare(sql)`**: Returns `SqlParse`, `SqlPlan`, or `TableNotFound` without touching `active_txn`.
- **`execute` / `execute_params` / `execute_prepared`**:
  - First validates `PreparedStatement` handle identity and catalog stamps (`validate_prepared` → `SqlExec("prepared statement invalidated: ...")` if a referenced table, index, or view changed or disappeared).
  - Resets `last_exec_stats` at the start of `execute_plan`.
  - Runs `txn.ensure_active()?` for any statement except `ROLLBACK` when an explicit transaction is open.
  - On autocommit DML, errors automatically invoke `txn.abort()?` before returning `Err(err)`.
  - On explicit DML, `OwnedTransaction::write_statement` latches `abort_only = true` if the statement fails after mutating at least one row.
- **`execute_batch(sql)`**: Splits on semicolons via `parse_sql_statements` and executes sequentially, **stopping at the first error**. Statements earlier in the batch have already committed (in autocommit mode) or remain buffered in the open explicit transaction.
- **`execute_stream*` / `SqlBatchStream`**:
  - Rejects non-read statements (`INSERT`/`UPDATE`/`DELETE`/DDL) immediately with `SqlExec("execute_stream only supports read queries (SELECT / EXPLAIN / SHOW / DESCRIBE)")`.
  - Runs eager upstream pipeline breakers (sorts, hash builds, spooled CTEs) during the `execute_*_stream*` call itself; errors there (including `Cancelled` from a pre-supplied `CancelToken` or `MemoryLimitExceeded`) return `Err` before a `SqlBatchStream` is constructed and release the `ReadOnlyGuard`.
  - During iteration (`next_batch()` / `Iterator::next`), catalog stamps are re-checked before every pipeline batch (`SqlExec("prepared statement invalidated: ...")` if `ALTER TABLE ADD COLUMN` or `DROP MATERIALIZED VIEW` ran concurrently). Any batch error terminates the stream (`StreamInner::Done`), releases any owned `ReadOnlyGuard`, and yields `Some(Err(err))`; subsequent polls return `None`.

### Through the `fdb-sql` CLI ([`bin/fdb-sql.rs`](../src/bin/fdb-sql.rs))

| Situation | Stderr Format | Exit Status / REPL Behavior |
| --- | --- | --- |
| Invalid CLI arguments (`--page-size abc`, unknown flag, missing `-c` argument) | `Error: <message>` | Exits immediately with status **`2`** (`-h` / `--help` exits `0`). |
| `Database::open` failure (e.g., invalid `--page-size 12000`, `WouldBlock`, corrupt file) | `Failed to open database '<dir>': <Error Display>` | Exits immediately with status **`1`**. |
| SQL parse, plan, or execution error in `-c "<sql>"` or piped (non-TTY) stdin | `Error: <Error Display>` | Stops processing the current chunk and exits with status **`1`**. |
| SQL error in interactive TTY REPL | `Error: <Error Display>` | Stops the remaining statements in that input chunk, prints the error, and **continues the REPL loop**. If inside an explicit transaction, the prompt remains `fdb*> ` (including when `abort_only`, until the user runs `ROLLBACK;`). |
| Unknown dot-command (e.g., `.foo`) | `Unknown command '.foo'. Type .help for available commands.` | Continues REPL loop. |

### Verified `fdb-sql` Examples

Running against a scratch database with `fdb-sql`:

```text
$ fdb-sql /path/to/db --page-size 12000 -c "SHOW TABLES;"
Failed to open database '/path/to/db': invalid configuration: page_size must be a power of 2 between 8192 and 65536, got 12000
# exit status: 1

$ fdb-sql /path/to/db -c "CREATE TABLE users (id BIGINT PRIMARY KEY, email VARCHAR NOT NULL UNIQUE); INSERT INTO users VALUES (1, 'a@example.com');"
CREATE TABLE
1 row(s) affected
# exit status: 0

$ fdb-sql /path/to/db -c "INSERT INTO users VALUES (2, 'a@example.com');"
Error: duplicate key value violates unique constraint 'users_email_key' on table 'users'
# exit status: 1

$ fdb-sql /path/to/db -c "SELEC 1;"
Error: SQL parse error: sql parser error: Expected: an SQL statement, found: SELEC at Line: 1, Column: 1
# exit status: 1
```

## Recursive and event-time errors

`Error::RecursionLimitExceeded` reports the CTE, attempted round count and limit. Check termination, especially for UNION ALL cycles. A synchronous maintenance failure aborts before commit. `Error::LateEvent` reports the source table and column, offending microsecond timestamp and floor. An older deletion or either side of an update can cause it. Retrying unchanged data cannot succeed while the constraint remains active. Invalid frame offsets and unsupported floor proofs are planning errors. Checked timestamp overflow is an execution error.
