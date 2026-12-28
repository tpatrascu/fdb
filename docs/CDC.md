# Logical Z-Set Change Data Capture (`src/cdc/`)

The logical CDC log is **Layer 2** of `fdb`'s three-layer architecture: a single, commit-ordered stream of pure Z-set deltas and schema lifecycle events that separates OLTP row storage from incremental consumers.

```mermaid
flowchart LR
    L1["Layer 1 — Relational PAX B+ Tree\n(data.pax + wal.log)\nrow_ids, xmin, xmax, user columns"]
    L2["Layer 2 — Logical Z-Set CDC Log\n(src/cdc/ writing db_dir/cdc/)\n.clog segments + manifest.current"]
    L3A["Layer 3a — Live DBSP Views\nMaterializedView (DbspCircuit + ColumnarSpine)\nSync & Async Refresh + View CDC"]
    L3B["Layer 3b — External Consumers\ndurable CdcSlot + CdcSlotReader"]
    L1 -- "commit-time consolidated Δ" --> L2
    L2 --> L3A
    L2 --> L3B
```

**Why weights do not live in base-table storage.** Layer 1 PAX leaf pages store purely relational row versions (`row_ids`, `xmin`, `xmax`, user columns) with zero per-slot multiplicity overhead. `VACUUM` reclaims dead MVCC row versions whenever the active snapshot horizon allows, independent of CDC consumer lag. Z-set multiplicities exist only in the CDC stream (where retention is pinned explicitly by durable slots or materialized views) and in snapshot readers that wrap relational `RecordBatch`es with unit `+1` weights via `ArrowZSetBatch::from_unweighted` ([`zset.rs`](../crates/fdb-query/src/dbsp/zset.rs)).

- Algebraic Z-sets, operators, and materialized views: [DBSP_ZSETS.md](DBSP_ZSETS.md).
- Exact `.clog` segment, frame, trailer, `manifest.current`, and WAL byte layouts: [STORAGE_FORMAT.md](STORAGE_FORMAT.md).
- Group-commit pipeline and MVCC visibility: [ARCHITECTURE.md](ARCHITECTURE.md), [TRANSACTIONS.md](TRANSACTIONS.md).
- Operational configuration and error catalog: [CONFIGURATION.md](CONFIGURATION.md), [OPERATIONS.md](OPERATIONS.md), [ERRORS.md](ERRORS.md).

---

## Follow a write through the commit and CDC pipeline

CDC configuration (`CdcConfig`) is an internal database catalog object persisted in `CatalogData` (`PageId(1)`), not an open-time `DbConfig` field. Its default capture mode is `CdcCaptureMode::Auto`: base tables are recorded **only** when explicitly included by `CdcConfig::capture` (`AllTables` or `Tables(...)`), referenced by an active durable base-table replication slot, referenced transitively by an active or seeding materialized view, or held in fail-closed `pending_disable` while a scope shrink persists to `manifest.current`. Constant views (`SELECT 1`) and 6C view-output slots never force base-table recording.

Every read/write transaction latches the current immutable `Arc<RecordingPolicy>` once when it begins (`TxnState::new` in [`db/txn.rs`](../src/db/txn.rs)):

- Mutations on tables **outside** the latched `CdcRecordingScope` skip copying rows into `pending_deltas`, skip reading old overflow chains on `DELETE` (`BTree::delete_row(..., false)`), and record the table ID in `dropped_delta_tables`.
- Mutations on tables **inside** the latched scope buffer `(Vec<Value>, Weight)` entries per `TableId` in `pending_deltas` and enforce both `CdcConfig::max_txn_delta_rows` and `CdcConfig::max_txn_delta_bytes`. Exceeding either cap fails the mutation immediately with `Error::Unsupported` and marks the transaction `abort_only` (nothing is durable).
- At commit, `prepare_commit_deltas` compares `dropped_delta_tables` against the live `RecordingPolicy`. Only if a newly registered slot, materialized view, or `set_cdc_config` call enabled one of the **specific tables** this transaction modified without buffering does `commit()` fail closed with `Error::CdcConsumerRaced`. Transactions touching unrelated unwatched tables commit cleanly. Setting `DbConfig::always_buffer_logical_deltas` or calling `Database::set_delta_buffering` buffers logical deltas in memory for matching tables so new consumers can attach without triggering `CdcConsumerRaced`, while still emitting zero WAL `LogicalDeltaChunk` or `.clog` frames whenever no consumer needs them. Conversely, if a table was disabled while the transaction was in flight (for example by `DROP MATERIALIZED VIEW` or `drop_cdc_slot`), `prepare_commit_deltas` drops its buffered deltas so zero post-drop frames are emitted.

At `TxnState::commit` ([`db.rs`](../src/db/mod.rs)):

```mermaid
flowchart TB
    PREP["Pre-commit (outside commit locks)\nconsolidate_pending_deltas per TableId (src/cdc/mod.rs)\npad ALTER-added columns, fold identical tuples,\ndrop net-zero weights, encode bounded LogicalDeltaChunks,\nverify check_cdc_frame_fits (<= max_txn_frame_bytes)"]
    ROT["Pre-rotate off sequencer\nCdcLog::prepare_append (src/cdc/log.rs)\nseals and rotates active .clog if needed\nbefore acquiring commit_assign_lock"]
    S1["Stage 1 (commit_assign_lock)\nreserve monotonic commit_ts;\nbuffer LogicalDeltaChunk(s) + TxnCommit\nvia wal.buffer_batch_with_tail (no I/O under lock)"]
    S2["Stage 2 (unlocked under group commit)\noptional auto-spill write + one group fdatasync epoch\nvia wal.flush_up_to(lsn)"]
    S3["Stage 3 (commit_publish_state, strict commit_ts order)\n1. txn_mgr.publish_commit\n2. cdc.append_committed -> cdc/seg_*.clog\n3. apply synchronous DBSP views"]
    PREP --> ROT --> S1 --> S2 --> S3
```

Key invariants of the commit pipeline:

1. **Per-table consolidation (`consolidate_pending_deltas` in [`mod.rs`](../src/cdc/mod.rs)):** Tables are processed in ascending `TableId` order. Rows written prior to an `ALTER TABLE ADD COLUMN` are padded with the added column's default (or `Value::Null`). Identical tuples are folded in a `BTreeMap<RowTuple, Weight>` using `OrdValue` total ordering (IEEE-754 `total_cmp` for floats, so `-0.0` and `+0.0` stay distinct and identical `NaN` bit patterns fold together; `Value::Null == Value::Null`) with checked `i64` addition. Every row whose net weight cancels to `0` is removed.
2. **Dual-bounded WAL chunking (`prepare_commit_deltas` in [`db.rs`](../src/db/mod.rs)):** Each consolidated table delta is encoded as one or more `WalRecord::LogicalDeltaChunk` records bounded by **both** `CdcConfig::wal_chunk_rows` and `CdcConfig::wal_chunk_bytes` (halving the slice until it fits `wal_chunk_bytes`, down to a minimum of 1 row).
3. **Pre-commit frame size check (`check_cdc_frame_fits` in [`db.rs`](../src/db/mod.rs)):** The packed `.clog` frame payload is checked against `min(CdcConfig::max_txn_frame_bytes, MAX_FRAME_PAYLOAD_LEN)` **before** entering Stage 1. An oversized transaction aborts cleanly pre-commit with `Error::Unsupported` rather than committing durably with an unwritable CDC frame.
4. **Off-sequencer rotation (`CdcLog::prepare_append` in [`log.rs`](../src/cdc/log.rs)):** Before acquiring `commit_assign_lock`, the commit path checks whether the frame would push the active segment past `segment_size_bytes` and rotates early so `seal_and_sync` / `SegmentWriter::create` / `write_manifest_atomic` fsyncs do not stall `commit_publish_state`. `append_locked` retains the same check as a correctness backstop.

---

## Understand stream entries and DDL event semantics

### Stream types ([`mod.rs`](../src/cdc/mod.rs))

```rust
pub struct CdcBatch {
    pub commit_ts: u64,
    pub txn_id: TxnId,
    pub entries: Vec<CdcEntry>,
}

pub enum CdcEntry {
    ZSetDelta {
        table_id: TableId,
        schema_version: u32,
        delta: ExecBatch,
    },
    Ddl(CdcDdlEvent),
}

pub enum CdcDdlEvent {
    CreateTable {
        table_id: TableId,
        schema: TableSchema,
        primary_key: Vec<usize>,
    },
    AddColumn {
        table_id: TableId,
        schema_version: u32,
        column: ColumnDef,
    },
    RenameTable {
        table_id: TableId,
        schema_version: u32,
        old_name: String,
        new_name: String,
    },
    DropTable {
        table_id: TableId,
    },
}

pub struct CdcSlot {
    pub name: String,
    pub acked_commit_ts: u64,
    pub generation: u64,
    pub subscription: CdcSubscription,
    pub bootstrap_pending: bool,
    // Internal schema bindings omitted.
}
```

### Per-entry semantics

| Element | Semantics verified in source |
| --- | --- |
| `CdcBatch` | Represents **one atomic committed transaction** (`txn_id != TxnId::NONE`, `commit_ts >= 1`) or **one DDL event** (`txn_id == TxnId::NONE`, allocated a system `commit_ts` via `Database::reserve_ddl_commit_ts_locked` in [`db.rs`](../src/db/mod.rs)). Delivered in strictly increasing `commit_ts` order. |
| `CdcEntry::ZSetDelta` | Pure Feldera-style Z-set delta: `delta` is an [`ExecBatch`](../crates/fdb-query/src/exec/batch.rs) containing **only user columns** (no `_row_id`, no before/after envelope) plus an explicit `Int64Array` of **strictly non-zero weights** (`delta.weights_slice()`). Zero-weight rows are rejected on both encode (`encode_cdc_entry`) and decode (`decode_cdc_entry`) in [`codec.rs`](../src/cdc/codec.rs). |
| Chunk coalescing | A large transaction may be split into multiple `LogicalDeltaChunk`s in `wal.log` and in the `.clog` frame payload, but `unpack_frame_entries` ([`codec.rs`](../src/cdc/codec.rs)) coalesces consecutive `ZSetDelta` chunks with the same `(table_id, schema_version)` back into a **single** `CdcEntry::ZSetDelta` per table per `CdcBatch`, ordered by ascending `TableId`. |
| Column name resolution | Because `ColumnarBlock` embeds column types and nullability (but not names), `CdcReader` ([`reader.rs`](../src/cdc/reader.rs)) resolves Arrow field names in priority order: (1) `local_col_names` tracked from `CreateTable` / `AddColumn` events seen by that reader, (2) `CdcLog::table_column_names(table_id)` populated from the live catalog on `Database::open` / DDL, (3) synthetic fallback names `c0`, `c1`, ... (for example, when replaying history of a table dropped before reopen without having read its `CreateTable` event). |
| `CdcDdlEvent::CreateTable` | Carries the initial `table_id`, the full `TableSchema` (`version == 1`) and the ordinals of the primary key columns in key order, none for a table without a primary key. Other indexes are not reported. Logged on both `Database::create_table` and `Database::create_table_with_indexes`. |
| `CdcDdlEvent::AddColumn` | Carries `table_id`, the incremented `schema_version`, and the appended `ColumnDef` (including `nullable` and optional `default`). Guaranteed to appear at an earlier `commit_ts` than the first `ZSetDelta` bearing the new `schema_version`. |
| `CdcDdlEvent::RenameTable` | The table ID and row shape stay the same. Update the name and schema version. Slots continue following the ID. |
| `CdcDdlEvent::DropTable` | Carries only `table_id`. **Emits no `-1` per-row retractions** for surviving rows of the dropped table — consumers must clear their local state for `table_id` upon receiving `DropTable`. |
| Scope | Ad-hoc readers accept an optional table ID filter. Durable readers bind one immutable subscription and return progress for verified nonmatches. |

---

## Check what is logged for every DML and DDL operation

All row mutations go through `TxnState::{insert, update, delete}` ([`db.rs`](../src/db/mod.rs)) and SQL dispatch in [`executor.rs`](../src/sql/executor.rs). Temporary tables are outside CDC and cannot be selected in a slot. Permanent DDL goes through [`db.rs`](../src/db/mod.rs) (outside any explicit SQL transaction).

| Operation (SQL or Rust API) | Buffered in `pending_deltas` | Emitted in CDC stream on commit |
| --- | --- | --- |
| `INSERT` / `Transaction::insert` | `(values, +1)` per inserted row | `ZSetDelta` with `+1` per row; identical tuples within one transaction fold to weight `+k`. |
| `UPDATE` (matching rows, value changed) / `Transaction::update` | `(old_values, -1)` **and** `(new_values, +1)` per updated row (2 buffered rows per update) | `ZSetDelta` containing `(-1, old_values)` and `(+1, new_values)`, consolidated with any other mutations in the same transaction. |
| `UPDATE` (no-op: `new_values == old_values` under `OrdValue`) | `(old_values, -1)` and `(old_values, +1)` | **Cancels to weight `0`** during `consolidate_pending_deltas` and is omitted. If every mutation in the transaction cancels out, **no `LogicalDeltaChunk` and no `.clog` frame is emitted** (though `TxnCommit` still advances `commit_ts`). |
| `UPDATE` or `DELETE` matching 0 rows | Nothing | Nothing (no CDC frame emitted). |
| `DELETE` / `Transaction::delete` | `(old_values, -1)` per deleted row | `ZSetDelta` with `-1` per deleted row (folded to `-k` for duplicate identical tuples). |
| Multiple mutations to the same row in one transaction (e.g. `INSERT r1` then `UPDATE r1 -> r2`, or `INSERT r1` then `DELETE r1`) | All raw steps buffered | Consolidated net effect only: `INSERT` + `UPDATE` emits `(+1, r2)`; `INSERT` + `DELETE` cancels completely and emits no delta. |
| `INSERT ... ON CONFLICT DO NOTHING` (no conflict) | `(values, +1)` | Same as `INSERT`. |
| `INSERT ... ON CONFLICT DO NOTHING` (unique conflict hit) | Nothing (`execute_insert_or_upsert_row` returns early in [`executor.rs`](../src/sql/executor.rs)) | **Nothing logged** for the skipped row. |
| `INSERT ... ON CONFLICT DO UPDATE` (conflict hit, `WHERE` false or null) | Nothing | **Nothing logged** for the skipped row. |
| `INSERT ... ON CONFLICT DO UPDATE` (conflict hit, `WHERE` true or omitted) | `(old_values, -1)` and `(new_values, +1)` via `txn.update` | Same as `UPDATE` (including zero-weight cancellation if values are unchanged). |
| `CREATE TABLE` (`create_table` / `create_table_with_indexes`) | N/A (DDL) | Single-entry `CdcBatch` with `txn_id = TxnId::NONE`, `CdcEntry::Ddl(CdcDdlEvent::CreateTable { table_id, schema, primary_key })` only when the effective recording scope is `CdcRecordingScope::AllTables`. `IF NOT EXISTS` on an existing table emits nothing. |
| `ALTER TABLE ... ADD COLUMN` (`alter_table_add_column`) | N/A (DDL) | Single-entry `CdcBatch` with `txn_id = TxnId::NONE`, `CdcEntry::Ddl(CdcDdlEvent::AddColumn { table_id, schema_version, column })` only when `table_id` is in the effective recording scope. |
| `ALTER TABLE ... RENAME TO` (`rename_table`) | N/A (DDL) | One `RenameTable` event with old and new names and the new schema version if the table is in scope. No row deltas. |
| `DROP TABLE` (`drop_table`) | N/A (DDL) | Single-entry `CdcBatch` with `txn_id = TxnId::NONE`, `CdcEntry::Ddl(CdcDdlEvent::DropTable { table_id })` only when `table_id` is in the effective recording scope; also strips `table_id` from persisted `CdcConfig` (`capture` and `table_retention`). **No `-1` row retractions.** `IF EXISTS` on a missing table emits nothing. |
| `DROP MATERIALIZED VIEW` (`drop_view`) | N/A (DDL) | **Not logged** to the CDC stream. Atomically strips any `view_retention` override for the view, joins any async worker before releasing pins, and automatically disables base-table CDC (and reclaims sealed segments) for every source table no longer referenced by another view, active seed, base slot, or explicit `capture` setting. |
| `CREATE INDEX`, `DROP INDEX`, `CREATE MATERIALIZED VIEW` | N/A | **Not logged** to the CDC stream. |
| Rolled-back / aborted / read-only transaction | Cleared on abort (`abort_internal`) | **Nothing logged.** |

---

## Use the public CDC API

### Slot and log management on `Database` ([`db.rs`](../src/db/mod.rs))

| Method | Signature summary & behavior |
| --- | --- |
| `create_cdc_slot(name, from_commit_ts, subscription)` | Enroll a destination already initialized through the preceding commit. The start is inclusive and must be covered or immediately after the committed head. |
| `create_cdc_slot_with_snapshot(name, subscription)` | On an `Arc<Database>`, return a pending `CdcSlot` and read-only `CdcSnapshot` at the same cut. |
| `open_cdc_slot(name)` | Return a `CdcSlotReader` at `acked_commit_ts + 1`. Opening a pending generation fails. |
| `drop_cdc_slot(name, generation)` | Remove the exact generation, wake readers and allow GC. |
| `open_cdc_reader` | `(&self, from_commit_ts: u64, table_filter: Option<Vec<TableId>>) -> Result<CdcReader>`. Opens an **ad-hoc** reader starting at `from_commit_ts.max(1)`. **Pins nothing** — GC may reclaim sealed segments out from under it, causing a subsequent `next_batch` to return `CdcSlotExpired` with `slot = "<adhoc>"`. |
| `list_cdc_slots` | `(&self) -> Vec<CdcSlot>`. Returns a clone of all persisted durable slots. |
| `cdc_config` | `(&self) -> CdcConfig`. Returns the persisted internal CDC configuration from `CatalogData`. |
| `cdc_recording_scope` | `(&self) -> CdcRecordingScope`. Returns the effective base-table recording scope (`None`, `Tables(Vec<TableId>)`, or `AllTables`). |
| `set_cdc_config` / `update_cdc_config` | Persists a validated `CdcConfig` into WAL-backed `CatalogData`, reconciles `manifest.current` coverage floors (persist-before-stop), and propagates retention updates live to base GC and all 6C view epochs. |
| `set_table_cdc_retention` / `set_view_cdc_retention` | Sets or clears per-table or per-view `CdcRetentionOverride` (`min_retention_secs`, `max_retention_secs`, `max_retention_bytes`) in `CatalogData` and enforces tightened ceilings live. |
| `cdc_stats` | `(&self) -> CdcStats`. Operational telemetry snapshot (see [Configure and monitor the CDC log](#configure-and-monitor-the-cdc-log)). |
| `cdc_degradation` | `(&self) -> Option<CdcDegradation>`. Returns the first recorded degradation cause, if any. |

### Scope and durable events

`CdcSubscription::AllTables` follows future tables. Use `CdcSubscription::tables([orders, customers])` for a fixed set of IDs. To select rows independently, supply a nonempty list without duplicate IDs.

```rust
let scope = fdb::CdcSubscription::Tables(vec![
    fdb::CdcTableSubscription {
        table_id: orders,
        predicate: Some("tenant_id = 42 AND status <> 'draft'".into()),
    },
    fdb::CdcTableSubscription { table_id: currencies, predicate: None },
]);
```

Each predicate is one deterministic SQL Boolean expression over the table's user columns. Parameters, `_row_id`, volatile functions, aggregates, windows, other relations and subqueries are unavailable. Only TRUE passes. The snapshot and tail use the same expression. An update that leaves the scope retracts the old row. An update entering it adds the new row. Matching images retain their signed multiplicity. A cancellation produces no row event.

Selected DDL always passes. Predicates over older schema versions use append-only defaults or NULL while emitted deltas retain their recorded widths. A dropped ID ends with its DROP event. A replacement table has a new ID. Changing scope requires a fresh bootstrap. Slot scoping controls exported data. Restrict raw database and filesystem access separately for tenant isolation.

`CdcSlotReader::next_event()` and `next_event_blocking(timeout)` return one complete `Batch` per matching source commit or `Progress { through_commit_ts }` for verified empty intervals. A poll examines at most 64 frames. Timeouts and errors establish no new boundary. `position()` reports delivery. `stats()` reports examined payload bytes, decoded blocks, decoded and selected rows, identity and gathered batches, output bytes and progress events. `ack(ts)` accepts the latest delivered boundary or an idempotent repeat of the durable cut. All readers of one generation share a bookmark.

### Durable view subscriptions

A slot can follow the output of one materialized view instead of base tables. It receives the view's signed row changes for every commit, also those made while no consumer was connected and those that a later commit undid.

| Method on `Database` | Behavior |
| --- | --- |
| `create_view_cdc_slot_with_snapshot(name, view)` | Return a pending `CdcSlot` and a `CdcViewSnapshot` of the view at the slot's cut. |
| `create_filtered_view_cdc_slot_with_snapshot(name, view, predicate)` | The same for the output rows that satisfy one SQL expression. The rules for predicates are those of [table scopes](#scope-and-durable-events), over the view's columns. |
| `create_view_cdc_slot(name, view, from_commit_ts, predicate)` | Enroll a destination that already holds the view through `from_commit_ts - 1`. Works only while another slot keeps the view's output, and only from the oldest commit it still retains. |
| `view_cdc_stats(view)` | Return `ViewCdcStats`, or `None` for a view without durable subscriptions. |

`open_cdc_slot`, `drop_cdc_slot`, `list_cdc_slots`, `ack`, bootstrap completion and [receipts](#build-a-crash-safe-cdc-consumer-end-to-end) work as for table slots, and both kinds share one set of names.

```rust
let (slot, snapshot) = db.create_filtered_view_cdc_slot_with_snapshot(
    "tenant_42",
    "tenant_sales",
    "tenant_id = 42 AND total >= 125",
)?;
snapshot
    .scan(|rows| destination.stage(rows))? // signed rows of the view
    .complete()?; // only after the destination has committed all of them

let mut reader = db.open_cdc_slot("tenant_42")?;
while let Some(event) = reader.next_event_blocking(None)? {
    if let fdb::CdcReadEvent::Batch(batch) = event {
        let fdb::CdcEntry::ViewZSetDelta { delta, .. } = &batch.entries[0] else { unreachable!() };
        let receipt = ("tenant_42", slot.generation, batch.commit_ts);
        destination.apply_once(receipt, delta)?; // changes and receipt in one transaction
    }
    reader.ack(reader.position())?;
}
```

- **Events.** A `Batch` carries the original `commit_ts` and `txn_id` and exactly one `CdcEntry::ViewZSetDelta`, whose `delta` is a `SpineSnapshot` that may be larger than memory. Read it with `scan_all`. Base rows, DDL and other views never appear. Commits that change nothing the slot selects are reported as `Progress`.
- **Delivery.** Batches arrive in commit order. A commit that was applied but not acknowledged before a crash is delivered again, so the destination needs the receipt. Weights are not idempotent.
- **Lag.** The commit only hands the delta to a background writer. A reader sees it once the writer has synced it. If the writer falls behind, it computes the missing output again from the view's last checkpoint and the CDC log, commit by commit. Commits do not wait for it, but checkpoints of the view do.
- **Retries.** The writer retries I/O errors and temporary memory pressure. A caught-up poll returns no event during short retries, and a blocking read keeps waiting within its deadline. Readers get `CdcRepairRequired` when consecutive failures reach the 2 s maximum backoff or block the last good output of a failed async view. Once that output is durable, readers receive it before the terminal error. Check `view_cdc_stats` for each failure.
- **Memory.** Each view queues up to 256 commits. All durable view queues and replay buffers together can retain an estimated eighth of `exec.memory_limit_bytes`, clamped to 64 KiB–64 MiB. A full queue triggers replay. Replay writes directly when the shared budget is full.
- **Sharing.** All slots of a view share one unfiltered output log in `views/v_<id>/cdc/`, so another slot or predicate adds no writes. Views without a durable slot write no output. An async view processes commits one at a time while it has a usable slot, see [costs](DBSP_ZSETS.md#replicate-a-view).
- **Dropping.** A view cannot be dropped while any slot names it, also an expired or pending one. The output log goes away with the last usable slot.

**When a slot expires.** `next_event` returns `CdcSlotExpired`, and the slot stays listed with `expired_at` until you drop it and bootstrap again. This happens when

- the output after its acknowledgement would exceed `CdcConfig::view_max_retention_bytes`
- one commit's output alone exceeds that limit. Every slot that still needs the commit expires.
- output is missing and can no longer be computed, because the history after the view's checkpoint was evicted by `max_retention_bytes` or lost. This is the case even if the view looks the same before and after the gap.
- live repair detects a damaged checkpoint or a base frame whose own decoding requirements exceed `exec.memory_limit_bytes`. The writer persists expiry before retiring the output log and releasing the checkpoint fence. If expiry fails, the writer retries and keeps the fence. A damaged checkpoint or oversized frame encountered during synchronous recovery still stops `Database::open`.

If the destination does not need changes from while it was away, use `open_view_cdc_reader_with_snapshot` instead. It writes nothing to disk, and its reader ends with the process.

### `CdcReader` ([`reader.rs`](../src/cdc/reader.rs))

| Method | Behavior |
| --- | --- |
| `next_batch(&mut self) -> Result<Option<CdcBatch>>` | Non-blocking read of the next matching `CdcBatch`. Returns `Ok(None)` when caught up to the live tail of the active segment. Checks `min_available_commit_ts` before every read and returns `CdcSlotExpired` if history was evicted, or `CdcCorrupt` if a segment's metadata overstates its readable frames. |
| `next_batch_blocking(&mut self, timeout: Option<Duration>) -> Result<Option<CdcBatch>>` | Blocks on `CdcLog::notify_cv` until a matching batch arrives, `timeout` elapses (`None` waits indefinitely), or the owning `Database` drops (`CdcLog::close()` wakes all waiters). Returns `Ok(None)` on timeout or database close; returns `CdcCorrupt` if the watermark advertises frames past `next_commit_ts` that segments cannot deliver. |
| `position(&self) -> u64` | Returns `next_commit_ts.saturating_sub(1)`: the highest `commit_ts` returned or skipped so far (`0` before reading commit 1). This ad-hoc cursor has no durable bookmark. |

---

## Build a crash-safe CDC consumer end to end

> **If the destination is another `fdb` database,** use a [subscription](RUST_API.md#copying-tables-of-another-database-ingestsubscriberrs). It does everything below, including schema changes. To apply rows of a feed to `fdb` tables yourself, use [`apply_zset`](RUST_API.md#applying-z-set-deltas-ingestmodrs) with an [ingest stream](RUST_API.md#applying-each-batch-once-ingeststreamrs), whose position serves as the receipt.

A production consumer needs **at-least-once delivery from `fdb` + idempotent apply at the destination** to achieve gap-free, duplicate-free replication:

1. Create a pending generation. Enumerate `snapshot.schemas()` to include empty tables. `snapshot.primary_keys()` has the primary key columns of each. Stream all visible matching rows at weight +1 with `snapshot.scan`. The scan consumes the snapshot and releases its MVCC pin.
2. Install the snapshot, generation and watermark atomically at the destination. Call `complete()` on the returned handle only after the installation is durable. If the handle is lost, for example in a restart after the installation, call `Database::complete_cdc_bootstrap(slot, generation)`. It can be repeated. Drop and replace an interrupted pending bootstrap.
3. For each matching commit, persist the changes and a receipt keyed by `(slot_name, generation, commit_ts)` in one destination transaction. A crash before acknowledgement can redeliver the commit. Check the receipt before applying signed weights again.
4. Persist progress after all earlier destination writes. Acknowledge the latest delivered boundary. If retention or permanent history loss expires the slot, drop its exact generation and bootstrap again.

The complete program below compiles against `fdb` with no extra crate dependencies and exercises all six phases (create slot, bootstrap snapshot, tail live DML + `ALTER TABLE ADD COLUMN`, ack, simulated crash before ack, and reopen + resume):

```rust
use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use fdb::{
    AbelianGroup, ArrowZSetBatch, CdcBatch, CdcDdlEvent, CdcEntry, ColumnDef, DataType, Database,
    DbConfig, Error, OrdValue, RowTuple, TableId, Value, ZSet, values_to_tuple,
};

/// Stand-in for an external sink that persists both materialized state and
/// idempotency receipts `(slot_name, generation, commit_ts)` in one destination transaction.
#[derive(Default)]
struct ExternalSink {
    bootstrapped: bool,
    bootstrap_watermark: u64,
    tables: BTreeMap<TableId, ZSet<RowTuple>>,
    applied_receipts: HashSet<(String, u64, u64)>,
}

impl ExternalSink {
    fn install_snapshot(
        &mut self,
        table: TableId,
        watermark: u64,
        zset: ZSet<RowTuple>,
    ) -> fdb::Result<()> {
        self.tables.insert(table, zset);
        self.bootstrap_watermark = watermark;
        self.bootstrapped = true;
        Ok(())
    }

    /// Apply all entries of one atomic `CdcBatch` once. Returns `Ok(false)` when
    /// a durable receipt proves this `commit_ts` was already applied before a crash.
    fn apply_batch_once(&mut self, slot_name: &str, generation: u64, batch: &CdcBatch) -> fdb::Result<bool> {
        let receipt = (slot_name.to_string(), generation, batch.commit_ts);
        if self.applied_receipts.contains(&receipt) {
            return Ok(false);
        }

        for entry in &batch.entries {
            match entry {
                CdcEntry::ZSetDelta {
                    table_id, delta, ..
                } => {
                    let weights = delta
                        .weights_slice()
                        .expect("CDC ZSetDelta always carries weights");
                    let mut rows = Vec::with_capacity(delta.num_rows());
                    delta.append_rows(&mut rows)?;
                    let target = self.tables.entry(*table_id).or_default();
                    for (vals, &w) in rows.iter().zip(weights.iter()) {
                        target.insert(values_to_tuple(vals), w);
                    }
                }
                CdcEntry::Ddl(CdcDdlEvent::CreateTable { table_id, .. }) => {
                    self.tables.entry(*table_id).or_default();
                }
                CdcEntry::Ddl(CdcDdlEvent::AddColumn {
                    table_id, column, ..
                }) => {
                    // Widen existing destination rows with the new column's default (or NULL)
                    // so subsequent deltas match the updated tuple width.
                    let pad = OrdValue(column.default.clone().unwrap_or(Value::Null));
                    if let Some(old) = self.tables.remove(table_id) {
                        let widened = old.map(|tuple| {
                            let mut next = tuple.clone();
                            next.push(pad.clone());
                            next
                        });
                        self.tables.insert(*table_id, widened);
                    }
                }
                CdcEntry::Ddl(CdcDdlEvent::RenameTable { .. }) => {
                    // This destination is keyed by stable table ID.
                }
                CdcEntry::Ddl(CdcDdlEvent::DropTable { table_id }) => {
                    // DropTable emits no per-row retractions; drop destination table state.
                    self.tables.remove(table_id);
                }
                CdcEntry::ViewZSetDelta { .. } => unreachable!("base subscription"),
            }
        }

        self.applied_receipts.insert(receipt);
        Ok(true)
    }
}

/// Phase 1: Atomically create a slot aligned with an MVCC snapshot and bootstrap the sink.
fn bootstrap_slot(
    db: &Arc<Database>,
    slot_name: &str,
    table: TableId,
    sink: &mut ExternalSink,
) -> fdb::Result<u64> {
    let (slot, snapshot) = db.create_cdc_slot_with_snapshot(slot_name, fdb::CdcSubscription::tables([table]))?;
    assert_eq!(snapshot.read_ts(), slot.acked_commit_ts);

    let mut initial = ZSet::new();
    let complete = snapshot.scan(|_, batch| {
        let zbatch = ArrowZSetBatch::new(batch.batch, batch.weights.unwrap())?;
        initial.add_assign(&zbatch.to_zset()?);
        Ok(())
    })?;
    sink.install_snapshot(table, slot.acked_commit_ts, initial)?;
    complete.complete()?;
    Ok(slot.acked_commit_ts)
}

/// Phase 2: Tail and acknowledge batches from a durable slot.
/// `crash_after_apply` simulates a crash after destination commit, before `reader.ack`.
fn tail_slot(
    db: &Database,
    slot_name: &str,
    sink: &mut ExternalSink,
    crash_after_apply: Option<usize>,
) -> fdb::Result<usize> {
    let mut reader = db.open_cdc_slot(slot_name)?;
    let mut newly_applied = 0usize;

    while let Some(event) = reader.next_event_blocking(Some(Duration::from_millis(20)))? {
        let batch = match event {
            fdb::CdcReadEvent::Batch(batch) => batch,
            fdb::CdcReadEvent::Progress { through_commit_ts } => {
                reader.ack(through_commit_ts)?;
                continue;
            }
        };
        if sink.apply_batch_once(slot_name, reader.generation(), &batch)? {
            newly_applied += 1;
            if crash_after_apply == Some(newly_applied) {
                return Ok(newly_applied);
            }
        }
        reader.ack(batch.commit_ts)?;
    }

    Ok(newly_applied)
}

fn main() -> fdb::Result<()> {
    let db_dir = std::env::args_os()
        .nth(1)
        .expect("pass a fresh database directory");
    let db_dir = Path::new(&db_dir);
    let slot_name = "orders_sink";
    let mut sink = ExternalSink::default();

    let orders = {
        let db = Arc::new(Database::open(db_dir, DbConfig::default())?);
        let orders = db.create_table(
            "orders",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("total", DataType::Int64, false),
            ],
        )?;

        // Seed pre-bootstrap rows.
        let mut txn = db.begin_txn();
        let r1 = txn.insert(orders, vec![Value::Int64(1), Value::Int64(100)])?;
        txn.insert(orders, vec![Value::Int64(2), Value::Int64(200)])?;
        txn.commit()?;

        // 1. Create durable slot and bootstrap snapshot.
        bootstrap_slot(&db, slot_name, orders, &mut sink)?;

        // 2. Live writes after bootstrap: UPDATE, ALTER TABLE ADD COLUMN, INSERT.
        let mut txn = db.begin_txn();
        txn.update(orders, r1, &[(1, Value::Int64(150))])?;
        txn.commit()?;

        db.alter_table_add_column(
            orders,
            ColumnDef::new("currency", DataType::VarChar, false)
                .with_default(Value::VarChar("USD".into())),
        )?;

        let mut txn = db.begin_txn();
        txn.insert(
            orders,
            vec![
                Value::Int64(3),
                Value::Int64(300),
                Value::VarChar("EUR".into()),
            ],
        )?;
        txn.commit()?;

        // 3. Apply batch #1 (UPDATE) and ack, apply batch #2 (AddColumn), then crash before ack.
        let applied = tail_slot(&db, slot_name, &mut sink, Some(2))?;
        assert_eq!(applied, 2);
        orders
    };

    // 4. Reopen database and resume from the durable slot.
    let db = Arc::new(Database::open(db_dir, DbConfig::default())?);
    assert!(db.cdc_degradation().is_none());

    // Batch #2 is redelivered (skipped via receipt and then acked); batch #3 (INSERT) is applied.
    match tail_slot(&db, slot_name, &mut sink, None) {
        Ok(newly_applied) => assert_eq!(newly_applied, 1),
        Err(Error::CdcSlotExpired { .. }) => {
            let slot = db.list_cdc_slots().into_iter().find(|s| s.name == slot_name).unwrap();
            db.drop_cdc_slot(slot_name, slot.generation)?;
            bootstrap_slot(&db, slot_name, orders, &mut sink)?;
        }
        Err(err) => return Err(err),
    }

    let final_zset = sink.tables.get(&orders).expect("orders present in sink");
    assert_eq!(final_zset.len(), 3);
    assert_eq!(
        final_zset.weight(&values_to_tuple(&[
            Value::Int64(1),
            Value::Int64(150),
            Value::VarChar("USD".into()),
        ])),
        1
    );
    assert_eq!(
        final_zset.weight(&values_to_tuple(&[
            Value::Int64(2),
            Value::Int64(200),
            Value::VarChar("USD".into()),
        ])),
        1
    );
    assert_eq!(
        final_zset.weight(&values_to_tuple(&[
            Value::Int64(3),
            Value::Int64(300),
            Value::VarChar("EUR".into()),
        ])),
        1
    );

    let stats = db.cdc_stats();
    assert!(!stats.degraded);
    assert_eq!(stats.min_pinned_commit_ts, Some(stats.last_commit_ts));
    Ok(())
}
```

If a process crashes *before* `install_snapshot` succeeds, the slot was persisted in `manifest.current` without a complete destination snapshot. On restart, inspect your destination's `bootstrapped` state: if the snapshot is installed, call `complete_cdc_bootstrap` with its generation. If bootstrap never finished, drop the abandoned slot (or create a new slot name, bootstrap, and drop the old one) so its retention pin does not accumulate unacknowledged segments.

---

## Trace the segment lifecycle, retention, and GC

Each segment file is named `seg_<16-digit zero-padded seg_id>.clog` (`segment_filename` / `parse_segment_filename` in [`segment.rs`](../src/cdc/segment.rs)). Only the newest segment may be active (`sealed == false`); every earlier segment is sealed and immutable.

```mermaid
stateDiagram-v2
    [*] --> Active : "SegmentWriter::create\n(32B header + sync_data + sync_dir + manifest)"
    Active --> Active : "append_frame (strictly monotonic commit_ts,\nsamples sparse index every 64 KiB)"
    Active --> Poisoned : "write_all or sync_data fails\n(truncates partial write back to write_offset)"
    Poisoned --> Active : "Database::open -> sanitize_active_segment\n(truncates torn tail, rebuilds sparse index)"
    Active --> Sealed : "rotate at segment_size_bytes -> seal_and_sync\n(appends CIDX sparse index + 36B footer + sync_data)"
    Active --> Sealed : "Database::open seals any non-final\nunsealed segment left by a failed rotation"
    Sealed --> ManifestDropped : "plan_gc Phase 1 (max_commit_ts <= min_pinned)\nor Phase 2 (bytes_retained > max_retention_bytes)"
    ManifestDropped --> Unlinked : "write_manifest_atomic succeeded,\nthen remove_file succeeds (segments_gc_deleted += 1)"
    ManifestDropped --> LeakedOrphan : "remove_file fails (non-NotFound)\n(segments_gc_unlink_failures += 1)"
    LeakedOrphan --> [*] : "operator cleanup or later reopen\nif frameless / past next_seg_id"
    Unlinked --> [*]
```

### How 4-tier retention, selective unlink, and dead-table compaction work ([`log.rs`](../src/cdc/log.rs))

Every `.clog` frame and `.vclog` commit header records a monotonic UTC wall-clock millisecond timestamp (`wall_time_ms`), and every `CdcSegmentMeta` tracks `(min_wall_time_ms, max_wall_time_ms)` and exact per-table `table_bytes: Vec<(TableId, u64)>`. Segment age is computed via `now_ms.saturating_sub(seg.max_wall_time_ms)` so backward OS/NTP clock jumps yield age `0` and never expire live history prematurely.

`CdcLog::plan_gc` enforces a strict 4-tier precedence per base table (using `CdcConfig::effective_table_retention(tid)`) and per 6C view epoch (using `CdcConfig::effective_view_retention(view_id)`):

1. **Tier 1 — Hard byte ceilings (`max_retention_bytes` — per-object and global base backstop):** Highest priority; evicts oldest sealed data even across active consumer pins and `min_retention_secs`.
2. **Tier 2 — Maximum retention period (`max_retention_secs > 0`):** Second priority; expires history whose `age >= max_retention_secs * 1000` even across active consumer pins and `min_retention_secs`, including sealing and reclaiming an idle non-empty active segment when no new writes arrive. A background thread sleeps until the oldest history expires, at most ten minutes at a time, because the clock can be set and a suspended computer does not count its sleep.
3. **Tier 3 — Active consumer pins (base slots, non-constant view seeds/positions/checkpoints, 6C view slots):** Retains history needed by active consumers within Tiers 1 and 2.
4. **Tier 4 — Minimum retention period (`min_retention_secs > 0`):** Keeps sealed history on **enabled** objects for at least `min_retention_secs` after write even after consumers acknowledge/checkpoint past it, subordinate to Tiers 1 and 2. Newly disabled objects (for example after `DROP MATERIALIZED VIEW`) are excluded from `min_retention_secs` protection and reclaim sealed segments immediately.

Reclamation combines three mechanisms:

- **O(1) whole-segment unlink (including non-leading single-table segments):** Any sealed segment whose tables are all reclaimable (and not blocked by an `AllTables` slot) is dropped from `manifest.segments` and unlinked, advancing `table_min_available[t]` and `all_tables_min_available` (and physical `min_available_commit_ts` when leading). Filtered readers skip seamlessly over non-matching unlinked segments while unfiltered/`AllTables` consumers fail closed with `CdcSlotExpired`.
- **Dead-table compaction for mixed sealed segments (`compact_mixed_segments`):** When a sealed segment mixes dead/reclaimable tables with still-live tables and dead bytes are at least half the segment's attributed bytes (and exceed the compaction threshold or global byte cap), a bounded off-commit-lock pass strips dead-table entries, preserves exact `(commit_ts, txn_id, wall_time_ms)` and multi-table atomicity for live tables into a fresh sealed segment, swaps it atomically in `manifest.current`, and unlinks the old segment.
- **Transactional manifest-before-unlink & persist-before-stop (`commit_gc_plan_locked` / `persist_reconciled_coverage_locked`):** Manifest updates always persist atomically (`manifest.<seq>.tmp` → `sync_all` → `rename` → `sync_dir`) before segments are unlinked or disabled tables stop recording. If `write_manifest_atomic` fails during a scope shrink (such as `DROP MATERIALIZED VIEW`), affected tables enter `pending_disable` and stay conservatively recorded until a later manifest write clears their on-disk `table_complete_from` floors.
- **Nothing on disk for in-memory views (`ViewPins::in_memory_from`):** Commits record changes to the tables of in-memory views as well, but from when on is only remembered in memory. After a crash these views are gone, and nobody asks for that history. Creating or dropping one therefore writes no manifest and waits for no sync. While such a view exists, `SHOW CDC OBJECTS` shows its floor, and a slot or a stored view that needs the same table can begin there. The floor is written to the manifest at that point.
- **6C view-output expiry-before-unlink (`src/cdc/view_log/writer.rs`):** Per-view `min_retention_secs`, `max_retention_secs`, and `max_retention_bytes` govern `views/v_<id>/cdc/e_<epoch>/`. Whenever age or byte ceilings overtake any view slot, `expire_view_slots` persists the slot expiration in `cdc/manifest.current` **before** advancing the epoch floor or unlinking `.vclog` segments.
- **Conservative orphan sweep on open (`CdcLog::open_sanitized`):** An unreferenced `seg_*.clog` file is unlinked on reopen **only** if `seg_id >= manifest.next_seg_id` or `segment_has_no_valid_frame` proves read-only that the file holds no CRC-valid first frame.

---

## Configure and monitor the CDC log

### `CdcConfig` (Internal catalog object in `CatalogData`, [`mod.rs`](../src/cdc/mod.rs))

`CdcConfig` is stored inside Format v1 `CatalogData` (`PageId(1)`), replicated via WAL, and mutated live via Rust APIs (`Database::set_cdc_config`, `update_cdc_config`, `set_table_cdc_retention`, `set_view_cdc_retention`) or SQL (`ALTER DATABASE SET CDC`, `ALTER TABLE ... ENABLE/DISABLE CDC`, `ALTER TABLE/MATERIALIZED VIEW ... SET/RESET CDC RETENTION`). `CdcConfig::validate()` enforces all bounds and cross-default `min_retention_secs <= max_retention_secs` checks before persisting.

| Field | Default | Validation constraint | Purpose |
| --- | --- | --- | --- |
| `capture` | `CdcCaptureMode::Auto` | `Tables(ids)` must be non-empty, sorted, unique, and reference live tables | Explicit base-table capture policy (`Auto`, `AllTables`, or `Tables(Vec<TableId>)`). Effective scope also unions active base slots and non-constant views. |
| `segment_size_bytes` | `64 MiB` (`DEFAULT_CDC_SEGMENT_SIZE_BYTES`) | `>= 512` | Target size before rotating and sealing the active `.clog` segment (sparse index stride `64 KiB`). |
| `min_retention_secs` | `0` | `<= max_retention_secs` when `max_retention_secs > 0` | Default minimum retention floor in seconds for enabled base tables (Tier 4). `0` disables minimum hold. |
| `max_retention_secs` | `0` | `>= min_retention_secs` when `> 0` | Default maximum retention TTL in seconds for base tables (Tier 2). `0` disables age-based expiry. |
| `max_retention_bytes` | `4 GiB` (`DEFAULT_CDC_MAX_RETENTION_BYTES`) | `>= segment_size_bytes` | Default per-table and global hard byte ceiling across retained `.clog` segments (Tier 1). |
| `view_min_retention_secs` | `0` | `<= view_max_retention_secs` when `view_max_retention_secs > 0` | Default minimum retention floor in seconds for 6C view output logs. |
| `view_max_retention_secs` | `0` | `>= view_min_retention_secs` when `> 0` | Default maximum retention TTL in seconds for 6C view output logs. |
| `view_max_retention_bytes` | `4 GiB` | `> 0` | Default hard byte ceiling for each durably subscribed view's output log. |
| `table_retention` | empty `BTreeMap<TableId, CdcRetentionOverride>` | Non-empty override per live table; `max_retention_bytes > 0`; effective `min <= max` | Granular per-table overrides for `min_retention_secs`, `max_retention_secs`, and `max_retention_bytes`. Automatically cleaned on `DROP TABLE`. |
| `view_retention` | empty `BTreeMap<ViewId, CdcRetentionOverride>` | Non-empty override per live view; `max_retention_bytes > 0`; effective `min <= max` | Granular per-view overrides governing 6C output logs. Automatically cleaned atomically on `DROP MATERIALIZED VIEW`. |
| `wal_chunk_rows` | `4096` (`DEFAULT_CDC_WAL_CHUNK_ROWS`) | `> 0` | Maximum consolidated rows per `WalRecord::LogicalDeltaChunk`. Enforced alongside `wal_chunk_bytes`. |
| `wal_chunk_bytes` | `8 MiB` (`DEFAULT_CDC_WAL_CHUNK_BYTES`) | `>= 64 KiB` (`MIN_CDC_WAL_CHUNK_BYTES`) and `<= 256 MiB` (`MAX_FRAME_PAYLOAD_LEN`) | Hard encoded byte ceiling per `WalRecord::LogicalDeltaChunk`. |
| `max_txn_frame_bytes` | `256 MiB` (`MAX_FRAME_PAYLOAD_LEN`) | `> 0` and `<= 256 MiB` | Soft pre-commit `.clog` frame payload ceiling (`check_cdc_frame_fits`). Crash projection is bounded by hard `MAX_FRAME_PAYLOAD_LEN` so lowering this cap never breaks recovery. |
| `max_txn_delta_rows` | `8 Mi` (`DEFAULT_CDC_MAX_TXN_DELTA_ROWS`) | `0` = unlimited | Maximum buffered raw delta rows per transaction on watched tables. |
| `max_txn_delta_bytes` | `1 GiB` (`DEFAULT_CDC_MAX_TXN_DELTA_BYTES`) | `0` = unlimited | Approximate in-memory byte ceiling for `pending_deltas` per transaction on watched tables. |
| `sync_on_append` | `false` | — | Calls `fdatasync` on the active `.clog` segment after every commit append. |

### `CdcStats` (`Database::cdc_stats()`, [`mod.rs`](../src/cdc/mod.rs))

| Field | Type | Meaning |
| --- | --- | --- |
| `segments` | `usize` | Number of `.clog` segments currently referenced by `manifest.current`. |
| `bytes_retained` | `u64` | Sum of `byte_len` across all manifest-referenced segments. |
| `last_commit_ts` | `u64` | Highest `commit_ts` appended to `CdcLog`. |
| `min_available_commit_ts` | `u64` | Inclusive physical lower bound of history retained across all segments (`0` if empty). |
| `min_pinned_commit_ts` | `Option<u64>` | Lowest `acked_commit_ts` across all durable base slots and materialized view pins, or `None` when nothing pins the log. |
| `total_batches_appended` | `u64` | Batches appended during this `Database` session (resets to `0` on reopen). |
| `total_bytes_appended` | `u64` | Frame bytes, headers included, appended during this session. Retention does not reduce it. |
| `segments_gc_deleted` | `u64` | Segments dropped from the manifest whose files were unlinked (or already absent) during this session. |
| `segments_gc_unlink_failures` | `u64` | Segments dropped from the manifest whose `remove_file` failed with a non-`NotFound` I/O error. |
| `recording_all_tables` | `bool` | `true` when the effective recording scope covers all tables (`AllTables`). |
| `enabled_table_count` | `usize` | Number of explicitly/consumer-enabled base tables when in selective `Tables` mode (`0` for `None` or `AllTables`). |
| `segments_compacted` | `u64` | Mixed sealed segments rewritten by dead-table compaction during this session. |
| `bytes_reclaimed_by_compaction` | `u64` | Net bytes reclaimed by dead-table compaction during this session. |
| `degraded` | `bool` | `true` once `CdcLog` has recorded a [`CdcDegradation`](#diagnose-and-clear-cdc-degradation-states). |
| `degraded_retryable` | `bool` | `true` when the recorded degradation is retryable (I/O-class failure); causes `checkpoint()` to skip WAL truncation so reopen can re-project the tail. |

### `ViewCdcStats` (`Database::view_cdc_stats(name)`, [`view_log/mod.rs`](../src/cdc/view_log/mod.rs))

Counters start at zero when the database is opened or the view gets its first slot.

| Field | Meaning |
| --- | --- |
| `applied_commit_ts`, `durable_commit_ts` | Where the view and its durable output are. The difference is what the writer still has to do. |
| `min_available_commit_ts` | Oldest commit that a new slot can start from. |
| `min_acked_commit_ts`, `active_slots`, `expired_slots` | Oldest acknowledgement of a usable slot, which holds the output after it, and the number of slots. |
| `retained_bytes`, `segments`, `staged_bytes`, `leased_bytes` | Published output, output being written, and deleted output that a reader still has open. |
| `commits_written`, `bytes_written`, `publications`, `data_syncs` | Work of the writer. One publication covers all commits that were waiting. |
| `queued_commits`, `max_queued_commits`, `max_queued_bytes`, `queue_overflows` | Deltas handed over and not written yet. An overflow starts a repair. |
| `repairs`, `repaired_commits` | Repairs finished, and the base commits they applied again. |
| `producer_failures`, `last_error` | Failed attempts of the writer, which it repeats with a delay of up to 2 s, and the current error. |
| `checkpoint_waits`, `checkpoint_wait_ns` | Checkpoints that had to wait for the writer. |
| `expirations` | Slots expired. |
| `epoch` | Identifies the output log. Changes when all slots are gone and a new one is created. |

---

## Ensure crash atomicity with `wal.log` and `checkpoint()`

`cdc/` is deliberately **not** independently synced per commit (`sync_on_append = false` by default). `wal.log` is the durable source of truth for committed frames not yet flushed to `cdc/`:

1. **Commit atomicity:** Stage 1 buffers `[LogicalDeltaChunk..., TxnCommit]` (or `[LogicalDdl, PageImage(CATALOG)]` / `[LogicalDdl, DropTable]`) into `wal.log`, and Stage 2 fsyncs before Stage 3 appends to `cdc/seg_*.clog`. A crash between Stage 2 and Stage 3 leaves the transaction durably committed in `wal.log` and absent from `cdc/`.
2. **Recovery and WAL-tail projection (`Database::open` in [`db.rs`](../src/db/mod.rs)):**
   - First opens and sanitizes `<db_dir>/cdc/` (`CdcLog::open`): loads `manifest.current` (falling back to the newest CRC-valid `manifest.<seq>.tmp` before sweeping `.tmp` files, or rebuilding from on-disk `.clog` segments if no manifest decodes), reconciles any missing/short segment tail, seals any non-final unsealed segment, and truncates any torn active tail via `sanitize_active_segment`.
   - Next runs WAL recovery (`recover(&disk, &wal, cdc_last_ts)` in [`recovery.rs`](../src/wal/recovery.rs)), collecting all committed transactions' `LogicalDeltaChunk`s (validating contiguous `seq` and `is_last`) and committed `LogicalDdl`s (discarding any `LogicalDdl` whose immediately following catalog/drop commit frame was torn) sorted by `commit_ts`.
   - Cuts `cdc/` back to the recovered committed head (`CdcLog::discard_after`). With `sync_on_commit = false`, or for commits that a [subscription](RUST_API.md#following-the-source-ingestfollowrs) replicated, a rotation or checkpoint can sync `.clog` frames before the WAL records of the same commits, so a power loss can leave frames for commits the database no longer has. Their timestamps are handed out again. A **base slot** acknowledged past the recovered head is removed and named in `cdc_degradation()`, because its destination holds commits that no longer exist. Readers sync the WAL before delivery, so this requires losing WAL bytes that were already synced.
   - Projects every `RecoveredCdcFrame` with `commit_ts > cdc_last_ts` into `CdcLog` via `append_recovered`, then calls `cdc.flush_and_sync()` if at least one frame was projected.
   - Checks each **view slot** that has not expired against its output manifest. If durable view output extends past the recovered head, `Database::open` fails with `Error::CdcCorrupt` even if the consumer never acknowledged that output. Recovery preserves the slot and its output files for diagnosis. Reopening the same files fails again.
3. **Checkpoint interlock (`Database::checkpoint` in [`db.rs`](../src/db/mod.rs)):**
   - Saves all materialized views first. If one cannot be saved, the checkpoint fails before it touches the WAL.
   - Calls `self.cdc.flush_and_sync()` **before** resetting/truncating `wal.log`, recording the returned `cdc_flushed_commit_ts` into both `WalRecord::Checkpoint` and `MetaPageData`.
   - Takes the **non-truncating** WAL checkpoint branch whenever live appends are blocked (`CdcLog::requires_wal_repair`) or transactions are active, preserving unprojected logical WAL records until reopen heals the stream.

---

## Diagnose and clear CDC degradation states

For base log failures that allow the database to stay open, `fdb` records a `CdcDegradation` ([`mod.rs`](../src/cdc/mod.rs)):

```rust
pub struct CdcDegradation {
    pub reason: String,
    pub at_commit_ts: u64,
    pub retryable: bool,
}
```

**First degradation wins:** `CdcLog::mark_degraded_with_blocking` ([`log.rs`](../src/cdc/log.rs)) only stores the **first** failure so `at_commit_ts` and `reason` always identify the earliest point where stream completeness was lost.

Internally, `CdcLogInner` tracks two orthogonal flags:

- `degradation: Option<CdcDegradation>` (exposed via `cdc_degradation()`, `CdcStats::degraded`, and `CdcStats::degraded_retryable`), and
- `appends_blocked: bool`: when `true`, every subsequent live `append_committed` immediately returns `Error::CdcCorrupt` (wrapped by commits/DDL as `Error::CommittedWithDegradedCdc`) so live traffic cannot advance `last_commit_ts` past an unprojected gap that still exists in `wal.log`.

| Cause (source location) | `retryable` | `appends_blocked` | Effect on live commits & `checkpoint()` | How it clears |
| --- | --- | --- | --- | --- |
| Live `CdcLog::append_committed` fails with `Error::Io` (e.g. ENOSPC, EIO) ([`log.rs`](../src/cdc/log.rs)) | `true` | `true` | Commit returns `CommittedWithDegradedCdc` (txn **is** committed); `active_writer` is dropped; later commits also return `CommittedWithDegradedCdc`; `checkpoint()` **skips** WAL truncation. | Fix the underlying I/O fault (e.g. free disk space) and **reopen** `Database`: `CdcLog::open` starts undegraded and `Database::open` re-projects `(cdc_last_ts, wal_latest_ts]` from `wal.log`. |
| A sync of a segment fails, in a checkpoint, a rotation or with `sync_on_append` ([`segment.rs`](../src/cdc/segment.rs)) | — | — | [Final for the whole database](TRANSACTIONS.md#after-a-failed-sync): the failing sync returns `RecoveryRequired(RecoveryCause::SyncFailed { .. })` and subsequent commits/checkpoints return `RecoveryRequired(RecoveryCause::PriorSyncFailure)`, so `wal.log` keeps the frames. | Reopen. `CdcLog::open` writes the frames after `flushed_commit_ts` of the manifest once more, because only the page cache may have them. |
| Live `CdcLog::append_committed` fails with a non-I/O error, Stage 3 CDC append panics ([`db.rs`](../src/db/mod.rs)), or `CdcLog::inner` mutex is poisoned ([`log.rs`](../src/cdc/log.rs)) | `false` | `true` | Live appends are refused (`CommittedWithDegradedCdc`) so frames stay in `wal.log`. `checkpoint()` keeps `wal.log` while appends are blocked. | Reopen so WAL-tail projection replays the unprojected frames into a fresh `CdcLog` (clearing `degradation`). |
| DDL catalog install fails after `LogicalDdl` was queued (`degrade_cdc_for_failed_ddl_install` in [`db.rs`](../src/db/mod.rs)) | `matches!(err, Error::Io(_))` | `true` | Returns the install error; later commits return `CommittedWithDegradedCdc`. `checkpoint()` preserves WAL. | Reopen `Database` so WAL recovery decides whether the catalog/DDL committed and projects `LogicalDdl` if present. |
| `Database::open` WAL-tail projection fails with `Error::Io` ([`db.rs`](../src/db/mod.rs)) | `true` | `true` | Projection loop **stops immediately** so remaining frames stay in `wal.log`; `open()` still succeeds; live commits return `CommittedWithDegradedCdc`; `checkpoint()` preserves WAL. | Resolve the I/O issue and reopen `Database`; the next open re-projects the remaining tail cleanly. |
| `Database::open` WAL-tail projection fails with a non-I/O per-frame error (e.g. corrupt payload or oversized frame) ([`db.rs`](../src/db/mod.rs)) | `false` | `false` | **Skips** only the defective frame and keeps projecting later frames; live commits continue normally (not wedged); `checkpoint()` may truncate WAL. | The skipped frame is a permanent gap; reopen clears the in-memory `CdcDegradation` once the WAL is past it. Affected consumers should re-bootstrap. |
| `CdcLog::open` fails to seal a non-final unsealed segment ([`log.rs`](../src/cdc/log.rs)) | `matches!(err, Error::Io(_))` | `retryable` | Retention GC Phase 2 stays stalled behind the unsealed segment. | Resolve the I/O issue and reopen so `CdcLog::open` retries `seal_and_sync`. |
| `CdcLog::open` adopts a `manifest.<seq>.tmp` (corrupt/missing `manifest.current`) ([`log.rs`](../src/cdc/log.rs)) | `false` | `false` | Promoted to `manifest.current`; live commits continue; only segment metadata is salvaged and affected slots require a fresh bootstrap. | Cleared on the next clean reopen; recreate slots from fresh snapshots. |
| `CdcLog::open` rebuilds manifest by scanning `.clog` segments (no valid manifest or `.tmp`) ([`log.rs`](../src/cdc/log.rs)) | `false` | `false` | Segment history survives, but **all durable slot state was lost** (`slots` is empty); live commits continue. | Recreate/re-bootstrap all durable CDC slots; the degradation flag clears on the next reopen once the rebuilt manifest is persisted. |
| `CdcLog::open` drops a missing or sub-header-length referenced segment and all later segments as a truncated tail, or truncates a non-final segment's torn tail ([`log.rs`](../src/cdc/log.rs)) | `false` | `false` | Truncated tail lowers `last_commit_ts` to surviving history so WAL-tail projection refills whatever `wal.log` still holds (dropped files are left on disk). Mid-stream torn tail is an unrecoverable gap. | Cleared on the next clean reopen; if frames were beyond WAL retention, re-bootstrap affected consumers. |

---

## Handle CDC errors and inspect on-disk files

### Error reference ([`error.rs`](../crates/fdb-query/src/error.rs))

| Error variant | Committed? | Required caller action |
| --- | --- | --- |
| `CdcSlotExpired { slot, requested_ts, min_available_ts }` | N/A (read/create) | Required history was lost or view output could not be rebuilt. Drop the expired slot (if durable) and bootstrap a new snapshot. |
| `CdcConsumerRaced { txn }` | **No** (nothing durable) | A CDC slot, materialized view, or explicit `CdcConfig` update enabled one of the tables this transaction already mutated while unwatched. Abort (or drop) the transaction and retry; the retry latches the updated `RecordingPolicy` and records deltas for that table. |
| `CommittedWithDegradedCdc { txn_id, commit_ts, source }` | **Yes** (durable & published) | **Do NOT retry** the transaction or DDL (`txn_id == TxnId::NONE` for DDL). Check `cdc_degradation()` and plan a database reopen to re-project the WAL tail. |
| `CdcCorrupt { path, offset, reason }` | N/A | A segment, frame or manifest failed CRC32C or structural validation, or a reader detected manifest/file watermark divergence. Inspect with `pax-inspect verify`. For view output beyond the recovered head, see [view recovery guidance](OPERATIONS.md#replicate-a-materialized-view). |
| `CdcRepairRequired { at_commit_ts, reason }` | N/A (read/complete) | For a missing base log append, fix the cause and reopen to replay `wal.log`. A stalled view output writer retries automatically. In both cases the slot stays valid. |
| `CdcSlotNotFound(name)` / `CdcSlotAlreadyExists(name)` | N/A | Slot name lookup or duplicate creation error. |
| `Unsupported(msg)` | **No** (pre-commit) | Transaction exceeded `max_txn_delta_rows`, `max_txn_delta_bytes`, or `max_txn_frame_bytes`. Abort and split the workload into smaller commits. |

### Inspecting `<db_dir>/cdc/` with `pax-inspect`

Run `pax-inspect` against a quiescent database directory ([`pax-inspect.rs`](../src/bin/pax-inspect.rs)):

```bash
cargo run --locked --bin pax-inspect -- /path/to/db summary
cargo run --locked --bin pax-inspect -- /path/to/db verify
```

`verify` also decodes every committed block of every view's output log. `summary` reports `CDC Flushed TS` from the meta page, and `verify` validates `manifest.current` plus every referenced `.clog` segment header, frame CRC32C, monotonic `commit_ts`, and sealed trailer:

```text
  [OK] CDC log verified (1/1 manifest segment(s) read, 8 frames, all CRC32C valid, 0 slot(s)).
Verification PASSED.
```

---

## Related documentation

- [DBSP_ZSETS.md](DBSP_ZSETS.md) — Algebraic Z-sets, incremental operator internals, view lifecycle, and SQL `CREATE MATERIALIZED VIEW` rules.
- [STORAGE_FORMAT.md](STORAGE_FORMAT.md) — Exact `.clog` segment, frame, sparse index, footer, `manifest.current`, and WAL wire formats.
- [ARCHITECTURE.md](ARCHITECTURE.md) — Three-layer architecture and group-commit pipeline.
- [TRANSACTIONS.md](TRANSACTIONS.md) — MVCC snapshot isolation and commit sequencing.
- [RUST_API.md](RUST_API.md#applying-z-set-deltas-ingestmodrs) — The opposite direction: applying Z-set deltas and copying tables of another database.
- [OPERATIONS.md](OPERATIONS.md) — Checkpointing, vacuuming, and operational recovery.
- [ERRORS.md](ERRORS.md) — Full `fdb::Error` catalog.

## Event-time constraints

A view event-time floor constrains both signs of the consolidated base delta before sync view selection and WAL submission, including async-only sources. A no-op passes. The floor is independent of slot acknowledgements and log retention. Recursive rounds and physical reclamation produce no extra events. A covered commit with zero net output contributes to `CdcReadEvent::Progress`.

## Native scalar functions and CDC

- **System table exclusion & predicates:** The hidden `fdb_functions` catalog table (`TableId(0x7fff_fffd)`) is excluded from CDC capture and never emits `ZSetDelta` or `Ddl` frames. CDC subscription predicates forbid native scalar functions (`Error::CdcInvalidSubscription` / `Error::SqlPlan`).
- **Blocked views and checkpoint pins:** Mutable `blocked_views` flags live outside `ViewCatalogEntry` bytes, so view output log fingerprints and checkpoints are unaffected. When a stored materialized view is blocked on open (either because `udf.enabled = false` or because a native function failed during recovery), its CDC checkpoint pin is preserved so required history is not evicted, no output cut is advertised, and `open_cdc_slot` / `create_view_cdc_slot*` fail with `Error::ViewBlocked` until the database is reopened with `udf.enabled = true` or the host drops the view's slots and then drops the view in dependency order.
