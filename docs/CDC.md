# Logical Z-Set CDC Log (`src/cdc/`)

The logical CDC log is **Layer 2** of `fdb`'s three-layer design: the single commit-ordered
stream of pure Z-set deltas that sits between purely relational storage and every incremental
consumer.

```mermaid
flowchart LR
    L1["Layer 1 — Relational PAX B+ Tree\n(data.pax + wal.log)\nrow_ids, xmin, xmax, user columns"]
    L2["Layer 2 — Logical Z-Set CDC Log\n(src/cdc/ writing the db_dir/cdc/ directory)\n.clog segments + manifest.current"]
    L3A["Layer 3a — Live DBSP Views\nDistinctView / GroupByView / JoinView"]
    L3B["Layer 3b — External Consumers\ndurable slots + CdcReader"]
    L1 -- "commit-time consolidated Δ" --> L2
    L2 --> L3A
    L2 --> L3B
```

**Why weights left storage.** Earlier revisions carried a signed `i64` multiplicity per slot
inside every PAX leaf page. That coupled three unrelated lifetimes — OLTP row versions, Z-set
multiplicities, and view lag — into one page format, and it made historical deltas depend on
unvacuumed MVCC history. Layer 1 is now purely relational with zero per-slot Z-set overhead,
`VACUUM` reclaims dead row versions whenever the GC horizon allows regardless of consumer lag,
and multiplicities live only in the CDC log where retention is an explicit, pinned decision.
Readers that want a Z-set view of a *snapshot* get weights from
`ArrowZSetBatch::from_unweighted` ([`src/dbsp/zset.rs`](../src/dbsp/zset.rs)), not from storage.

- Algebra and incremental operators: [`docs/DBSP_ZSETS.md`](DBSP_ZSETS.md).
- Exact on-disk bytes (`.clog` header, frame, sealed trailer, `manifest.current`):
  [`docs/STORAGE_FORMAT.md` §8](STORAGE_FORMAT.md). This page does not repeat them.

---

## 1. Commit Path

A transaction buffers one logical delta row per `INSERT`, one per `DELETE`, and **two** per
`UPDATE` (the retraction and the insertion). Buffering is latched on when the database opens if
anything can consume deltas — a durable slot, a registered view, or the default
`CdcConfig::enabled = true` — and arming is monotonic, so it is never turned back off.

On commit ([`src/db.rs`](../src/db.rs), `TxnState::commit`):

```mermaid
flowchart TB
    CONS["consolidate_pending_deltas per table (src/cdc/mod.rs)\nfold identical tuples, pad ALTER-added columns,\neliminate net-zero weights"]
    S1["Stage 1 (commit_assign_lock)\nreserve monotonic commit_ts; buffer the\nLogicalDeltaChunk frames plus TxnCommit\natomically into wal.log"]
    S2["Stage 2\none group fdatasync epoch"]
    S3["Stage 3 (commit_publish_state)\npublish Committed; append the frame to cdc/seg_*.clog\nin strict commit_ts order; apply DBSP views"]
    CONS --> S1 --> S2 --> S3
```

Consolidation folds identical tuples with checked `i64` weight addition (`OrdValue` ordering,
`total_cmp` floats, exact `NULL` equality) and drops every row whose net weight cancels to `0`;
a transaction all of whose mutations cancel emits no delta at all. The result is a pure Z-set
`ExecBatch` — user columns plus a non-zero `Int64Array` of weights, with no `_row_id` column and
no Debezium-style envelope.

Large transactions are chunked: `LogicalDeltaChunk` frames are bounded by **both**
`CdcConfig::wal_chunk_rows` and `CdcConfig::wal_chunk_bytes`, whichever binds first, because row
counts alone cannot bound a frame whose `payload_len` is a `u32`.

**DDL** (`CreateTable`, `AddColumn`, `DropTable`) is logged as `WalRecord::LogicalDdl` and lands
in the same stream, ordered on the same `commit_ts` timeline as data deltas — so a consumer sees
a column appear before the first delta that uses it.

---

## 2. Public API

### Slots and readers ([`src/db.rs`](../src/db.rs))

| Method | Purpose |
|---|---|
| `create_cdc_slot(name, from_commit_ts, table_filter)` | Create a durable slot starting at `from_commit_ts` (inclusive). |
| `create_cdc_slot_with_snapshot(name, table_filter)` | Create a durable slot **atomically aligned** with an MVCC `OwnedTransaction`; guarantees `snap.read_ts() == slot.acked_commit_ts`. |
| `open_cdc_slot(name)` | `CdcReader` resuming at the slot's `acked_commit_ts + 1`. |
| `open_cdc_reader(from_commit_ts, table_filter)` | Ad-hoc `CdcReader`. **Pins nothing** — segments it still needs may be reclaimed under it. |
| `ack_cdc_slot(name, commit_ts)` | Advance a slot's durable watermark and trigger segment GC. |
| `drop_cdc_slot(name)` / `list_cdc_slots()` | Remove / enumerate durable slots. |
| `cdc_stats()` | `CdcStats` telemetry snapshot (see §5). |
| `cdc_degradation()` | `Option<CdcDegradation>` — why the stream is no longer known to be complete. |

`table_filter: Option<Vec<TableId>>` restricts a slot or reader to a set of tables; `None` means
every table.

### `CdcReader` ([`src/cdc/reader.rs`](../src/cdc/reader.rs))

| Method | Purpose |
|---|---|
| `next_batch()` | Next `Option<CdcBatch>`; `None` at the current tail. |
| `next_batch_blocking(timeout)` | Block until a batch arrives or `timeout` elapses. |
| `position()` | Next `commit_ts` this reader will return. |

### Stream shapes ([`src/cdc/mod.rs`](../src/cdc/mod.rs))

```rust
pub struct CdcBatch {           // one atomic committed transaction (or DDL event)
    pub commit_ts: u64,
    pub txn_id: TxnId,
    pub entries: Vec<CdcEntry>,
}

pub enum CdcEntry {
    ZSetDelta { table_id: TableId, schema_version: u32, delta: ExecBatch },
    Ddl(CdcDdlEvent),           // CreateTable | AddColumn | DropTable
}

pub struct CdcSlot {            // persisted in cdc/manifest.current
    pub name: String,
    pub acked_commit_ts: u64,
    pub table_filter: Option<Vec<TableId>>,
}
```

---

## 3. Gap-Free, Duplicate-Free Bootstrap

A consumer that needs the *current* table state plus every subsequent change must align a
snapshot with a slot. `create_cdc_slot_with_snapshot` does this atomically, draining in-flight
commits so no transaction can land in neither the snapshot nor the tail:

```rust
let (slot, snap) = db.create_cdc_slot_with_snapshot("my_consumer", None)?;
// 1. Scan `snap` to materialize the base state at `slot.acked_commit_ts`.
//    (weights for that snapshot come from ArrowZSetBatch::from_unweighted)
// 2. Then tail the log from the slot:
let mut reader = db.open_cdc_slot("my_consumer")?;
while let Some(batch) = reader.next_batch_blocking(Some(Duration::from_millis(250)))? {
    apply(&batch)?;
    db.ack_cdc_slot("my_consumer", batch.commit_ts)?;   // ack only after apply is durable
}
```

This yields the equivalence

$$\text{snapshot}(\text{read\_ts}) \;+\; \sum_{t > \text{read\_ts}} \Delta_{\text{CDC}}(t) \;=\; \text{current table state}$$

Ack **after** your side effect is durable, never before: a slot's `acked_commit_ts` is the
restart point, and acking early converts a crash into silent data loss. Acking is also what
releases retention, so a consumer that never acks pins the log forever.

---

## 4. Retention and GC

- `.clog` segments rotate and seal at `CdcConfig::segment_size_bytes` (default 64 MiB), writing
  a sparse `(commit_ts, file_offset)` index sampled roughly every 64 KiB of frame data for
  $O(\log B)$ seeks.
- A sealed segment is reclaimed once every durable slot (and every subscribed view watermark)
  has acknowledged past its `max_commit_ts`. GC persists the new manifest *before* unlinking any
  file, so a crash mid-GC can only leak bytes, never lose a referenced segment.
- **With nothing pinning the log, every sealed segment is GC-eligible as soon as it is
  flushed.** The steady-state footprint of the default configuration is therefore roughly one
  active segment, not `max_retention_bytes`. A consumer that needs history must create a durable
  slot; an ad-hoc reader pins nothing.
- `CdcConfig::max_retention_bytes` (default 4 GiB) is the backstop for a lagging or abandoned
  slot: exceeding it evicts oldest-first, and the abandoned slot's next read fails with
  `Error::CdcSlotExpired { slot, requested_ts, min_available_ts }`.
- Retention is entirely **decoupled from `VACUUM`**. Reclaiming dead row versions in Layer 1
  never truncates the delta history, and a lagging consumer never blocks OLTP vacuuming.

---

## 5. Configuration ([`src/cdc/mod.rs`](../src/cdc/mod.rs))

`DbConfig::cdc`:

| Field | Default | Notes |
|---|---|---|
| `enabled` | `true` | Emit deltas on every commit. Because it defaults on, every database writes `.clog` segments. |
| `segment_size_bytes` | 64 MiB | Target size before rotating and sealing a segment. |
| `max_retention_bytes` | 4 GiB | Hard cap before oldest-first eviction. A backstop, not the expected footprint. |
| `wal_chunk_rows` | 4096 | Max consolidated rows per `LogicalDeltaChunk`. |
| `wal_chunk_bytes` | 8 MiB | Hard payload ceiling per `LogicalDeltaChunk`. Both bounds are enforced. |
| `max_txn_frame_bytes` | 256 MiB (`MAX_FRAME_PAYLOAD_LEN`) | Per-transaction `.clog` frame ceiling, checked **pre-commit** so an unwritable frame fails cleanly instead of committing. |
| `max_txn_delta_rows` | 8 Mi rows (`0` = unlimited) | Buffered delta rows per transaction; breach is reported at the mutation call, so nothing is durable. |
| `max_txn_delta_bytes` | 1 GiB (`0` = unlimited) | Approximate in-memory ceiling for the same buffer. Both bounds are enforced. |
| `sync_on_append` | `false` | `fdatasync` the active segment on every append. Unnecessary for durability — `wal.log` plus recovery projection already guarantee it. |

`CdcStats` from `Database::cdc_stats()` reports `segments`, `bytes_retained`, `last_commit_ts`,
`min_available_commit_ts`, `min_pinned_commit_ts: Option<u64>` (`None` when *nothing* pins the
log), `total_batches_appended`, `segments_gc_deleted`, `segments_gc_unlink_failures` (non-zero
means retention is not actually being enforced on disk and needs attention), `degraded`, and
`degraded_retryable`.

---

## 6. Crash Atomicity and Durability

The log is deliberately **not** independently durable per commit; `wal.log` is the source of
truth and the CDC log is reconstructed from it.

1. Stage 1 appends `[LogicalDeltaChunk..., TxnCommit]` atomically into `wal.log`; Stage 2 fsyncs.
   A frame is therefore durable in the WAL before it exists in `cdc/`.
2. `Database::open()` sanitizes and truncates any torn `.clog` tail, runs WAL recovery, then
   **projects** every committed frame with `commit_ts` above the log's last durable timestamp
   into `cdc/` before syncing. A successful reopen heals a retryable degradation.
3. `checkpoint()` flushes and fsyncs CDC segments + the manifest **before** truncating
   `wal.log`, and stamps the resulting `cdc_flushed_commit_ts` into both the `Checkpoint` record
   and the meta page.
4. While the log is *retryably* degraded, checkpoints take the non-truncating branch: truncating
   `wal.log` would turn a transient failure into a permanent gap. The trade-off is that
   `wal.log` keeps growing, which is observable via `CdcStats::degraded_retryable`.

### Errors a consumer or writer must handle

| Error | Meaning |
|---|---|
| `CdcSlotExpired { slot, requested_ts, min_available_ts }` | The slot fell behind retention. Re-bootstrap with `create_cdc_slot_with_snapshot`. |
| `CdcConsumerRaced { txn }` | A slot or view was registered after this transaction had already discarded its deltas. **Nothing is durable** — abort and retry; the retry records deltas. |
| `CommittedWithDegradedCdc { txn_id, commit_ts, source }` | The transaction **did commit durably**, but Stage 3 could not append its frame. Only the stream is affected — do **not** retry the transaction. |
| `CdcCorrupt { path, offset, reason }` | A frame failed its CRC32C or structural checks. |
| `CdcSlotNotFound` / `CdcSlotAlreadyExists` | Slot lifecycle errors. |

### Inspecting the log

`pax-inspect <db_dir> verify` includes a CDC step that walks `<db_dir>/cdc/`, and
`pax-inspect <db_dir> summary` prints the meta page's `CDC Flushed TS` alongside the format
version.

---

## Related Documentation

- [`docs/DBSP_ZSETS.md`](DBSP_ZSETS.md) — Z-set algebra, incremental operators, view APIs.
- [`docs/STORAGE_FORMAT.md`](STORAGE_FORMAT.md) — `.clog` segment, frame, trailer and manifest bytes (§8); WAL framing (§7).
- [`docs/ARCHITECTURE.md`](ARCHITECTURE.md) — where the CDC log sits in the layered design, and the group-commit pipeline.
