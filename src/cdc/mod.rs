//! Layer 2: Pure Feldera-style Z-set Logical Change Data Capture (CDC) Log (`src/cdc/`).
//!
//! Every committed transaction emits consolidated Z-set deltas (`ExecBatch` with signed
//! `Int64Array` weights, zero-weight rows eliminated) and DDL events into append-only,
//! checksummed `.clog` segments under `<db_dir>/cdc/`.
//!
//! Crash-atomicity with `wal.log` uses Option A:
//! - Stage 1 logs bounded `WalRecord::LogicalDeltaChunk`(s) + `TxnCommit` in a single WAL batch.
//! - Stage 2 runs one group `wal.flush_up_to(commit_lsn)`.
//! - Stage 3 appends the committed frame to `CdcLog` in strict `commit_ts` order and wakes tailers.
//! - `checkpoint()` flushes & syncs `CdcLog` before truncating `wal.log`.
//! - `Database::open()` sanitizes any torn `.clog` tail and projects `(cdc_last_ts, wal_latest_ts]`
//!   from `wal.log` into `CdcLog`.

pub mod codec;
pub mod log;
pub mod manifest;
pub mod reader;
pub mod segment;
pub(crate) mod subscription;
pub mod view_log;
pub use reader::{CdcSlotReader, CdcSlotReaderStats};
pub use subscription::{
    CdcBootstrap, CdcReadEvent, CdcSnapshot, CdcSubscription, CdcTableSubscription,
};
pub use view_log::ViewCdcStats;

use std::collections::BTreeMap;

use arrow_array::Int64Array;

use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, rows_to_record_batch};
use crate::types::{
    ColumnDef, OrdValue, RowTuple, TableId, TableSchema, TxnId, Value, ViewId, Weight,
};

pub use self::log::CdcLog;
pub use self::reader::CdcReader;
pub use self::segment::MAX_FRAME_PAYLOAD_LEN;

pub const DEFAULT_CDC_SEGMENT_SIZE_BYTES: usize = 64 * 1024 * 1024; // 64 MiB
pub const DEFAULT_CDC_MAX_RETENTION_BYTES: usize = 4 * 1024 * 1024 * 1024; // 4 GiB
pub const DEFAULT_CDC_WAL_CHUNK_ROWS: usize = 4096;
pub const DEFAULT_CDC_WAL_CHUNK_BYTES: usize = 8 * 1024 * 1024; // 8 MiB
/// Smallest accepted `CdcConfig::wal_chunk_bytes` (64 KiB).
pub const MIN_CDC_WAL_CHUNK_BYTES: usize = 64 * 1024;
/// Default `CdcConfig::max_txn_delta_rows` (8 Mi delta rows).
pub const DEFAULT_CDC_MAX_TXN_DELTA_ROWS: usize = 8 * 1024 * 1024;
/// Default `CdcConfig::max_txn_delta_bytes` (1 GiB).
pub const DEFAULT_CDC_MAX_TXN_DELTA_BYTES: usize = 1024 * 1024 * 1024;

/// Configuration for the logical Z-set CDC log (`<db_dir>/cdc/`).
#[derive(Debug, Clone)]
pub struct CdcConfig {
    /// Emit logical Z-set deltas into `<db_dir>/cdc/` on every commit (default: `false`).
    ///
    /// When disabled, a durable slot or materialized view still enables CDC recording. A `Sync`
    /// view receives deltas directly, but a restart replays the log on top of its checkpoint.
    /// Sealed segments are retained only while a durable slot or view needs them; otherwise GC
    /// reclaims them after flushing. A consumer that needs
    /// history must create a durable slot -- an ad-hoc `Database::open_cdc_reader` pins nothing.
    pub enabled: bool,
    /// Target byte size before rotating and sealing a `.clog` segment (default: 64 MiB).
    pub segment_size_bytes: usize,
    /// Hard cap on total bytes retained across `.clog` segments before evicting oldest sealed
    /// segments (default: 4 GiB).
    ///
    /// This is the *backstop* for a lagging or abandoned consumer, not the expected footprint: a
    /// log with nothing pinning it never approaches the cap (see [`CdcConfig::enabled`]). A
    /// consumer whose slot falls behind far enough to be evicted receives
    /// [`crate::Error::CdcSlotExpired`].
    pub max_retention_bytes: usize,
    /// Separate retained output limit per durably subscribed view.
    pub view_max_retention_bytes: usize,
    /// Maximum consolidated rows per `WalRecord::LogicalDeltaChunk` frame (default: 4096).
    ///
    /// `wal_chunk_rows` and [`CdcConfig::wal_chunk_bytes`] are **both** enforced; whichever
    /// bound binds first determines the chunk size.
    pub wal_chunk_rows: usize,
    /// Hard byte ceiling for the payload of one `WalRecord::LogicalDeltaChunk` (default: 8 MiB).
    ///
    /// Row counts alone cannot bound a chunk: 4096 rows of ~1 MiB blobs encode to ~4 GiB, which
    /// no longer fits the WAL frame's `u32` `payload_len`. Chunking therefore encodes a candidate
    /// row slice and halves it until the encoded entry fits this budget (a single row that still
    /// does not fit is emitted alone and caught by the per-transaction frame check).
    ///
    /// `wal_chunk_rows` and `wal_chunk_bytes` are **both** enforced; whichever binds first wins.
    pub wal_chunk_bytes: usize,
    /// Per-transaction `.clog` frame payload ceiling, enforced *before* the transaction is
    /// appended to the WAL (default: [`MAX_FRAME_PAYLOAD_LEN`], 256 MiB).
    ///
    /// A transaction whose packed CDC frame would exceed this fails cleanly pre-commit with
    /// `Error::Unsupported` rather than committing durably with an unwritable CDC frame. The
    /// same ceiling is applied when `Database::open` projects the WAL logical tail. Tunable
    /// downward for tests and for operators who want to cap transaction fan-out; it is clamped
    /// by `MAX_FRAME_PAYLOAD_LEN`, which remains the last-resort segment-level defence.
    pub max_txn_frame_bytes: usize,
    /// Maximum number of buffered logical delta rows one transaction may accumulate before it
    /// is rejected (default: 8 Mi rows; `0` means unlimited).
    ///
    /// A transaction buffers one delta row per `INSERT`, one per `DELETE` and **two** per
    /// `UPDATE` (the retraction and the insertion), held in memory until commit consolidates
    /// them. Without a cap a single bulk load grows that buffer without bound and the process
    /// dies by OOM instead of failing cleanly; the breach is reported at the mutation call, so
    /// nothing is durable and nothing is published.
    ///
    /// `max_txn_delta_rows` and [`CdcConfig::max_txn_delta_bytes`] are **both** enforced;
    /// whichever bound binds first rejects the transaction. Row counts alone cannot bound the
    /// buffer (wide `VarChar`/`VarBytes` rows are arbitrarily large), and byte estimates alone
    /// make a cheap per-row ceiling expensive to reason about -- the same pairing as
    /// [`CdcConfig::wal_chunk_rows`] + [`CdcConfig::wal_chunk_bytes`].
    ///
    /// The default is deliberately far above any reasonable transaction: 8 Mi rows is ~256 MiB
    /// of buffer even for the narrowest possible row, so in practice `max_txn_delta_bytes`
    /// binds first for wide rows and this bound catches the pathological
    /// many-narrow-rows-with-no-blobs case.
    pub max_txn_delta_rows: usize,
    /// Approximate ceiling on the in-memory footprint of one transaction's buffered logical
    /// delta rows, in bytes (default: 1 GiB; `0` means unlimited).
    ///
    /// Accounted per pushed row as the inline `Value` storage plus the heap payload of the
    /// variable-length variants, so it tracks the dominant cost without re-encoding anything.
    /// 1 GiB is four times [`CdcConfig::max_txn_frame_bytes`]'s 256 MiB default ceiling: a
    /// transaction buffering more than that can essentially never produce a writable frame
    /// anyway, and the 4x headroom leaves room for consolidation to cancel rows out before the
    /// frame check runs.
    ///
    /// See [`CdcConfig::max_txn_delta_rows`]; both bounds are enforced.
    pub max_txn_delta_bytes: usize,
    /// If `true`, call `fdatasync` on the active `.clog` segment on every commit append
    /// (default: `false`; durability is already guaranteed by `wal.log` + recovery projection).
    pub sync_on_append: bool,
}

impl Default for CdcConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            segment_size_bytes: DEFAULT_CDC_SEGMENT_SIZE_BYTES,
            max_retention_bytes: DEFAULT_CDC_MAX_RETENTION_BYTES,
            view_max_retention_bytes: DEFAULT_CDC_MAX_RETENTION_BYTES,
            wal_chunk_rows: DEFAULT_CDC_WAL_CHUNK_ROWS,
            wal_chunk_bytes: DEFAULT_CDC_WAL_CHUNK_BYTES,
            max_txn_frame_bytes: MAX_FRAME_PAYLOAD_LEN,
            max_txn_delta_rows: DEFAULT_CDC_MAX_TXN_DELTA_ROWS,
            max_txn_delta_bytes: DEFAULT_CDC_MAX_TXN_DELTA_BYTES,
            sync_on_append: false,
        }
    }
}

impl CdcConfig {
    pub fn validate(&self) -> Result<()> {
        if self.view_max_retention_bytes == 0 {
            return Err(Error::InvalidConfig(
                "cdc.view_max_retention_bytes must be positive".into(),
            ));
        }
        if self.segment_size_bytes < 512 {
            return Err(Error::InvalidConfig(
                "cdc.segment_size_bytes must be >= 512".into(),
            ));
        }
        if self.max_retention_bytes < self.segment_size_bytes {
            return Err(Error::InvalidConfig(
                "cdc.max_retention_bytes must be >= cdc.segment_size_bytes".into(),
            ));
        }
        if self.wal_chunk_rows == 0 {
            return Err(Error::InvalidConfig(
                "cdc.wal_chunk_rows must be > 0".into(),
            ));
        }
        if self.wal_chunk_bytes < MIN_CDC_WAL_CHUNK_BYTES {
            return Err(Error::InvalidConfig(format!(
                "cdc.wal_chunk_bytes must be >= {MIN_CDC_WAL_CHUNK_BYTES}"
            )));
        }
        if self.wal_chunk_bytes > MAX_FRAME_PAYLOAD_LEN {
            return Err(Error::InvalidConfig(format!(
                "cdc.wal_chunk_bytes must be <= {MAX_FRAME_PAYLOAD_LEN}"
            )));
        }
        if self.max_txn_frame_bytes == 0 {
            return Err(Error::InvalidConfig(
                "cdc.max_txn_frame_bytes must be > 0".into(),
            ));
        }
        if self.max_txn_frame_bytes > MAX_FRAME_PAYLOAD_LEN {
            return Err(Error::InvalidConfig(format!(
                "cdc.max_txn_frame_bytes must be <= {MAX_FRAME_PAYLOAD_LEN}"
            )));
        }
        Ok(())
    }
}

/// One atomic committed transaction (or DDL event) in the logical CDC stream.
#[derive(Debug, Clone)]
pub struct CdcBatch {
    pub commit_ts: u64,
    pub txn_id: TxnId,
    pub entries: Vec<CdcEntry>,
}

/// Individual entry within a [`CdcBatch`].
#[derive(Debug, Clone)]
pub enum CdcEntry {
    /// Pure Feldera-style Z-set delta for a table (user columns + non-zero `Int64Array` weights;
    /// no `_row_id` or Debezium envelope).
    ZSetDelta {
        table_id: TableId,
        schema_version: u32,
        delta: ExecBatch,
    },
    /// Schema lifecycle event ordered strictly by `commit_ts`.
    Ddl(CdcDdlEvent),
    /// Consolidated Z-set delta emitted by a live materialized view (`open_view_cdc_reader`).
    ///
    /// Exposed as an immutable, replayable [`crate::exec::spill::SpineSnapshot`] so arbitrarily
    /// large or spilled view deltas remain bounded in memory while preserving atomic per-commit
    /// delivery.
    ViewZSetDelta {
        view_id: ViewId,
        view_name: String,
        delta: crate::exec::spill::SpineSnapshot,
    },
}

/// Logical DDL event persisted in the CDC stream.
#[derive(Debug, Clone, PartialEq)]
pub enum CdcDdlEvent {
    CreateTable {
        table_id: TableId,
        schema: TableSchema,
    },
    AddColumn {
        table_id: TableId,
        schema_version: u32,
        column: ColumnDef,
    },
    DropTable {
        table_id: TableId,
    },
}

impl CdcDdlEvent {
    pub fn table_id(&self) -> TableId {
        match self {
            CdcDdlEvent::CreateTable { table_id, .. }
            | CdcDdlEvent::AddColumn { table_id, .. }
            | CdcDdlEvent::DropTable { table_id } => *table_id,
        }
    }
}

/// Durable named CDC consumer slot persisted in `cdc/manifest.current`.
#[derive(Debug, Clone, PartialEq)]
pub struct CdcSlot {
    pub name: String,
    pub acked_commit_ts: u64,
    pub generation: u64,
    pub subscription: CdcSubscription,
    pub bootstrap_pending: bool,
    /// The shared view output epoch, independent of the slot generation.
    pub view_epoch: Option<u64>,
    /// A tombstone records the first available position after forced eviction.
    pub expired_at: Option<u64>,
    pub(crate) definition: Vec<u8>,
    pub(crate) schemas: Vec<TableSchema>,
}

/// Operational telemetry snapshot for the logical CDC log.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CdcStats {
    pub segments: usize,
    pub bytes_retained: u64,
    pub last_commit_ts: u64,
    /// Oldest `commit_ts` this log can still serve. Reads below it report
    /// [`crate::Error::CdcSlotExpired`] rather than silently starting late.
    pub min_available_commit_ts: u64,
    /// Lowest `commit_ts` pinned by a durable slot or subscribed view, or `None` when **nothing**
    /// pins the log -- a materially different state from "pinned at commit 0", which is what this
    /// field used to report for an unpinned log. With nothing pinned, every sealed segment is
    /// GC-eligible as soon as it is flushed. An ad-hoc `CdcReader` pins nothing.
    pub min_pinned_commit_ts: Option<u64>,
    pub total_batches_appended: u64,
    /// Frame bytes, headers included, appended during this session.
    pub total_bytes_appended: u64,
    pub segments_gc_deleted: u64,
    /// Segments GC dropped from the manifest whose `.clog` file could not be unlinked. The log
    /// stays consistent -- nothing references them -- but their bytes are leaked and still count
    /// against the filesystem, so a non-zero value means retention is not actually being
    /// enforced on disk and needs an operator's attention.
    pub segments_gc_unlink_failures: u64,
    /// `true` once the CDC stream has a known gap or an unprojected tail. The human-readable
    /// cause is available via `Database::cdc_degradation`.
    pub degraded: bool,
    /// `true` when the degradation may heal on a reopen (e.g. an I/O failure such as ENOSPC);
    /// `false` for a permanent per-frame defect that was skipped.
    pub degraded_retryable: bool,
}

/// Why the logical CDC stream is no longer known to be complete.
///
/// Recorded once (the first degradation wins) and cleared only by reopening the database, which
/// re-projects the WAL logical tail and heals a retryable degradation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcDegradation {
    /// Human-readable cause of the first failure.
    pub reason: String,
    /// The `commit_ts` whose frame failed.
    pub at_commit_ts: u64,
    /// `true` if a reopen may succeed (I/O class failures); `false` for a permanent defect.
    pub retryable: bool,
}

/// Consolidate raw per-row transaction mutations `(values, weight)` for a single table into a
/// pure Z-set `ExecBatch`:
/// - Pads rows written before an `ALTER TABLE ADD COLUMN` with column defaults.
/// - Folds identical tuples (using `OrdValue` / `total_cmp` floats & exact NULL equality)
///   with checked `i64` weight addition.
/// - Eliminates all rows whose net weight cancels to `0`.
///
/// Returns `Ok(None)` if every mutation in the transaction cancelled out.
pub fn consolidate_pending_deltas(
    schema: &TableSchema,
    raw: &[(Vec<Value>, Weight)],
) -> Result<Option<ExecBatch>> {
    if raw.is_empty() {
        return Ok(None);
    }
    let expected_cols = schema.columns.len();
    let mut folded: BTreeMap<RowTuple, Weight> = BTreeMap::new();

    for (vals, w) in raw {
        if *w == 0 {
            continue;
        }
        let mut tuple: RowTuple = Vec::with_capacity(expected_cols);
        for v in vals {
            tuple.push(OrdValue(v.clone()));
        }
        while tuple.len() < expected_cols {
            let col_def = &schema.columns[tuple.len()];
            let def = col_def.default.clone().unwrap_or(Value::Null);
            tuple.push(OrdValue(def));
        }
        let entry = folded.entry(tuple).or_insert(0);
        *entry = entry
            .checked_add(*w)
            .ok_or_else(|| Error::SqlExec("Z-set delta weight overflow".into()))?;
    }

    let mut rows: Vec<Vec<Value>> = Vec::with_capacity(folded.len());
    let mut weights: Vec<i64> = Vec::with_capacity(folded.len());
    for (tuple, w) in folded {
        if w != 0 {
            rows.push(tuple.into_iter().map(|ov| ov.0).collect());
            weights.push(w);
        }
    }

    if rows.is_empty() {
        return Ok(None);
    }

    let arrow_schema = schema.to_arrow_schema(None, false);
    let rb = rows_to_record_batch(&arrow_schema, &rows)?;
    let eb = ExecBatch::with_weights(rb, Int64Array::from(weights))?;
    Ok(Some(eb))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::DataType;

    #[test]
    fn consolidate_cancels_zero_weights_and_distinguishes_signed_zero_and_nulls() {
        let schema = TableSchema {
            table_id: TableId(1),
            name: "t".into(),
            version: 1,
            columns: vec![
                ColumnDef::new("k", DataType::Float64, true),
                ColumnDef::new("v", DataType::Int64, false),
            ],
        };
        let raw = vec![
            // Insert then delete same row -> cancels out!
            (vec![Value::Float64(1.0), Value::Int64(10)], 1),
            (vec![Value::Float64(1.0), Value::Int64(10)], -1),
            // -0.0 and +0.0 are distinct under total_cmp
            (vec![Value::Float64(-0.0), Value::Int64(1)], 1),
            (vec![Value::Float64(0.0), Value::Int64(1)], 1),
            // Two identical NULL rows fold to weight +2
            (vec![Value::Null, Value::Int64(2)], 1),
            (vec![Value::Null, Value::Int64(2)], 1),
            // Two NaNs fold to weight +2
            (vec![Value::Float64(f64::NAN), Value::Int64(3)], 1),
            (vec![Value::Float64(f64::NAN), Value::Int64(3)], 1),
        ];
        let consolidated = consolidate_pending_deltas(&schema, &raw).unwrap().unwrap();
        assert_eq!(consolidated.num_rows(), 4);
        let ws = consolidated.weights_slice().unwrap();
        let total_w: i64 = ws.iter().sum();
        assert_eq!(total_w, 6);
    }
}
