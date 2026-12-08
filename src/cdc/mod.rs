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

use std::collections::BTreeMap;

use arrow_array::Int64Array;

use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, rows_to_record_batch};
use crate::types::{ColumnDef, OrdValue, RowTuple, TableId, TableSchema, TxnId, Value, Weight};

pub use self::log::CdcLog;
pub use self::reader::CdcReader;

pub const DEFAULT_CDC_SEGMENT_SIZE_BYTES: usize = 64 * 1024 * 1024; // 64 MiB
pub const DEFAULT_CDC_MAX_RETENTION_BYTES: usize = 4 * 1024 * 1024 * 1024; // 4 GiB
pub const DEFAULT_CDC_WAL_CHUNK_ROWS: usize = 4096;

/// Configuration for the logical Z-set CDC log (`<db_dir>/cdc/`).
#[derive(Debug, Clone)]
pub struct CdcConfig {
    /// Emit logical Z-set deltas into `<db_dir>/cdc/` on every commit (default: `true`).
    pub enabled: bool,
    /// Target byte size before rotating and sealing a `.clog` segment (default: 64 MiB).
    pub segment_size_bytes: usize,
    /// Hard cap on total bytes retained across `.clog` segments before evicting oldest sealed
    /// segments (default: 4 GiB).
    pub max_retention_bytes: usize,
    /// Maximum consolidated rows per `WalRecord::LogicalDeltaChunk` frame (default: 4096).
    pub wal_chunk_rows: usize,
    /// If `true`, call `fdatasync` on the active `.clog` segment on every commit append
    /// (default: `false`; durability is already guaranteed by `wal.log` + recovery projection).
    pub sync_on_append: bool,
}

impl Default for CdcConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            segment_size_bytes: DEFAULT_CDC_SEGMENT_SIZE_BYTES,
            max_retention_bytes: DEFAULT_CDC_MAX_RETENTION_BYTES,
            wal_chunk_rows: DEFAULT_CDC_WAL_CHUNK_ROWS,
            sync_on_append: false,
        }
    }
}

impl CdcConfig {
    pub fn validate(&self) -> Result<()> {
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcSlot {
    pub name: String,
    pub acked_commit_ts: u64,
    pub table_filter: Option<Vec<TableId>>,
}

/// Operational telemetry snapshot for the logical CDC log.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CdcStats {
    pub segments: usize,
    pub bytes_retained: u64,
    pub last_commit_ts: u64,
    pub min_available_commit_ts: u64,
    pub min_pinned_commit_ts: u64,
    pub total_batches_appended: u64,
    pub segments_gc_deleted: u64,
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
