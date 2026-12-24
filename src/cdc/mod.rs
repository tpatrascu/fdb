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

use std::collections::{BTreeMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::Int64Array;

use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, rows_to_record_batch};
use crate::exec::stop;
use crate::types::{
    ColumnDef, OrdValue, RowTuple, TableId, TableSchema, TxnId, Value, ViewId, Weight, read_u8,
    read_u32, read_u64,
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

/// Current wall-clock UTC time in milliseconds since UNIX_EPOCH.
#[inline]
pub(crate) fn system_wall_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().min(u64::MAX as u128) as u64)
}

/// Explicit base-table CDC capture override stored in [`CdcConfig`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum CdcCaptureMode {
    /// Automatic only: record base tables required by active/seeding materialized views and
    /// active durable base replication slots.
    #[default]
    Auto,
    /// Explicitly record every existing and future base table and all table DDL.
    AllTables,
    /// Explicitly record the listed base tables (in addition to active views and slots).
    Tables(Vec<TableId>),
}

impl CdcCaptureMode {
    pub fn auto() -> Self {
        Self::Auto
    }

    pub fn all_tables() -> Self {
        Self::AllTables
    }

    pub fn tables(ids: impl IntoIterator<Item = TableId>) -> Self {
        let mut ids: Vec<TableId> = ids.into_iter().collect();
        ids.sort_unstable();
        Self::Tables(ids)
    }

    /// Sort `Tables` in place for canonical encoding.
    pub(crate) fn sort_canonical(&mut self) {
        if let Self::Tables(ids) = self {
            ids.sort_unstable();
        }
    }
}

/// Derived effective base-table CDC recording scope: union of explicit [`CdcConfig::capture`],
/// active durable base slots, active/seeding materialized views' transitive base tables, and
/// any tables awaiting durable manifest floor clearing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CdcRecordingScope {
    /// No base tables are being recorded.
    None,
    /// Every existing and future base table (and all table DDL) is recorded.
    AllTables,
    /// Only the sorted, unique set of base tables (and their DDL) is recorded.
    Tables(Vec<TableId>),
}

impl CdcRecordingScope {
    #[inline]
    pub fn is_empty(&self) -> bool {
        matches!(self, Self::None)
    }

    #[inline]
    pub fn is_all_tables(&self) -> bool {
        matches!(self, Self::AllTables)
    }

    #[inline]
    pub fn includes(&self, table_id: TableId) -> bool {
        match self {
            Self::None => false,
            Self::AllTables => true,
            Self::Tables(ids) => ids.binary_search(&table_id).is_ok(),
        }
    }

    #[inline]
    pub fn enabled_table_count(&self) -> usize {
        match self {
            Self::None | Self::AllTables => 0,
            Self::Tables(ids) => ids.len(),
        }
    }
}

/// Optional per-object retention override persisted inside [`CdcConfig`].
///
/// Any `None` field inherits the corresponding database-wide default in [`CdcConfig`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CdcRetentionOverride {
    /// Minimum time (seconds) to retain sealed history for an enabled object even after all
    /// consumers acknowledge (`Some(0)` = eager reclamation; `None` = inherit default).
    pub min_retention_secs: Option<u64>,
    /// Maximum retention period (seconds) before expiring lagging consumers (`Some(0)` = no age
    /// limit / byte-cap only; `None` = inherit default).
    pub max_retention_secs: Option<u64>,
    /// Hard byte ceiling for this object's retained history (`None` = inherit default).
    pub max_retention_bytes: Option<usize>,
}

impl CdcRetentionOverride {
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.min_retention_secs.is_none()
            && self.max_retention_secs.is_none()
            && self.max_retention_bytes.is_none()
    }
}

/// Resolved effective retention parameters for one base table or materialized view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CdcEffectiveRetention {
    pub min_retention_secs: u64,
    pub max_retention_secs: u64,
    pub max_retention_bytes: usize,
}

/// Durable internal database configuration for the logical Z-set CDC log (`<db_dir>/cdc/`) and
/// per-view durable output logs (`views/v_<id>/cdc/`), persisted in WAL-backed `CatalogData`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcConfig {
    /// Explicit base-table capture scope (default: [`CdcCaptureMode::Auto`]).
    ///
    /// With `Auto`, only tables required by active/seeding materialized views or durable base
    /// replication slots are recorded. Dropping the last consumer for a table automatically
    /// disables recording for that table.
    pub capture: CdcCaptureMode,
    /// Target byte size before rotating and sealing a `.clog` segment (default: 64 MiB).
    pub segment_size_bytes: usize,
    /// Default minimum retention window in seconds for enabled base tables (default: `0`).
    pub min_retention_secs: u64,
    /// Default maximum retention period in seconds for base tables (`0` = no age limit; default: `0`).
    pub max_retention_secs: u64,
    /// Hard global cap on total bytes retained across base `.clog` segments before evicting
    /// oldest sealed segments (default: 4 GiB).
    pub max_retention_bytes: usize,
    /// Default minimum retention window in seconds for durably subscribed view outputs (default: `0`).
    pub view_min_retention_secs: u64,
    /// Default maximum retention period in seconds for durably subscribed view outputs (`0` = no
    /// age limit; default: `0`).
    pub view_max_retention_secs: u64,
    /// Default retained output byte limit per durably subscribed view (default: 4 GiB).
    pub view_max_retention_bytes: usize,
    /// Maximum consolidated rows per `WalRecord::LogicalDeltaChunk` frame (default: 4096).
    ///
    /// `wal_chunk_rows` and [`CdcConfig::wal_chunk_bytes`] are **both** enforced; whichever
    /// bound binds first determines the chunk size.
    pub wal_chunk_rows: usize,
    /// Hard byte ceiling for the payload of one `WalRecord::LogicalDeltaChunk` (default: 8 MiB).
    pub wal_chunk_bytes: usize,
    /// Per-transaction `.clog` frame payload ceiling, enforced *before* the transaction is
    /// appended to the WAL (default: [`MAX_FRAME_PAYLOAD_LEN`], 256 MiB).
    pub max_txn_frame_bytes: usize,
    /// Maximum number of buffered logical delta rows one transaction may accumulate on enabled
    /// tables before it is rejected (default: 8 Mi rows; `0` means unlimited).
    pub max_txn_delta_rows: usize,
    /// Approximate ceiling on the in-memory footprint of one transaction's buffered logical
    /// delta rows on enabled tables, in bytes (default: 1 GiB; `0` means unlimited).
    pub max_txn_delta_bytes: usize,
    /// If `true`, call `fdatasync` on the active `.clog` segment on every commit append
    /// (default: `false`; durability is already guaranteed by `wal.log` + recovery projection).
    pub sync_on_append: bool,
    /// Granular per-table retention overrides (cleaned up atomically on `DROP TABLE`).
    pub table_retention: BTreeMap<TableId, CdcRetentionOverride>,
    /// Granular per-view output retention overrides (cleaned up atomically on `DROP MATERIALIZED VIEW`).
    pub view_retention: BTreeMap<ViewId, CdcRetentionOverride>,
}

impl Default for CdcConfig {
    fn default() -> Self {
        Self {
            capture: CdcCaptureMode::Auto,
            segment_size_bytes: DEFAULT_CDC_SEGMENT_SIZE_BYTES,
            min_retention_secs: 0,
            max_retention_secs: 0,
            max_retention_bytes: DEFAULT_CDC_MAX_RETENTION_BYTES,
            view_min_retention_secs: 0,
            view_max_retention_secs: 0,
            view_max_retention_bytes: DEFAULT_CDC_MAX_RETENTION_BYTES,
            wal_chunk_rows: DEFAULT_CDC_WAL_CHUNK_ROWS,
            wal_chunk_bytes: DEFAULT_CDC_WAL_CHUNK_BYTES,
            max_txn_frame_bytes: MAX_FRAME_PAYLOAD_LEN,
            max_txn_delta_rows: DEFAULT_CDC_MAX_TXN_DELTA_ROWS,
            max_txn_delta_bytes: DEFAULT_CDC_MAX_TXN_DELTA_BYTES,
            sync_on_append: false,
            table_retention: BTreeMap::new(),
            view_retention: BTreeMap::new(),
        }
    }
}

const RETENTION_FLAG_MIN_SECS: u8 = 1 << 0;
const RETENTION_FLAG_MAX_SECS: u8 = 1 << 1;
const RETENTION_FLAG_MAX_BYTES: u8 = 1 << 2;
const RETENTION_FLAGS_MASK: u8 =
    RETENTION_FLAG_MIN_SECS | RETENTION_FLAG_MAX_SECS | RETENTION_FLAG_MAX_BYTES;
/// Minimum encoded bytes for one per-object retention entry: 4B ID + 1B flags + at least one 8B u64.
const MIN_ENCODED_RETENTION_ENTRY_LEN: usize = 4 + 1 + 8;

fn usize_from_u64(v: u64, what: &str) -> Result<usize> {
    usize::try_from(v).map_err(|_| {
        Error::InvalidConfig(format!("cdc.{what} value {v} exceeds platform usize::MAX"))
    })
}

fn encode_retention_override(ov: &CdcRetentionOverride, out: &mut Vec<u8>) {
    let mut flags = 0u8;
    if ov.min_retention_secs.is_some() {
        flags |= RETENTION_FLAG_MIN_SECS;
    }
    if ov.max_retention_secs.is_some() {
        flags |= RETENTION_FLAG_MAX_SECS;
    }
    if ov.max_retention_bytes.is_some() {
        flags |= RETENTION_FLAG_MAX_BYTES;
    }
    out.push(flags);
    if let Some(v) = ov.min_retention_secs {
        out.extend_from_slice(&v.to_le_bytes());
    }
    if let Some(v) = ov.max_retention_secs {
        out.extend_from_slice(&v.to_le_bytes());
    }
    if let Some(v) = ov.max_retention_bytes {
        out.extend_from_slice(&(v as u64).to_le_bytes());
    }
}

fn decode_retention_override(input: &mut &[u8]) -> Result<CdcRetentionOverride> {
    let flags = read_u8(input)?;
    if flags == 0 || (flags & !RETENTION_FLAGS_MASK) != 0 {
        return Err(Error::InvalidSchema(format!(
            "invalid CDC retention override flags 0x{flags:02x}"
        )));
    }
    let min_retention_secs = if (flags & RETENTION_FLAG_MIN_SECS) != 0 {
        Some(read_u64(input)?)
    } else {
        None
    };
    let max_retention_secs = if (flags & RETENTION_FLAG_MAX_SECS) != 0 {
        Some(read_u64(input)?)
    } else {
        None
    };
    let max_retention_bytes = if (flags & RETENTION_FLAG_MAX_BYTES) != 0 {
        Some(usize_from_u64(read_u64(input)?, "max_retention_bytes")?)
    } else {
        None
    };
    Ok(CdcRetentionOverride {
        min_retention_secs,
        max_retention_secs,
        max_retention_bytes,
    })
}

impl CdcConfig {
    /// Resolve the effective retention policy for base table `table_id`.
    pub fn effective_table_retention(&self, table_id: TableId) -> CdcEffectiveRetention {
        let ov = self
            .table_retention
            .get(&table_id)
            .copied()
            .unwrap_or_default();
        CdcEffectiveRetention {
            min_retention_secs: ov.min_retention_secs.unwrap_or(self.min_retention_secs),
            max_retention_secs: ov.max_retention_secs.unwrap_or(self.max_retention_secs),
            max_retention_bytes: ov.max_retention_bytes.unwrap_or(self.max_retention_bytes),
        }
    }

    /// Resolve the effective output retention policy for materialized view `view_id`.
    pub fn effective_view_retention(&self, view_id: ViewId) -> CdcEffectiveRetention {
        let ov = self
            .view_retention
            .get(&view_id)
            .copied()
            .unwrap_or_default();
        CdcEffectiveRetention {
            min_retention_secs: ov
                .min_retention_secs
                .unwrap_or(self.view_min_retention_secs),
            max_retention_secs: ov
                .max_retention_secs
                .unwrap_or(self.view_max_retention_secs),
            max_retention_bytes: ov
                .max_retention_bytes
                .unwrap_or(self.view_max_retention_bytes),
        }
    }

    /// Whether any base table or view has a non-zero time-based retention period (`min` or `max`).
    pub fn has_age_retention(&self) -> bool {
        self.min_retention_secs > 0
            || self.max_retention_secs > 0
            || self.view_min_retention_secs > 0
            || self.view_max_retention_secs > 0
            || self.table_retention.values().any(|ov| {
                ov.min_retention_secs.is_some_and(|s| s > 0)
                    || ov.max_retention_secs.is_some_and(|s| s > 0)
            })
            || self.view_retention.values().any(|ov| {
                ov.min_retention_secs.is_some_and(|s| s > 0)
                    || ov.max_retention_secs.is_some_and(|s| s > 0)
            })
    }

    /// Remove all explicit references to `table_id` (both explicit capture and retention override).
    /// Returns `true` if the configuration changed.
    pub(crate) fn remove_table(&mut self, table_id: TableId) -> bool {
        let mut changed = self.table_retention.remove(&table_id).is_some();
        if let CdcCaptureMode::Tables(ids) = &mut self.capture {
            let before = ids.len();
            ids.retain(|&id| id != table_id);
            if ids.len() != before {
                changed = true;
            }
            if ids.is_empty() {
                self.capture = CdcCaptureMode::Auto;
            }
        }
        changed
    }

    /// Remove any per-view retention override for `view_id`.
    /// Returns `true` if the configuration changed.
    pub(crate) fn remove_view(&mut self, view_id: ViewId) -> bool {
        self.view_retention.remove(&view_id).is_some()
    }

    /// Canonicalize in-place before validation/persistence: drop all-`None` retention entries and
    /// sort `CdcCaptureMode::Tables` (without deduplicating so `validate()` still catches duplicates).
    pub(crate) fn canonicalize(&mut self) {
        self.capture.sort_canonical();
        self.table_retention.retain(|_, ov| !ov.is_empty());
        self.view_retention.retain(|_, ov| !ov.is_empty());
    }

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
        if self.max_retention_secs > 0 && self.min_retention_secs > self.max_retention_secs {
            return Err(Error::InvalidConfig(format!(
                "cdc.min_retention_secs ({}) must be <= cdc.max_retention_secs ({})",
                self.min_retention_secs, self.max_retention_secs
            )));
        }
        if self.view_max_retention_secs > 0
            && self.view_min_retention_secs > self.view_max_retention_secs
        {
            return Err(Error::InvalidConfig(format!(
                "cdc.view_min_retention_secs ({}) must be <= cdc.view_max_retention_secs ({})",
                self.view_min_retention_secs, self.view_max_retention_secs
            )));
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
        if let CdcCaptureMode::Tables(ids) = &self.capture {
            if ids.is_empty() {
                return Err(Error::InvalidConfig(
                    "cdc.capture Tables list must be nonempty; use CdcCaptureMode::Auto instead"
                        .into(),
                ));
            }
            let mut seen = HashSet::with_capacity(ids.len());
            for &tid in ids {
                if tid.0 == 0 {
                    return Err(Error::InvalidConfig(
                        "cdc.capture contains invalid TableId(0)".into(),
                    ));
                }
                if !seen.insert(tid) {
                    return Err(Error::InvalidConfig(format!(
                        "cdc.capture contains duplicate table ID {}",
                        tid.0
                    )));
                }
            }
        }
        for (&tid, ov) in &self.table_retention {
            if tid.0 == 0 {
                return Err(Error::InvalidConfig(
                    "cdc.table_retention contains invalid TableId(0)".into(),
                ));
            }
            if ov.is_empty() {
                return Err(Error::InvalidConfig(format!(
                    "cdc.table_retention for table {} has no fields set",
                    tid.0
                )));
            }
            if ov.max_retention_bytes == Some(0) {
                return Err(Error::InvalidConfig(format!(
                    "cdc.table_retention for table {}: max_retention_bytes must be positive",
                    tid.0
                )));
            }
            let eff = self.effective_table_retention(tid);
            if eff.max_retention_secs > 0 && eff.min_retention_secs > eff.max_retention_secs {
                return Err(Error::InvalidConfig(format!(
                    "cdc.table_retention for table {}: effective min_retention_secs ({}) exceeds \
                     max_retention_secs ({})",
                    tid.0, eff.min_retention_secs, eff.max_retention_secs
                )));
            }
        }
        for (&vid, ov) in &self.view_retention {
            if vid.0 == 0 {
                return Err(Error::InvalidConfig(
                    "cdc.view_retention contains invalid ViewId(0)".into(),
                ));
            }
            if ov.is_empty() {
                return Err(Error::InvalidConfig(format!(
                    "cdc.view_retention for view {} has no fields set",
                    vid.0
                )));
            }
            if ov.max_retention_bytes == Some(0) {
                return Err(Error::InvalidConfig(format!(
                    "cdc.view_retention for view {}: max_retention_bytes must be positive",
                    vid.0
                )));
            }
            let eff = self.effective_view_retention(vid);
            if eff.max_retention_secs > 0 && eff.min_retention_secs > eff.max_retention_secs {
                return Err(Error::InvalidConfig(format!(
                    "cdc.view_retention for view {}: effective min_retention_secs ({}) exceeds \
                     max_retention_secs ({})",
                    vid.0, eff.min_retention_secs, eff.max_retention_secs
                )));
            }
        }
        Ok(())
    }

    /// Encode into `CatalogData` Format v1 bytes.
    pub fn encode(&self, out: &mut Vec<u8>) {
        match &self.capture {
            CdcCaptureMode::Auto => out.push(0),
            CdcCaptureMode::AllTables => out.push(1),
            CdcCaptureMode::Tables(ids) => {
                out.push(2);
                let mut sorted = ids.clone();
                sorted.sort_unstable();
                out.extend_from_slice(&(sorted.len() as u32).to_le_bytes());
                for tid in sorted {
                    out.extend_from_slice(&tid.0.to_le_bytes());
                }
            }
        }
        for v in [
            self.segment_size_bytes as u64,
            self.min_retention_secs,
            self.max_retention_secs,
            self.max_retention_bytes as u64,
            self.view_min_retention_secs,
            self.view_max_retention_secs,
            self.view_max_retention_bytes as u64,
            self.wal_chunk_rows as u64,
            self.wal_chunk_bytes as u64,
            self.max_txn_frame_bytes as u64,
            self.max_txn_delta_rows as u64,
            self.max_txn_delta_bytes as u64,
        ] {
            out.extend_from_slice(&v.to_le_bytes());
        }
        out.push(u8::from(self.sync_on_append));
        out.extend_from_slice(&(self.table_retention.len() as u32).to_le_bytes());
        for (tid, ov) in &self.table_retention {
            out.extend_from_slice(&tid.0.to_le_bytes());
            encode_retention_override(ov, out);
        }
        out.extend_from_slice(&(self.view_retention.len() as u32).to_le_bytes());
        for (vid, ov) in &self.view_retention {
            out.extend_from_slice(&vid.0.to_le_bytes());
            encode_retention_override(ov, out);
        }
    }

    /// Decode from `CatalogData` Format v1 bytes with strict bounds and invariant checks.
    pub fn decode(input: &mut &[u8]) -> Result<Self> {
        let capture = match read_u8(input)? {
            0 => CdcCaptureMode::Auto,
            1 => CdcCaptureMode::AllTables,
            2 => {
                let count = read_u32(input)? as usize;
                if count == 0 {
                    return Err(Error::InvalidSchema(
                        "CDC capture Tables list cannot be empty".into(),
                    ));
                }
                if count > input.len() / 4 {
                    return Err(Error::InvalidSchema(format!(
                        "CDC capture table count {count} exceeds the {} bytes remaining",
                        input.len()
                    )));
                }
                let mut ids = Vec::with_capacity(count);
                for _ in 0..count {
                    let tid = TableId(read_u32(input)?);
                    if tid.0 == 0 || ids.last().is_some_and(|&prev| prev >= tid) {
                        return Err(Error::InvalidSchema(
                            "CDC capture table IDs must be nonzero, ascending and unique".into(),
                        ));
                    }
                    ids.push(tid);
                }
                CdcCaptureMode::Tables(ids)
            }
            tag => {
                return Err(Error::InvalidSchema(format!(
                    "unknown CDC capture mode tag {tag}"
                )));
            }
        };
        let segment_size_bytes = usize_from_u64(read_u64(input)?, "segment_size_bytes")?;
        let min_retention_secs = read_u64(input)?;
        let max_retention_secs = read_u64(input)?;
        let max_retention_bytes = usize_from_u64(read_u64(input)?, "max_retention_bytes")?;
        let view_min_retention_secs = read_u64(input)?;
        let view_max_retention_secs = read_u64(input)?;
        let view_max_retention_bytes =
            usize_from_u64(read_u64(input)?, "view_max_retention_bytes")?;
        let wal_chunk_rows = usize_from_u64(read_u64(input)?, "wal_chunk_rows")?;
        let wal_chunk_bytes = usize_from_u64(read_u64(input)?, "wal_chunk_bytes")?;
        let max_txn_frame_bytes = usize_from_u64(read_u64(input)?, "max_txn_frame_bytes")?;
        let max_txn_delta_rows = usize_from_u64(read_u64(input)?, "max_txn_delta_rows")?;
        let max_txn_delta_bytes = usize_from_u64(read_u64(input)?, "max_txn_delta_bytes")?;
        let sync_byte = read_u8(input)?;
        if sync_byte > 1 {
            return Err(Error::InvalidSchema(format!(
                "invalid CDC sync_on_append flag {sync_byte}"
            )));
        }
        let table_ret_count = read_u32(input)? as usize;
        if table_ret_count > input.len() / MIN_ENCODED_RETENTION_ENTRY_LEN {
            return Err(Error::InvalidSchema(format!(
                "CDC table_retention count {table_ret_count} exceeds the {} bytes remaining",
                input.len()
            )));
        }
        let mut table_retention = BTreeMap::new();
        let mut prev_tid: Option<TableId> = None;
        for _ in 0..table_ret_count {
            let tid = TableId(read_u32(input)?);
            if tid.0 == 0 || prev_tid.is_some_and(|prev| prev >= tid) {
                return Err(Error::InvalidSchema(
                    "CDC table_retention table IDs must be nonzero, ascending and unique".into(),
                ));
            }
            let ov = decode_retention_override(input)?;
            table_retention.insert(tid, ov);
            prev_tid = Some(tid);
        }
        let view_ret_count = read_u32(input)? as usize;
        if view_ret_count > input.len() / MIN_ENCODED_RETENTION_ENTRY_LEN {
            return Err(Error::InvalidSchema(format!(
                "CDC view_retention count {view_ret_count} exceeds the {} bytes remaining",
                input.len()
            )));
        }
        let mut view_retention = BTreeMap::new();
        let mut prev_vid: Option<ViewId> = None;
        for _ in 0..view_ret_count {
            let vid = ViewId(read_u32(input)?);
            if vid.0 == 0 || prev_vid.is_some_and(|prev| prev >= vid) {
                return Err(Error::InvalidSchema(
                    "CDC view_retention view IDs must be nonzero, ascending and unique".into(),
                ));
            }
            let ov = decode_retention_override(input)?;
            view_retention.insert(vid, ov);
            prev_vid = Some(vid);
        }
        let cfg = Self {
            capture,
            segment_size_bytes,
            min_retention_secs,
            max_retention_secs,
            max_retention_bytes,
            view_min_retention_secs,
            view_max_retention_secs,
            view_max_retention_bytes,
            wal_chunk_rows,
            wal_chunk_bytes,
            max_txn_frame_bytes,
            max_txn_delta_rows,
            max_txn_delta_bytes,
            sync_on_append: sync_byte == 1,
            table_retention,
            view_retention,
        };
        cfg.validate()?;
        Ok(cfg)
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
        /// Ordinals of the primary key columns in key order. Empty without a primary key.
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

impl CdcDdlEvent {
    pub fn table_id(&self) -> TableId {
        match self {
            CdcDdlEvent::CreateTable { table_id, .. }
            | CdcDdlEvent::AddColumn { table_id, .. }
            | CdcDdlEvent::RenameTable { table_id, .. }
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
    /// `true` when effective CDC recording covers all existing and future base tables.
    pub recording_all_tables: bool,
    /// Count of explicitly tracked base tables currently enabled when `recording_all_tables` is `false`.
    pub enabled_table_count: usize,
    /// Number of sealed mixed-table `.clog` segments rewritten by dead-table compaction this session.
    pub segments_compacted: u64,
    /// Segment bytes reclaimed by dead-table compaction during this session.
    pub bytes_reclaimed_by_compaction: u64,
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

/// Fold equal rows into one weight each and drop those that sum to zero.
///
/// This defines row equality for both directions, commit deltas and `apply_zset`. `keep` runs
/// for every distinct row before it is stored. `overflow` makes the error for a weight that
/// does not fit `i64`.
pub(crate) fn fold_weighted_rows(
    rows: impl IntoIterator<Item = Result<(RowTuple, Weight)>>,
    mut keep: impl FnMut(&RowTuple) -> Result<()>,
    overflow: impl Fn() -> Error,
) -> Result<BTreeMap<RowTuple, Weight>> {
    use std::collections::btree_map::Entry;
    let mut folded = BTreeMap::new();
    for row in rows {
        stop::check()?;
        let (row, weight) = row?;
        if weight == 0 {
            continue;
        }
        match folded.entry(row) {
            Entry::Vacant(entry) => {
                keep(entry.key())?;
                entry.insert(weight);
            }
            Entry::Occupied(mut entry) => {
                let sum = entry.get().checked_add(weight).ok_or_else(&overflow)?;
                entry.insert(sum);
            }
        }
    }
    folded.retain(|_, weight| *weight != 0);
    Ok(folded)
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
    let tuples = raw.iter().map(|(vals, w)| {
        let mut tuple: RowTuple = Vec::with_capacity(expected_cols);
        for v in vals {
            tuple.push(OrdValue(v.clone()));
        }
        while tuple.len() < expected_cols {
            let col_def = &schema.columns[tuple.len()];
            let def = col_def.default.clone().unwrap_or(Value::Null);
            tuple.push(OrdValue(def));
        }
        Ok((tuple, *w))
    });
    let folded = fold_weighted_rows(
        tuples,
        |_| Ok(()),
        || Error::SqlExec("Z-set delta weight overflow".into()),
    )?;

    let mut rows: Vec<Vec<Value>> = Vec::with_capacity(folded.len());
    let mut weights: Vec<i64> = Vec::with_capacity(folded.len());
    for (tuple, w) in folded {
        stop::check()?;
        rows.push(tuple.into_iter().map(|ov| ov.0).collect());
        weights.push(w);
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
